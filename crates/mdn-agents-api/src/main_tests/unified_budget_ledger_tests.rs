use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use super::*;
use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use serde_json::{Value, json};
use sqlx::{Executor, Row};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tower::ServiceExt;

async fn send_json_request(
    app: &Router,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = if let Some(payload) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .expect("build json request")
    } else {
        builder.body(Body::empty()).expect("build empty request")
    };
    let response = app.clone().oneshot(req).await.expect("oneshot request");
    let status = response.status();
    let resp_headers = response.headers().clone();
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("read body");
    let json_body: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({ "_raw": String::from_utf8_lossy(&bytes).to_string() }));
    (status, resp_headers, json_body)
}

fn sample_reserve_payload(
    idempotency_key: &str,
    tenant_id: Option<Uuid>,
    source_service: &str,
    agent_id: Option<&str>,
    session_id: Option<&str>,
    run_id: Option<&str>,
    provider: &str,
    model: &str,
    input_tokens: i64,
    max_output_tokens: i64,
    estimated_cost_microusd: i64,
    lease_ttl_seconds: Option<i32>,
) -> Value {
    let mut obj = json!({
        "idempotency_key": idempotency_key,
        "scope": {
            "agent_id": agent_id,
            "session_id": session_id,
            "run_id": run_id,
        },
        "context": {
            "source_service": source_service,
            "ontology_id": "ont-crm",
            "workflow_id": "wf-1",
            "step_id": "step-1",
            "actor_id": "actor-1",
            "provider": provider,
            "model": model,
            "route": "/v1/chat/completions",
        },
        "estimate": {
            "input_tokens": input_tokens,
            "max_output_tokens": max_output_tokens,
            "estimated_cost_microusd": estimated_cost_microusd,
        },
    });
    if let Some(tid) = tenant_id {
        obj["tenant_id"] = json!(tid);
    }
    if let Some(ttl) = lease_ttl_seconds {
        obj["lease_ttl_seconds"] = json!(ttl);
    }
    obj
}

#[derive(Clone, Copy)]
enum CountableProviderMode {
    Success {
        prompt_tokens: i64,
        completion_tokens: i64,
    },
    PreExecutionReject400,
    AcceptThenDropMidStream,
}

async fn spawn_countable_mock_provider(
    mode: CountableProviderMode,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind countable mock provider");
    let addr = listener.local_addr().expect("mock provider addr");
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = counter.clone();

    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            counter_clone.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8192];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await;
            match mode {
                CountableProviderMode::PreExecutionReject400 => {
                    let body = r#"{"error":{"message":"invalid model parameter","type":"invalid_request_error"}}"#;
                    let resp = format!(
                        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                }
                CountableProviderMode::AcceptThenDropMidStream => {
                    // Send HTTP 200 SSE headers + partial delta, then abruptly close TCP socket
                    // without [DONE] or usage to simulate accepted-then-disconnected mid-stream drop.
                    let partial = concat!(
                        "HTTP/1.1 200 OK\r\n",
                        "Content-Type: text/event-stream\r\n",
                        "Transfer-Encoding: chunked\r\n",
                        "\r\n",
                        "3f\r\n",
                        "data: {\"choices\":[{\"delta\":{\"content\":\"partial output\"}}]}\n\n\r\n"
                    );
                    let _ = stream.write_all(partial.as_bytes()).await;
                    let _ = stream.flush().await;
                    drop(stream);
                }
                CountableProviderMode::Success {
                    prompt_tokens,
                    completion_tokens,
                } => {
                    let total = prompt_tokens + completion_tokens;
                    let body = json!({
                        "id": "chatcmpl-countable-1",
                        "object": "chat.completion",
                        "choices": [{
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": "Completed safely.",
                                "tool_calls": [{
                                    "id": "call_complete_1",
                                    "type": "function",
                                    "function": {
                                        "name": "complete_task",
                                        "arguments": "{\"status\":\"completed\",\"summary\":\"Completed safely.\"}"
                                    }
                                }]
                            },
                            "finish_reason": "tool_calls"
                        }],
                        "usage": {
                            "prompt_tokens": prompt_tokens,
                            "completion_tokens": completion_tokens,
                            "total_tokens": total
                        }
                    })
                    .to_string();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                }
            }
        }
    });

    (format!("http://{addr}"), counter, handle)
}

async fn setup_pg_budget_pool(
    database_url: &str,
    default_tenant_id: Uuid,
    max_connections: u32,
) -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .after_connect(move |conn, _| {
            let setting = format!("SET mandoforge.tenant_id = '{default_tenant_id}'");
            Box::pin(async move {
                conn.execute(setting.as_str()).await?;
                Ok(())
            })
        })
        .before_acquire(move |conn, _| {
            Box::pin(async move {
                let tid = current_request_tenant_id(default_tenant_id);
                let setting = format!("SET mandoforge.tenant_id = '{tid}'");
                conn.execute(setting.as_str()).await?;
                Ok(true)
            })
        })
        .connect(database_url)
        .await?;
    Ok(pool)
}

async fn reset_global_budget_state(admin_pool: &PgPool) -> Result<()> {
    sqlx::query("DELETE FROM budget_policies WHERE scope_level = 'global'")
        .execute(admin_pool)
        .await?;
    sqlx::query("DELETE FROM budget_kill_switches WHERE scope_level = 'global'")
        .execute(admin_pool)
        .await?;
    sqlx::query("DELETE FROM budget_bucket_stripes WHERE bucket_key = 'global'")
        .execute(admin_pool)
        .await?;
    sqlx::query(
        "UPDATE budget_buckets
         SET reserved_tokens = 0,
             settled_tokens = 0,
             reserved_cost_microusd = 0,
             settled_cost_microusd = 0,
             window_requests = 0,
             window_tokens = 0,
             rate_window_started_at = TIMESTAMPTZ 'epoch',
             updated_at = NOW()
         WHERE bucket_key = 'global'",
    )
    .execute(admin_pool)
    .await?;
    Ok(())
}

async fn cleanup_pg_tenant(admin_pool: &PgPool, tenant_id: Uuid) -> Result<()> {
    // Delete dependent test rows in FK-safe order (budget_* tables cascade from tenants).
    for sql in [
        "DELETE FROM audit_logs WHERE tenant_id = $1",
        "DELETE FROM memberships WHERE tenant_id = $1",
        "DELETE FROM session_loop_jobs WHERE tenant_id = $1",
        "DELETE FROM session_threads WHERE tenant_id = $1",
        "DELETE FROM approvals WHERE tenant_id = $1",
        "DELETE FROM tool_calls WHERE tenant_id = $1",
        "DELETE FROM artifacts WHERE tenant_id = $1",
        "DELETE FROM session_events WHERE tenant_id = $1",
        "DELETE FROM sessions WHERE tenant_id = $1",
        "DELETE FROM eval_runs WHERE tenant_id = $1",
        "DELETE FROM eval_cases WHERE tenant_id = $1",
        "DELETE FROM eval_datasets WHERE tenant_id = $1",
        "DELETE FROM agent_versions WHERE agent_id IN (SELECT id FROM agents WHERE tenant_id = $1)",
        "DELETE FROM agents WHERE tenant_id = $1",
        "DELETE FROM tenants WHERE id = $1",
    ] {
        sqlx::query(sql).bind(tenant_id).execute(admin_pool).await?;
    }
    Ok(())
}

async fn create_pg_tenant(admin_pool: &PgPool, tenant_id: Uuid, name: &str) -> Result<()> {
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(name)
        .bind(format!("budget-test-{}", tenant_id.simple()))
        .execute(admin_pool)
        .await?;
    Ok(())
}

fn pg_test_state(pool: PgPool, tenant_id: Uuid, mode: TenantRuntimeMode) -> AppState {
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool, tenant_id);
    state.tenant_id = tenant_id;
    state.tenant_runtime_mode = mode;
    state
}

fn test_create_agent(
    name: &str,
    kind: &str,
    provider: &str,
    model: &str,
    system_prompt: &str,
    tools: Vec<&str>,
) -> CreateAgent {
    serde_json::from_value(json!({
        "name": name,
        "kind": kind,
        "provider": provider,
        "model": model,
        "system_prompt": system_prompt,
        "tools": tools,
    }))
    .expect("deserialize CreateAgent")
}

#[tokio::test]
async fn memory_budget_ledger_http_validation_and_unproven_zero_release_rejected() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let tenant_id = state.configured_tenant_id();
    let app = build_router(state);
    let admin_headers = [
        ("x-mdn-agents-subject", "admin-1"),
        ("x-mdn-agents-roles", "admin"),
    ];

    // 1. Invalid negative estimate -> 400
    let (status, _, body) = send_json_request(
        &app,
        Method::POST,
        "/v1/budgets/reservations",
        &admin_headers,
        Some(sample_reserve_payload(
            "bad-neg",
            Some(tenant_id),
            "mdn-foundry",
            None,
            None,
            None,
            "openai",
            "gpt-5",
            -1,
            100,
            10,
            Some(60),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "INVALID_REQUEST");

    // 2. Invalid lease_ttl_seconds out of bounds -> 400
    let (status, _, body) = send_json_request(
        &app,
        Method::POST,
        "/v1/budgets/reservations",
        &admin_headers,
        Some(sample_reserve_payload(
            "bad-ttl",
            Some(tenant_id),
            "mdn-foundry",
            None,
            None,
            None,
            "openai",
            "gpt-5",
            100,
            100,
            10,
            Some(5),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["reason"], "invalid_lease_ttl");

    // 3. Valid reserve -> 201 Created, then unproven zero release via outcome="failed" -> 400 UNPROVEN_ZERO_RELEASE
    let (status, _, created) = send_json_request(
        &app,
        Method::POST,
        "/v1/budgets/reservations",
        &admin_headers,
        Some(sample_reserve_payload(
            "mem-unproven-1",
            Some(tenant_id),
            "mdn-foundry",
            Some("agent-1"),
            Some("sess-1"),
            Some("run-1"),
            "openai",
            "gpt-5",
            500,
            500,
            2000,
            Some(60),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let res_id = created["reservation_id"].as_str().expect("reservation_id");

    let (status, _, body) = send_json_request(
        &app,
        Method::POST,
        &format!("/v1/budgets/reservations/{res_id}/reconcile"),
        &admin_headers,
        Some(json!({
            "outcome": "failed",
            "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "UNPROVEN_ZERO_RELEASE");

    // 4. Explicit unsent BEFORE dispatch -> 200 OK, 100% hold released
    let (status, _, settled) = send_json_request(
        &app,
        Method::POST,
        &format!("/v1/budgets/reservations/{res_id}/reconcile"),
        &admin_headers,
        Some(json!({
            "outcome": "unsent",
            "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(settled["status"], "settled");
    assert_eq!(settled["outcome"], "unsent");
    assert_eq!(settled["released"]["tokens"], 1000);
    assert_eq!(settled["released"]["cost_microusd"], 2000);
    assert_eq!(settled["held"]["tokens"], 0);
}

struct CountableJudgeClient {
    calls: Arc<AtomicUsize>,
    usage: Option<Value>,
    provider_request_id: Option<String>,
}

#[async_trait]
impl EvalJudgeClient for CountableJudgeClient {
    async fn grade(
        &self,
        _config: &EvalJudgeConfig,
        _request: EvalJudgeRequest,
    ) -> Result<EvalJudgeResponse, AppError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(EvalJudgeResponse {
            passed: true,
            score: Some(1.0),
            message: "ok".to_string(),
            details: json!({}),
            usage: self.usage.clone(),
            provider_request_id: self.provider_request_id.clone(),
        })
    }
}

#[tokio::test]
async fn memory_budget_ledger_eval_judge_kill_switch_blocks_before_invocation() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let judge_calls = Arc::new(AtomicUsize::new(0));
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.eval_judge_config = Some(EvalJudgeConfig {
        endpoint: "https://judge.example.test/judge".to_string(),
        timeout_seconds: 5,
    });
    state.eval_judge_client = Arc::new(CountableJudgeClient {
        calls: judge_calls.clone(),
        usage: Some(json!({
            "input_tokens": 120,
            "output_tokens": 35,
            "actual_cost_microusd": 420
        })),
        provider_request_id: Some("judge-req-measured-1".to_string()),
    });
    let tenant_id = state.configured_tenant_id();
    let app = build_router(state.clone());
    let admin_headers = [
        ("x-mdn-agents-subject", "admin-judge"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let agent = state
        .create_agent(test_create_agent(
            "Judge Test Agent",
            "orchestrator",
            "mock",
            "gpt-5",
            "System",
            vec!["file.read"],
        ))
        .await
        .expect("create agent");
    let dataset = state
        .create_eval_dataset(CreateEvalDataset {
            name: "judge-budget-ds".to_string(),
            description: None,
        })
        .await
        .expect("create dataset");
    let _case = state
        .create_eval_case(
            dataset.id,
            CreateEvalCase {
                input: json!({"prompt": "Evaluate this"}),
                expected: Some(json!({"pass": true})),
                grading_policy: json!({"kind": "judge"}),
            },
        )
        .await
        .expect("create eval case");

    // Enable kill switch for provider = "eval_judge"
    let (st, _, _) = send_json_request(
        &app,
        Method::PUT,
        "/v1/budgets/kill-switches",
        &admin_headers,
        Some(json!({
            "scope_level": "provider",
            "provider": "eval_judge",
            "enabled": true,
            "reason": "stop_judge"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let denied_run = state
        .create_eval_run(
            dataset.id,
            CreateEvalRun {
                agent_id: agent.id,
                ..Default::default()
            },
        )
        .await
        .expect("eval run completes with failed case");
    assert_eq!(denied_run.status, "failed");
    assert_eq!(denied_run.details["passed_count"], 0);
    assert_eq!(denied_run.details["case_count"], 1);
    assert_eq!(
        judge_calls.load(Ordering::SeqCst),
        0,
        "kill switch must block eval_judge BEFORE grade() is invoked"
    );

    // Disable kill switch -> judge runs cleanly and writes settled ledger entry!
    let (st, _, _) = send_json_request(
        &app,
        Method::PUT,
        "/v1/budgets/kill-switches",
        &admin_headers,
        Some(json!({
            "scope_level": "provider",
            "provider": "eval_judge",
            "enabled": false,
            "reason": "resume_judge"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let ok_run = state
        .create_eval_run(
            dataset.id,
            CreateEvalRun {
                agent_id: agent.id,
                ..Default::default()
            },
        )
        .await
        .expect("eval run succeeds");
    assert_eq!(ok_run.status, "completed");
    assert_eq!(ok_run.details["passed_count"], 1);
    assert_eq!(judge_calls.load(Ordering::SeqCst), 1);

    let (_, _, ledger) = send_json_request(
        &app,
        Method::GET,
        &format!(
            "/v1/budgets/ledger?provider=eval_judge&agent_id={}",
            agent.id
        ),
        &admin_headers,
        None,
    )
    .await;
    assert_eq!(ledger["entries"].as_array().map(Vec::len), Some(1));
    assert_eq!(ledger["entries"][0]["tenant_id"], json!(tenant_id));
    assert_eq!(ledger["entries"][0]["settled"]["input_tokens"], 120);
    assert_eq!(ledger["entries"][0]["settled"]["output_tokens"], 35);
    assert_eq!(ledger["entries"][0]["settled"]["total_tokens"], 155);
    assert_eq!(ledger["entries"][0]["settled"]["actual_cost_microusd"], 420);
    assert_eq!(
        ledger["entries"][0]["provider_request_id"],
        json!("judge-req-measured-1")
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_idempotency_and_conflicts() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Idempotency Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state);
    let headers = [
        ("x-mdn-agents-subject", "admin-idem"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let outcome: Result<()> = async {
        // Reserve first time -> 201 Created
        let payload = sample_reserve_payload(
            "idem-key-1",
            Some(tenant_id),
            "mdn-foundry",
            Some("agent-idem"),
            Some("session-idem"),
            Some("run-idem"),
            "openai",
            "gpt-5-mini",
            1000,
            3500,
            12_000,
            Some(300),
        );
        let (status, _, first) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload.clone()),
        )
        .await;
        anyhow::ensure!(
            status == StatusCode::CREATED,
            "expected 201, got {status}: {first}"
        );
        anyhow::ensure!(first["replayed"] == false);
        anyhow::ensure!(first["reserved"]["tokens"] == 4500);
        anyhow::ensure!(first["reserved"]["cost_microusd"] == 12_000);
        let reservation_id = first["reservation_id"]
            .as_str()
            .context("reservation_id")?
            .to_string();

        // Exact replay -> 200 OK, same reservation_id, replayed: true, single bucket deduction
        let (status, _, replay) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload),
        )
        .await;
        anyhow::ensure!(
            status == StatusCode::OK,
            "expected 200 on replay, got {status}: {replay}"
        );
        anyhow::ensure!(replay["replayed"] == true);
        anyhow::ensure!(replay["reservation_id"] == first["reservation_id"]);

        let (_, _, summary) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(summary["totals"]["reserved_held"]["tokens"] == 4500);
        anyhow::ensure!(summary["totals"]["reserved_held"]["cost_microusd"] == 12_000);

        // Mismatched payload with same idempotency_key -> 409 IDEMPOTENCY_CONFLICT
        let mismatch = sample_reserve_payload(
            "idem-key-1",
            Some(tenant_id),
            "mdn-foundry",
            Some("agent-idem"),
            Some("session-idem"),
            Some("run-idem"),
            "openai",
            "gpt-5-mini",
            1001,
            3500,
            12_000,
            Some(300),
        );
        let (status, _, conflict) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(mismatch),
        )
        .await;
        anyhow::ensure!(
            status == StatusCode::CONFLICT,
            "expected 409, got {status}: {conflict}"
        );
        anyhow::ensure!(conflict["error"]["code"] == "IDEMPOTENCY_CONFLICT");
        anyhow::ensure!(conflict["error"]["reason"] == "idempotency_payload_mismatch");
        anyhow::ensure!(conflict["error"]["retryable"] == false);

        // Reconcile succeeded -> 200 OK, immutable ledger_entry_id
        let reconcile_body = json!({
            "outcome": "succeeded",
            "actual": {
                "input_tokens": 1200,
                "output_tokens": 350,
                "actual_cost_microusd": 4200
            },
            "provider_request_id": "req-123"
        });
        let (status, _, settled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{reservation_id}/reconcile"),
            &headers,
            Some(reconcile_body.clone()),
        )
        .await;
        anyhow::ensure!(
            status == StatusCode::OK,
            "expected 200, got {status}: {settled}"
        );
        anyhow::ensure!(settled["status"] == "settled");
        anyhow::ensure!(settled["replayed"] == false);
        anyhow::ensure!(settled["settled"]["total_tokens"] == 1550);
        anyhow::ensure!(settled["settled"]["actual_cost_microusd"] == 4200);
        anyhow::ensure!(settled["released"]["tokens"] == 2950);
        anyhow::ensure!(settled["released"]["cost_microusd"] == 7800);
        let ledger_entry_id = settled["ledger_entry_id"]
            .as_str()
            .context("ledger_entry_id")?
            .to_string();

        // Exact reconcile replay -> 200 OK, replayed: true, identical ledger_entry_id
        let (status, _, settled_replay) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{reservation_id}/reconcile"),
            &headers,
            Some(reconcile_body),
        )
        .await;
        anyhow::ensure!(status == StatusCode::OK);
        anyhow::ensure!(settled_replay["replayed"] == true);
        anyhow::ensure!(settled_replay["ledger_entry_id"] == settled["ledger_entry_id"]);

        // Conflicting reconcile -> 409 RECONCILE_CONFLICT
        let (status, _, rec_conflict) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{reservation_id}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": {
                    "input_tokens": 1200,
                    "output_tokens": 351,
                    "actual_cost_microusd": 4200
                }
            })),
        )
        .await;
        anyhow::ensure!(
            status == StatusCode::CONFLICT,
            "expected 409, got {status}: {rec_conflict}"
        );
        anyhow::ensure!(rec_conflict["error"]["code"] == "RECONCILE_CONFLICT");
        anyhow::ensure!(rec_conflict["error"]["reason"] == "reconcile_payload_mismatch");
        anyhow::ensure!(rec_conflict["error"]["retryable"] == false);

        // Verify DB-level immutability trigger rejects UPDATE on budget_ledger_entries
        let update_err =
            sqlx::query("UPDATE budget_ledger_entries SET actual_cost_microusd = 0 WHERE id = $1")
                .bind(Uuid::parse_str(&ledger_entry_id)?)
                .execute(&pool)
                .await
                .expect_err("ledger entry must be immutable");
        anyhow::ensure!(
            update_err.to_string().contains("immutable"),
            "expected immutability trigger error, got: {update_err}"
        );

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_concurrent_exhaustion_zero_overdraft_zero_deadlocks() -> Result<()>
{
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Concurrency Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 24).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state);
    let headers = [
        ("x-mdn-agents-subject", "admin-race"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let outcome: Result<()> = async {
        // Set tight caps: global = 10_000 tokens, tenant = 5_000 tokens & 25_000 microusd
        let (s1, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "global",
                "max_tokens": 10_000,
                "max_cost_microusd": 100_000,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(s1 == StatusCode::OK);

        let (s2, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "tenant",
                "max_tokens": 5_000,
                "max_cost_microusd": 25_000,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(s2 == StatusCode::OK);

        // Spawn 24 concurrent callers (mixing mdn-foundry and mdn-agents across varied agent/session/run scopes),
        // each requesting 1000 tokens + 5000 microusd -> at most 5 can succeed!
        let mut tasks = Vec::new();
        for i in 0..24usize {
            let app_clone = app.clone();
            let source_service = if i % 2 == 0 {
                "mdn-foundry"
            } else {
                "mdn-agents"
            };
            let agent = format!("agent-{}", i % 3);
            let session = format!("session-{}", i % 4);
            let run = format!("run-{}", i % 5);
            let key = format!("race-key-{i}");
            tasks.push(tokio::spawn(async move {
                send_json_request(
                    &app_clone,
                    Method::POST,
                    "/v1/budgets/reservations",
                    &[
                        ("x-mdn-agents-subject", "admin-race"),
                        ("x-mdn-agents-roles", "admin"),
                    ],
                    Some(sample_reserve_payload(
                        &key,
                        Some(tenant_id),
                        source_service,
                        Some(&agent),
                        Some(&session),
                        Some(&run),
                        "openai",
                        "gpt-5",
                        600,
                        400,
                        5_000,
                        Some(300),
                    )),
                )
                .await
            }));
        }

        let mut created_count = 0usize;
        let mut denied_budget_count = 0usize;
        for task in tasks {
            let (status, _, body) = task.await?;
            match status {
                StatusCode::CREATED => created_count += 1,
                StatusCode::TOO_MANY_REQUESTS => {
                    anyhow::ensure!(body["error"]["code"] == "BUDGET_EXCEEDED", "got {body}");
                    anyhow::ensure!(body["error"]["reason"] == "budget_exhausted");
                    anyhow::ensure!(body["error"]["retryable"] == false);
                    anyhow::ensure!(body["error"]["scope_level"] == "tenant");
                    denied_budget_count += 1;
                }
                other => anyhow::bail!("unexpected status {other} in concurrency race: {body}"),
            }
        }
        anyhow::ensure!(
            created_count == 5,
            "expected exactly 5 winners, got {created_count}"
        );
        anyhow::ensure!(
            denied_budget_count == 19,
            "expected 19 denials, got {denied_budget_count}"
        );

        // Verify zero overdraft in bucket readback
        let (_, _, summary) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(summary["totals"]["reserved_held"]["tokens"] == 5_000);
        anyhow::ensure!(summary["totals"]["reserved_held"]["cost_microusd"] == 25_000);

        // Now test 16 concurrent callers racing with the EXACT SAME idempotency_key (on a raised limit):
        // must produce 1 CREATED + 15 OK(replayed:true) and exactly 1 deduction, zero 23505 errors!
        let _ = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "tenant",
                "max_tokens": 10_000,
                "max_cost_microusd": 50_000,
                "enabled": true
            })),
        )
        .await;

        let shared_payload = sample_reserve_payload(
            "same-key-race",
            Some(tenant_id),
            "mdn-foundry",
            Some("agent-same"),
            Some("session-same"),
            Some("run-same"),
            "openai",
            "gpt-5",
            250,
            250,
            1_000,
            Some(300),
        );
        let mut idem_tasks = Vec::new();
        for _ in 0..16 {
            let app_clone = app.clone();
            let body_clone = shared_payload.clone();
            idem_tasks.push(tokio::spawn(async move {
                send_json_request(
                    &app_clone,
                    Method::POST,
                    "/v1/budgets/reservations",
                    &[
                        ("x-mdn-agents-subject", "admin-race"),
                        ("x-mdn-agents-roles", "admin"),
                    ],
                    Some(body_clone),
                )
                .await
            }));
        }
        let mut idem_created = 0usize;
        let mut idem_replayed = 0usize;
        let mut seen_res_id: Option<String> = None;
        for task in idem_tasks {
            let (status, _, body) = task.await?;
            let rid = body["reservation_id"]
                .as_str()
                .context("reservation_id")?
                .to_string();
            if let Some(prev) = &seen_res_id {
                anyhow::ensure!(
                    prev == &rid,
                    "all concurrent replays must share one reservation_id"
                );
            } else {
                seen_res_id = Some(rid);
            }
            match status {
                StatusCode::CREATED => {
                    anyhow::ensure!(body["replayed"] == false);
                    idem_created += 1;
                }
                StatusCode::OK => {
                    anyhow::ensure!(body["replayed"] == true);
                    idem_replayed += 1;
                }
                other => anyhow::bail!("unexpected status {other} in idempotency race: {body}"),
            }
        }
        anyhow::ensure!(idem_created == 1, "expected 1 created, got {idem_created}");
        anyhow::ensure!(
            idem_replayed == 15,
            "expected 15 replayed, got {idem_replayed}"
        );

        let (_, _, summary2) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(summary2["totals"]["reserved_held"]["tokens"] == 5_500);
        anyhow::ensure!(summary2["totals"]["reserved_held"]["cost_microusd"] == 26_000);

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_amendment_unsent_and_failed_unbilled_release() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Amendment Unsent Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state);
    let headers = [
        ("x-mdn-agents-subject", "admin-amend-1"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let (mock_url, provider_requests, mock_handle) =
        spawn_countable_mock_provider(CountableProviderMode::PreExecutionReject400).await;

    let outcome: Result<()> = async {
        // Tight tenant cap = 1000 tokens / 5000 microusd
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "tenant",
                "max_tokens": 1000,
                "max_cost_microusd": 5000,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        // Case A: Provably unsent BEFORE dispatch -> releases 100% cleanly
        let (st, _, res1) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "amend-unsent-1",
                Some(tenant_id),
                "mdn-foundry",
                Some("agent-a"),
                Some("sess-a"),
                Some("run-a"),
                "openai",
                "gpt-5",
                500,
                500,
                5000,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);
        let id1 = res1["reservation_id"].as_str().context("id1")?;

        let (st, _, rec1) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id1}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "unsent",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(rec1["status"] == "settled");
        anyhow::ensure!(rec1["released"]["tokens"] == 1000);
        anyhow::ensure!(rec1["released"]["cost_microusd"] == 5000);
        anyhow::ensure!(rec1["held"]["tokens"] == 0);
        anyhow::ensure!(provider_requests.load(Ordering::SeqCst) == 0);

        // Case B: Subsequent request succeeds, calls /dispatch (idempotent), provider returns HTTP 400
        // (explicit non-billing rejection), attempt unsent -> 409, then failed_unbilled -> releases 100%!
        let (st, _, res2) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "amend-unbilled-2",
                Some(tenant_id),
                "mdn-foundry",
                Some("agent-a"),
                Some("sess-a"),
                Some("run-a"),
                "openai",
                "gpt-5",
                500,
                500,
                5000,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);
        let id2 = res2["reservation_id"].as_str().context("id2")?;

        // Dispatch twice to verify idempotency of /dispatch
        let (st, _, disp1) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id2}/dispatch"),
            &headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(disp1["status"] == "dispatched");
        anyhow::ensure!(disp1["replayed"] == false);

        let (st, _, disp2) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id2}/dispatch"),
            &headers,
            None,
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(disp2["replayed"] == true);

        // Actually invoke countable mock provider -> gets HTTP 400 non-billing rejection
        let http_resp = reqwest::Client::new()
            .post(format!("{mock_url}/v1/chat/completions"))
            .json(&json!({"model": "gpt-5"}))
            .send()
            .await?;
        anyhow::ensure!(http_resp.status() == reqwest::StatusCode::BAD_REQUEST);
        anyhow::ensure!(provider_requests.load(Ordering::SeqCst) == 1);

        // Cannot claim "unsent" after dispatch!
        let (st, _, bad_unsent) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id2}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "unsent",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT,
            "expected 409, got {st}: {bad_unsent}"
        );
        anyhow::ensure!(bad_unsent["error"]["code"] == "RECONCILE_CONFLICT");
        anyhow::ensure!(bad_unsent["error"]["reason"] == "invalid_reconcile_transition");

        // Bare failed_unbilled (no error_code, no proof) and error_code-only (no provider_request_id/proof)
        // MUST be rejected with 422 UNVERIFIED_UNBILLED_RELEASE!
        let (st, _, bare_err) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id2}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "failed_unbilled",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::UNPROCESSABLE_ENTITY,
            "bare failed_unbilled must fail closed with 422, got {st}: {bare_err}"
        );
        anyhow::ensure!(bare_err["error"]["code"] == "UNVERIFIED_UNBILLED_RELEASE");

        let (st, _, no_proof_err) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id2}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "failed_unbilled",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 },
                "error_code": "provider_400_invalid_request"
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::UNPROCESSABLE_ENTITY,
            "failed_unbilled without provider_request_id or proof must fail closed with 422, got {st}: {no_proof_err}"
        );
        anyhow::ensure!(no_proof_err["error"]["code"] == "UNVERIFIED_UNBILLED_RELEASE");

        // Explicit failed_unbilled WITH structured pre-execution error_code AND proof/provider_request_id releases 100% hold cleanly
        let (st, _, rec2) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id2}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "failed_unbilled",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 },
                "provider_request_id": "req-400-invalid",
                "error_code": "provider_400_invalid_request",
                "proof": {
                    "kind": "provider_pre_execution_rejection",
                    "http_status": 400
                }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "expected 200, got {st}: {rec2}");
        anyhow::ensure!(rec2["status"] == "settled");
        anyhow::ensure!(rec2["outcome"] == "failed_unbilled");
        anyhow::ensure!(rec2["released"]["tokens"] == 1000);
        anyhow::ensure!(rec2["held"]["tokens"] == 0);

        // Subsequent full-budget request now succeeds cleanly!
        let (st, _, res3) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "amend-followup-3",
                Some(tenant_id),
                "mdn-foundry",
                Some("agent-a"),
                Some("sess-a"),
                Some("run-a"),
                "openai",
                "gpt-5",
                500,
                500,
                5000,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CREATED,
            "subsequent request must succeed: {res3}"
        );

        Ok(())
    }
    .await;

    mock_handle.abort();
    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_amendment_outcome_unknown_disconnect_and_late_recovery()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Amendment Disconnect Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state.clone());
    let headers = [
        ("x-mdn-agents-subject", "admin-disconnect"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let (mock_url, provider_requests, mock_handle) =
        spawn_countable_mock_provider(CountableProviderMode::AcceptThenDropMidStream).await;

    let outcome: Result<()> = async {
        // Seed an agent & session backed by the countable disconnecting mock provider
        let agent = state
            .create_agent(test_create_agent(
                "Disconnect Budget Agent",
                "orchestrator",
                "disconnect-provider",
                "gpt-5-disconnect",
                "Test conservative hold on stream drop.",
                vec!["file.read"],
            ))
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let session = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "Disconnect session".to_string(),
                message: Some("Execute one turn".to_string()),
            })
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;

        // Set tight tenant cap so the conservative hold blocks any concurrent/follow-up attempt
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "tenant",
                "max_tokens": 2000,
                "max_cost_microusd": 50_000,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        // Run internal provider harness against the disconnecting provider
        let client = OpenAiCompatibleProviderClient::from_parts(
            mock_url.clone(),
            "sk-synthetic-disconnect",
            "gpt-5-disconnect",
        )
        .map_err(|e| anyhow::anyhow!(e.message))?
        .with_budget_limits(1000, 64 * 1024);

        let err = run_provider_harness(
            &state,
            session.id,
            &client,
            "disconnect-provider",
            None,
            None,
            Some(1000),
        )
        .await
        .expect_err("mid-stream disconnect must fail");
        let _ = err;

        // Strictly 1 provider request (zero automatic retry!)
        anyhow::ensure!(
            provider_requests.load(Ordering::SeqCst) == 1,
            "expected strictly 1 provider request on disconnect, got {}",
            provider_requests.load(Ordering::SeqCst)
        );

        // Readback via GET /v1/budgets/summary & /v1/budgets/ledger
        let (st, _, summary) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(
            summary["totals"]["held_unknown_count"] == 1,
            "summary: {summary}"
        );
        let held_tokens = summary["totals"]["reserved_held"]["tokens"]
            .as_i64()
            .context("held_tokens")?;
        anyhow::ensure!(
            held_tokens > 0,
            "100% of reserved hold must remain held: {summary}"
        );
        anyhow::ensure!(summary["totals"]["actual_settled"]["tokens"] == 0);

        let res_view = summary["reservations"]
            .as_array()
            .and_then(|arr| arr.first())
            .context("expected reservation in summary")?;
        anyhow::ensure!(res_view["status"] == "held_unknown");
        anyhow::ensure!(res_view["retryable"] == false);
        let reservation_id = res_view["reservation_id"]
            .as_str()
            .context("reservation_id")?
            .to_string();

        // Replay outcome_unknown -> idempotent 200 OK, replayed: true, hold retained
        let (st, _, replay_unknown) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{reservation_id}/reconcile"),
            &headers,
            Some(json!({ "outcome": "outcome_unknown" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(replay_unknown["status"] == "held_unknown");
        anyhow::ensure!(replay_unknown["replayed"] == true);
        anyhow::ensure!(replay_unknown["retryable"] == false);
        anyhow::ensure!(replay_unknown["held"]["tokens"] == held_tokens);
        anyhow::ensure!(replay_unknown["released"]["tokens"] == 0);

        // Concurrent/subsequent caller cannot overdraft while held_unknown!
        let (st, _, blocked) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "blocked-during-held-unknown",
                Some(tenant_id),
                "mdn-foundry",
                None,
                None,
                None,
                "openai",
                "gpt-5",
                1500,
                500,
                1000,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::TOO_MANY_REQUESTS,
            "must block overdraft while held_unknown: {blocked}"
        );
        anyhow::ensure!(blocked["error"]["code"] == "BUDGET_EXCEEDED");

        // Late final reconciliation with exact actual usage -> settles cleanly!
        let late_payload = json!({
            "outcome": "succeeded",
            "actual": {
                "input_tokens": 120,
                "output_tokens": 45,
                "actual_cost_microusd": 3500
            },
            "provider_request_id": "late-receipt-001"
        });
        let (st, _, late_settled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{reservation_id}/reconcile"),
            &headers,
            Some(late_payload.clone()),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::OK,
            "late reconcile failed: {late_settled}"
        );
        anyhow::ensure!(late_settled["status"] == "settled");
        anyhow::ensure!(late_settled["replayed"] == false);
        anyhow::ensure!(late_settled["settled"]["total_tokens"] == 165);
        anyhow::ensure!(late_settled["settled"]["actual_cost_microusd"] == 3500);
        anyhow::ensure!(late_settled["held"]["tokens"] == 0);
        let ledger_entry_id = late_settled["ledger_entry_id"]
            .as_str()
            .context("ledger_entry_id")?
            .to_string();

        // Duplicate late receipt -> replayed: true, same ledger_entry_id, unchanged totals
        let (st, _, dup_late) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{reservation_id}/reconcile"),
            &headers,
            Some(late_payload),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(dup_late["replayed"] == true);
        anyhow::ensure!(dup_late["ledger_entry_id"] == ledger_entry_id);

        // Conflicting late receipt -> 409 RECONCILE_CONFLICT
        let (st, _, conflict_late) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{reservation_id}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": {
                    "input_tokens": 200,
                    "output_tokens": 45,
                    "actual_cost_microusd": 4000
                }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(conflict_late["error"]["code"] == "RECONCILE_CONFLICT");

        // Final readback: provider_requests == 1, reserved_held == 0, actual_settled == 165 / 3500
        let (_, _, final_summary) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(provider_requests.load(Ordering::SeqCst) == 1);
        anyhow::ensure!(final_summary["totals"]["reserved_held"]["tokens"] == 0);
        anyhow::ensure!(final_summary["totals"]["reserved_held"]["cost_microusd"] == 0);
        anyhow::ensure!(final_summary["totals"]["actual_settled"]["tokens"] == 165);
        anyhow::ensure!(final_summary["totals"]["actual_settled"]["cost_microusd"] == 3500);
        anyhow::ensure!(final_summary["totals"]["held_unknown_count"] == 0);

        let (_, _, ledger_resp) =
            send_json_request(&app, Method::GET, "/v1/budgets/ledger", &headers, None).await;
        anyhow::ensure!(ledger_resp["entries"].as_array().map(Vec::len) == Some(1));
        anyhow::ensure!(ledger_resp["entries"][0]["ledger_entry_id"] == ledger_entry_id);

        Ok(())
    }
    .await;

    mock_handle.abort();
    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_amendment_past_lease_expiry_conservative_hold_and_concurrent_race()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Amendment Expiry Race Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 20).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state);
    let headers = [
        ("x-mdn-agents-subject", "admin-expiry"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let (mock_url, provider_requests, mock_handle) =
        spawn_countable_mock_provider(CountableProviderMode::Success {
            prompt_tokens: 200,
            completion_tokens: 100,
        })
        .await;

    let outcome: Result<()> = async {
        // Tight tenant + run cap = 1000 tokens / 5000 microusd
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "tenant",
                "max_tokens": 1000,
                "max_cost_microusd": 5000,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        // Reserve 900 tokens / 4500 microusd -> dispatch -> send 1 provider call -> caller crashes before reconcile!
        let (st, _, res1) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "expiry-race-orig",
                Some(tenant_id),
                "mdn-foundry",
                Some("agent-exp"),
                Some("sess-exp"),
                Some("run-exp"),
                "openai",
                "gpt-5",
                500,
                400,
                4500,
                Some(10),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);
        let res_id = res1["reservation_id"]
            .as_str()
            .context("reservation_id")?
            .to_string();

        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_id}/dispatch"),
            &headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        // Simulate the 1 transmitted provider request before caller crashes / times out on reconcile
        let _ = reqwest::Client::new()
            .post(format!("{mock_url}/v1/chat/completions"))
            .json(&json!({"model": "gpt-5"}))
            .send()
            .await?;
        anyhow::ensure!(provider_requests.load(Ordering::SeqCst) == 1);

        // Advance lease past expiry in Postgres to simulate passing lease TTL without reconcile
        sqlx::query(
            "UPDATE budget_reservations
             SET expires_at = NOW() - INTERVAL '15 seconds'
             WHERE id = $1",
        )
        .bind(Uuid::parse_str(&res_id)?)
        .execute(&pool)
        .await?;

        // Spawn 16 concurrent new reserve callers racing past expires_at (asking for 500 tokens / 2500 microusd each):
        // conservative hold MUST prevent premature release -> ALL 16 get 429 BUDGET_EXCEEDED, 0 overdraft!
        let mut race_tasks = Vec::new();
        for i in 0..16usize {
            let app_clone = app.clone();
            let key = format!("post-expiry-racer-{i}");
            race_tasks.push(tokio::spawn(async move {
                send_json_request(
                    &app_clone,
                    Method::POST,
                    "/v1/budgets/reservations",
                    &[
                        ("x-mdn-agents-subject", "admin-expiry"),
                        ("x-mdn-agents-roles", "admin"),
                    ],
                    Some(sample_reserve_payload(
                        &key,
                        Some(tenant_id),
                        "mdn-foundry",
                        Some("agent-exp"),
                        Some("sess-exp"),
                        Some("run-exp"),
                        "openai",
                        "gpt-5",
                        300,
                        200,
                        2500,
                        Some(60),
                    )),
                )
                .await
            }));
        }
        for task in race_tasks {
            let (status, _, body) = task.await?;
            anyhow::ensure!(
                status == StatusCode::TOO_MANY_REQUESTS,
                "post-expiry concurrent caller must not overdraft, got {status}: {body}"
            );
            anyhow::ensure!(body["error"]["code"] == "BUDGET_EXCEEDED");
            anyhow::ensure!(body["error"]["retryable"] == false);
        }
        anyhow::ensure!(provider_requests.load(Ordering::SeqCst) == 1);

        // Verify readback shows expired_held_unknown with 100% hold retained!
        let (_, _, summary) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(
            summary["totals"]["expired_held_unknown_count"] == 1,
            "summary: {summary}"
        );
        anyhow::ensure!(summary["totals"]["reserved_held"]["tokens"] == 900);
        anyhow::ensure!(summary["totals"]["reserved_held"]["cost_microusd"] == 4500);
        anyhow::ensure!(summary["totals"]["actual_settled"]["tokens"] == 0);
        anyhow::ensure!(summary["reservations"][0]["status"] == "expired_held_unknown");

        // Attempting unsent on expired_held_unknown -> 409 RECONCILE_CONFLICT (invalid_reconcile_transition)
        let (st, _, bad) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_id}/reconcile"),
            &headers,
            Some(json!({ "outcome": "unsent" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(bad["error"]["code"] == "RECONCILE_CONFLICT");
        anyhow::ensure!(bad["error"]["reason"] == "invalid_reconcile_transition");

        // Late recovery reconcile(succeeded, actual={200, 100, 1200}) -> settles cleanly!
        let late = json!({
            "outcome": "succeeded",
            "actual": {
                "input_tokens": 200,
                "output_tokens": 100,
                "actual_cost_microusd": 1200
            },
            "provider_request_id": "recovery-receipt-99"
        });
        let (st, _, settled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_id}/reconcile"),
            &headers,
            Some(late.clone()),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "late reconcile failed: {settled}");
        anyhow::ensure!(settled["status"] == "settled");
        anyhow::ensure!(settled["settled"]["total_tokens"] == 300);
        anyhow::ensure!(settled["settled"]["actual_cost_microusd"] == 1200);
        anyhow::ensure!(settled["released"]["tokens"] == 600);
        anyhow::ensure!(settled["released"]["cost_microusd"] == 3300);
        anyhow::ensure!(settled["held"]["tokens"] == 0);
        let entry_id = settled["ledger_entry_id"]
            .as_str()
            .context("ledger_entry_id")?
            .to_string();

        // Duplicate late receipt -> replayed: true, same ledger_entry_id
        let (st, _, dup) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_id}/reconcile"),
            &headers,
            Some(late),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(dup["replayed"] == true);
        anyhow::ensure!(dup["ledger_entry_id"] == entry_id);

        // Conflicting late receipt -> 409 RECONCILE_CONFLICT
        let (st, _, conflict) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_id}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "failed_unbilled",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(conflict["error"]["code"] == "RECONCILE_CONFLICT");

        // Readback: reserved_held == 0, actual_settled == 300 / 1200, provider_requests == 1
        let (_, _, after_summary) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(after_summary["totals"]["reserved_held"]["tokens"] == 0);
        anyhow::ensure!(after_summary["totals"]["reserved_held"]["cost_microusd"] == 0);
        anyhow::ensure!(after_summary["totals"]["actual_settled"]["tokens"] == 300);
        anyhow::ensure!(after_summary["totals"]["actual_settled"]["cost_microusd"] == 1200);
        anyhow::ensure!(provider_requests.load(Ordering::SeqCst) == 1);

        // New reservation for 500 tokens / 2500 microusd now succeeds (300+500 <= 1000, 1200+2500 <= 5000)!
        let (st, _, next_ok) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "post-recovery-ok",
                Some(tenant_id),
                "mdn-foundry",
                Some("agent-exp"),
                Some("sess-exp"),
                Some("run-exp"),
                "openai",
                "gpt-5",
                300,
                200,
                2500,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CREATED,
            "expected post-recovery reserve ok: {next_ok}"
        );

        Ok(())
    }
    .await;

    mock_handle.abort();
    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_instant_kill_switches_all_scopes_and_recovery() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Kill Switch Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state.clone());
    let headers = [
        ("x-mdn-agents-subject", "admin-ks"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let (mock_url, provider_requests, mock_handle) =
        spawn_countable_mock_provider(CountableProviderMode::Success {
            prompt_tokens: 50,
            completion_tokens: 20,
        })
        .await;

    let outcome: Result<()> = async {
        let cases = vec![
            ("global", json!({ "scope_level": "global", "enabled": true, "reason": "global_halt" })),
            ("tenant", json!({ "scope_level": "tenant", "enabled": true, "reason": "tenant_halt" })),
            ("agent", json!({ "scope_level": "agent", "scope_key": "agent-ks", "enabled": true, "reason": "agent_halt" })),
            ("session", json!({ "scope_level": "session", "scope_key": "sess-ks", "enabled": true, "reason": "session_halt" })),
            ("run", json!({ "scope_level": "run", "scope_key": "run-ks", "enabled": true, "reason": "run_halt" })),
            ("provider", json!({ "scope_level": "provider", "provider": "openai", "enabled": true, "reason": "provider_halt" })),
            ("model", json!({ "scope_level": "model", "model": "gpt-5-turbo", "enabled": true, "reason": "model_halt" })),
        ];

        for (expected_scope, enable_body) in cases {
            let (st, _, _) = send_json_request(
                &app,
                Method::PUT,
                "/v1/budgets/kill-switches",
                &headers,
                Some(enable_body.clone()),
            )
            .await;
            anyhow::ensure!(st == StatusCode::OK, "failed to enable {expected_scope} kill switch");

            // Matching reservation immediately blocked with 403 KILL_SWITCH_ACTIVE
            let (st, _, denied) = send_json_request(
                &app,
                Method::POST,
                "/v1/budgets/reservations",
                &headers,
                Some(sample_reserve_payload(
                    &format!("ks-denied-{expected_scope}"),
                    Some(tenant_id),
                    "mdn-foundry",
                    Some("agent-ks"),
                    Some("sess-ks"),
                    Some("run-ks"),
                    "openai",
                    "gpt-5-turbo",
                    100,
                    100,
                    500,
                    Some(60),
                )),
            )
            .await;
            anyhow::ensure!(
                st == StatusCode::FORBIDDEN,
                "expected 403 for {expected_scope} kill switch, got {st}: {denied}"
            );
            anyhow::ensure!(denied["error"]["code"] == "KILL_SWITCH_ACTIVE");
            anyhow::ensure!(denied["error"]["reason"] == "kill_switch_active");
            anyhow::ensure!(denied["error"]["scope_level"] == expected_scope);
            anyhow::ensure!(denied["error"]["retryable"] == false);

            // Disable immediately and verify immediate recovery
            let mut disable_body = enable_body.clone();
            disable_body["enabled"] = json!(false);
            let (st, _, _) = send_json_request(
                &app,
                Method::PUT,
                "/v1/budgets/kill-switches",
                &headers,
                Some(disable_body),
            )
            .await;
            anyhow::ensure!(st == StatusCode::OK);

            let (st, _, ok_res) = send_json_request(
                &app,
                Method::POST,
                "/v1/budgets/reservations",
                &headers,
                Some(sample_reserve_payload(
                    &format!("ks-recovered-{expected_scope}"),
                    Some(tenant_id),
                    "mdn-foundry",
                    Some("agent-ks"),
                    Some("sess-ks"),
                    Some("run-ks"),
                    "openai",
                    "gpt-5-turbo",
                    100,
                    100,
                    500,
                    Some(60),
                )),
            )
            .await;
            anyhow::ensure!(
                st == StatusCode::CREATED,
                "expected immediate recovery after disabling {expected_scope}: {ok_res}"
            );
        }

        // Verify global kill switch blocks internal provider harness BEFORE any HTTP model call!
        let agent = state
            .create_agent(test_create_agent(
                "KS Agent",
                "specialist",
                "ks-provider",
                "gpt-5-turbo",
                "Test kill switch",
                vec!["file.read"],
            ))
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let session = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "KS session".to_string(),
                message: Some("Hello".to_string()),
            })
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;

        let _ = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &headers,
            Some(json!({
                "scope_level": "global",
                "provider": "ks-provider",
                "enabled": true,
                "reason": "emergency_provider_stop"
            })),
        )
        .await;

        let client = OpenAiCompatibleProviderClient::from_parts(
            mock_url.clone(),
            "sk-synthetic-ks",
            "gpt-5-turbo",
        )
        .map_err(|e| anyhow::anyhow!(e.message))?;
        let err = run_provider_harness(
            &state,
            session.id,
            &client,
            "ks-provider",
            None,
            None,
            Some(256),
        )
        .await
        .expect_err("kill switch must block internal provider call");
        anyhow::ensure!(err.message.contains("KILL_SWITCH_ACTIVE"), "got: {}", err.message);
        anyhow::ensure!(
            provider_requests.load(Ordering::SeqCst) == 0,
            "provider must receive 0 calls while kill switch is active"
        );

        // Disable switch -> provider call now executes cleanly
        let _ = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &headers,
            Some(json!({
                "scope_level": "global",
                "provider": "ks-provider",
                "enabled": false,
                "reason": "recovered"
            })),
        )
        .await;
        let _turn = run_provider_harness(
            &state,
            session.id,
            &client,
            "ks-provider",
            None,
            None,
            Some(256),
        )
        .await
        .map_err(|e| anyhow::anyhow!(e.message))?;
        anyhow::ensure!(provider_requests.load(Ordering::SeqCst) == 1);

        Ok(())
    }
    .await;

    mock_handle.abort();
    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_rpm_and_tpm_rate_limits() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Rate Limit Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state);
    let headers = [
        ("x-mdn-agents-subject", "admin-rl"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let outcome: Result<()> = async {
        // 1. RPM limit = 2 on agent-rpm
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": "agent-rpm",
                "max_rpm": 2,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        for i in 0..2 {
            let (st, _, _) = send_json_request(
                &app,
                Method::POST,
                "/v1/budgets/reservations",
                &headers,
                Some(sample_reserve_payload(
                    &format!("rpm-ok-{i}"),
                    Some(tenant_id),
                    "mdn-foundry",
                    Some("agent-rpm"),
                    None,
                    None,
                    "openai",
                    "gpt-5",
                    100,
                    100,
                    100,
                    Some(60),
                )),
            )
            .await;
            anyhow::ensure!(st == StatusCode::CREATED);
        }

        let (st, resp_headers, limited) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "rpm-exceeded",
                Some(tenant_id),
                "mdn-foundry",
                Some("agent-rpm"),
                None,
                None,
                "openai",
                "gpt-5",
                100,
                100,
                100,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::TOO_MANY_REQUESTS,
            "expected 429, got {st}: {limited}"
        );
        anyhow::ensure!(limited["error"]["code"] == "RATE_LIMITED");
        anyhow::ensure!(limited["error"]["reason"] == "rpm_limit_exceeded");
        anyhow::ensure!(limited["error"]["scope_level"] == "agent");
        anyhow::ensure!(limited["error"]["retryable"] == true);
        let retry_after = limited["error"]["retry_after_seconds"]
            .as_i64()
            .context("retry_after_seconds")?;
        anyhow::ensure!(retry_after > 0 && retry_after <= 60);
        anyhow::ensure!(resp_headers.get("retry-after").is_some());

        // 2. TPM limit = 1000 on agent-tpm
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": "agent-tpm",
                "max_tpm": 1000,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "tpm-ok-1",
                Some(tenant_id),
                "mdn-foundry",
                Some("agent-tpm"),
                None,
                None,
                "openai",
                "gpt-5",
                400,
                200,
                100,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);

        let (st, _, tpm_limited) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "tpm-exceeded-2",
                Some(tenant_id),
                "mdn-foundry",
                Some("agent-tpm"),
                None,
                None,
                "openai",
                "gpt-5",
                300,
                200,
                100,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::TOO_MANY_REQUESTS);
        anyhow::ensure!(tpm_limited["error"]["code"] == "RATE_LIMITED");
        anyhow::ensure!(tpm_limited["error"]["reason"] == "tpm_limit_exceeded");
        anyhow::ensure!(tpm_limited["error"]["retryable"] == true);
        anyhow::ensure!(
            tpm_limited["error"]["retry_after_seconds"]
                .as_i64()
                .is_some_and(|v| v > 0)
        );

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_tenant_isolation_rls_and_auth_fail_closed() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _no_dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust_tenant = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID", "1");
    let _trust_subject = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "1");
    let _svc_token = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "budget-svc-token-strict-test-0123456789",
    );
    let _dev_admin = EnvVarGuard::set(
        "MDN_AGENTS_DEV_ADMIN_TOKEN",
        "budget-dev-admin-strict-test-0123456789",
    );
    let _platform_admin = EnvVarGuard::set(
        "MDN_AGENTS_PLATFORM_ADMIN_TOKEN",
        "budget-platform-admin-strict-test-0123456789",
    );

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    // Verify pg_class ENABLE + FORCE ROW LEVEL SECURITY on all 6 budget tables
    for table in [
        "budget_policies",
        "budget_buckets",
        "budget_bucket_stripes",
        "budget_kill_switches",
        "budget_reservations",
        "budget_ledger_entries",
    ] {
        let (rls_enabled, rls_forced): (bool, bool) = sqlx::query_as(
            "SELECT c.relrowsecurity, c.relforcerowsecurity
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'public' AND c.relname = $1",
        )
        .bind(table)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(rls_enabled, "{table} must have ENABLE ROW LEVEL SECURITY");
        anyhow::ensure!(rls_forced, "{table} must have FORCE ROW LEVEL SECURITY");
    }

    let suffix = Uuid::new_v4().simple().to_string();
    let role_name = format!("mdn_budget_rls_{}", &suffix[..12]);
    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_a, "Budget RLS Tenant A").await?;
    create_pg_tenant(&admin_pool, tenant_b, "Budget RLS Tenant B").await?;

    sqlx::raw_sql(&format!(
        "CREATE ROLE {role_name} NOLOGIN NOBYPASSRLS;
         GRANT USAGE ON SCHEMA public TO {role_name};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role_name};"
    ))
    .execute(&admin_pool)
    .await?;

    let role_name_clone = role_name.clone();
    let rls_pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let set_role = format!("SET ROLE {role_name_clone}");
            let set_tenant = format!("SET mandoforge.tenant_id = '{tenant_a}'");
            Box::pin(async move {
                conn.execute(set_role.as_str()).await?;
                conn.execute(set_tenant.as_str()).await?;
                Ok(())
            })
        })
        .before_acquire(move |conn, _| {
            Box::pin(async move {
                let tid = current_request_tenant_id(tenant_a);
                let set_tenant = format!("SET mandoforge.tenant_id = '{tid}'");
                conn.execute(set_tenant.as_str()).await?;
                Ok(true)
            })
        })
        .connect(&database_url)
        .await?;

    let state = pg_test_state(rls_pool.clone(), tenant_a, TenantRuntimeMode::TenantRouted);
    let app = build_router(state);

    let tenant_a_str = tenant_a.to_string();
    let tenant_b_str = tenant_b.to_string();
    let admin_auth = "Bearer budget-dev-admin-strict-test-0123456789";
    let platform_admin_auth = "Bearer budget-platform-admin-strict-test-0123456789";
    let svc_auth = "Bearer budget-svc-token-strict-test-0123456789";

    let outcome: Result<()> = async {
        // 1. Unauthenticated calls rejected with 401 across ALL 5 endpoints (reserve, dispatch, reconcile, ledger, summary)
        let dummy_res_id = Uuid::new_v4();
        for (method, uri, body) in [
            (
                Method::POST,
                "/v1/budgets/reservations".to_string(),
                Some(sample_reserve_payload(
                    "unauth-1",
                    Some(tenant_a),
                    "mdn-foundry",
                    None,
                    None,
                    None,
                    "openai",
                    "gpt-5",
                    10,
                    10,
                    10,
                    Some(60),
                )),
            ),
            (
                Method::POST,
                format!("/v1/budgets/reservations/{dummy_res_id}/dispatch"),
                Some(json!({})),
            ),
            (
                Method::POST,
                format!("/v1/budgets/reservations/{dummy_res_id}/reconcile"),
                Some(json!({
                    "outcome": "unsent",
                    "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
                })),
            ),
            (Method::GET, "/v1/budgets/ledger".to_string(), None),
            (Method::GET, "/v1/budgets/summary".to_string(), None),
        ] {
            let (st, _, _) = send_json_request(
                &app,
                method.clone(),
                &uri,
                &[("x-mdn-agents-tenant-id", &tenant_a_str)],
                body.clone(),
            )
            .await;
            anyhow::ensure!(
                st == StatusCode::UNAUTHORIZED,
                "expected 401 unauthenticated for {method} {uri}, got {st}"
            );

            // Also verify forged/invalid bearer token fails closed with 401 on every endpoint
            let (st, _, _) = send_json_request(
                &app,
                method.clone(),
                &uri,
                &[
                    ("x-mdn-agents-tenant-id", &tenant_a_str),
                    ("authorization", "Bearer invalid-budget-service-token"),
                ],
                body,
            )
            .await;
            anyhow::ensure!(
                st == StatusCode::UNAUTHORIZED,
                "expected 401 invalid bearer for {method} {uri}, got {st}"
            );
        }

        // 2. Runtime bridge token (mf_rtb_*) rejected with 401
        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &[
                ("x-mdn-agents-tenant-id", &tenant_a_str),
                ("authorization", "Bearer mf_rtb_forged_token"),
            ],
            Some(sample_reserve_payload(
                "bridge-reject",
                Some(tenant_a),
                "mdn-foundry",
                None,
                None,
                None,
                "openai",
                "gpt-5",
                10,
                10,
                10,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::UNAUTHORIZED,
            "expected 401 for bridge token, got {st}"
        );

        // 3. Service token CANNOT mutate policies or kill switches -> 403/401 fail-closed
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &[
                ("x-mdn-agents-tenant-id", &tenant_a_str),
                ("authorization", svc_auth),
            ],
            Some(json!({ "scope_level": "tenant", "max_tokens": 99999, "enabled": true })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::UNAUTHORIZED || st == StatusCode::FORBIDDEN,
            "service token must not mutate policies, got {st}"
        );

        // 4. Tenant mismatch in request body rejected with 403 TENANT_MISMATCH
        let (st, _, mismatch) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &[
                ("x-mdn-agents-tenant-id", &tenant_a_str),
                ("authorization", svc_auth),
            ],
            Some(sample_reserve_payload(
                "tenant-mismatch-1",
                Some(tenant_b),
                "mdn-foundry",
                None,
                None,
                None,
                "openai",
                "gpt-5",
                100,
                100,
                500,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::FORBIDDEN,
            "expected 403 mismatch, got {st}: {mismatch}"
        );
        anyhow::ensure!(mismatch["error"]["code"] == "TENANT_MISMATCH");

        // 5. Tenant A creates policy + reservation via service token (under NOBYPASSRLS role!)
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &[
                ("x-mdn-agents-tenant-id", &tenant_a_str),
                ("authorization", admin_auth),
            ],
            Some(json!({ "scope_level": "tenant", "max_tokens": 5000, "enabled": true })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, res_a) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &[
                ("x-mdn-agents-tenant-id", &tenant_a_str),
                ("authorization", svc_auth),
            ],
            Some(sample_reserve_payload(
                "tenant-a-only",
                Some(tenant_a),
                "mdn-foundry",
                Some("agent-a"),
                None,
                None,
                "openai",
                "gpt-5",
                300,
                200,
                1500,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CREATED,
            "tenant A reserve failed: {res_a}"
        );
        let res_a_id = res_a["reservation_id"].as_str().context("res_a_id")?;

        // 6. Tenant B cannot dispatch or reconcile Tenant A's reservation (404 under FORCE RLS!)
        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_a_id}/dispatch"),
            &[
                ("x-mdn-agents-tenant-id", &tenant_b_str),
                ("authorization", svc_auth),
            ],
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::NOT_FOUND,
            "cross-tenant dispatch must fail closed: {st}"
        );

        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_a_id}/reconcile"),
            &[
                ("x-mdn-agents-tenant-id", &tenant_b_str),
                ("authorization", svc_auth),
            ],
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 100, "output_tokens": 50, "actual_cost_microusd": 500 }
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::NOT_FOUND,
            "cross-tenant reconcile must fail closed: {st}"
        );

        // 7. Tenant B sees ZERO of Tenant A's policies, reservations, or ledger entries
        let (_, _, pol_b) = send_json_request(
            &app,
            Method::GET,
            "/v1/budgets/policies",
            &[
                ("x-mdn-agents-tenant-id", &tenant_b_str),
                ("authorization", svc_auth),
            ],
            None,
        )
        .await;
        anyhow::ensure!(
            pol_b["policies"]
                .as_array()
                .is_some_and(|arr| arr.iter().all(|p| p["tenant_id"].is_null())),
            "tenant B must not see tenant A policies: {pol_b}"
        );

        let (_, _, ledger_b) = send_json_request(
            &app,
            Method::GET,
            "/v1/budgets/ledger",
            &[
                ("x-mdn-agents-tenant-id", &tenant_b_str),
                ("authorization", svc_auth),
            ],
            None,
        )
        .await;
        anyhow::ensure!(
            ledger_b["reservations"]
                .as_array()
                .is_some_and(Vec::is_empty)
        );
        anyhow::ensure!(ledger_b["entries"].as_array().is_some_and(Vec::is_empty));

        let (st, _, summary_b) = send_json_request(
            &app,
            Method::GET,
            "/v1/budgets/summary",
            &[
                ("x-mdn-agents-tenant-id", &tenant_b_str),
                ("authorization", svc_auth),
            ],
            None,
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(summary_b["tenant_id"] == json!(tenant_b));
        anyhow::ensure!(summary_b["totals"]["reserved_held"]["tokens"] == 0);
        anyhow::ensure!(summary_b["totals"]["actual_settled"]["tokens"] == 0);
        anyhow::ensure!(summary_b["totals"]["open_reservation_count"] == 0);
        anyhow::ensure!(summary_b["totals"]["ledger_entry_count"] == 0);
        anyhow::ensure!(
            summary_b["reservations"]
                .as_array()
                .is_some_and(Vec::is_empty)
        );
        anyhow::ensure!(
            summary_b["buckets"].as_array().is_some_and(|arr| {
                arr.iter().all(|b| {
                    b["scope_level"] == "global" || b["bucket_key"] != format!("tenant:{tenant_a}")
                })
            }),
            "tenant B summary must not leak tenant A buckets: {summary_b}"
        );

        // 8. Tenant-scoped dev admin CANNOT toggle global kill switch in TenantRouted mode -> 403 PLATFORM_ADMIN_REQUIRED;
        //    explicit Platform Admin token toggles global kill switch and blocks BOTH Tenant A and Tenant B under NOBYPASSRLS!
        let (st, _, deny_global) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &[
                ("x-mdn-agents-tenant-id", &tenant_a_str),
                ("authorization", admin_auth),
            ],
            Some(json!({ "scope_level": "global", "enabled": true, "reason": "non_platform_attempt" })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::FORBIDDEN,
            "non-platform admin must not write global kill switch in TenantRouted mode: {st} {deny_global}"
        );
        anyhow::ensure!(deny_global["error"]["code"] == "PLATFORM_ADMIN_REQUIRED");

        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &[
                ("x-mdn-agents-tenant-id", &tenant_a_str),
                ("authorization", platform_admin_auth),
            ],
            Some(json!({ "scope_level": "global", "enabled": true, "reason": "platform_freeze" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, blocked_b) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &[
                ("x-mdn-agents-tenant-id", &tenant_b_str),
                ("authorization", svc_auth),
            ],
            Some(sample_reserve_payload(
                "tenant-b-global-ks",
                Some(tenant_b),
                "mdn-foundry",
                None,
                None,
                None,
                "openai",
                "gpt-5",
                10,
                10,
                10,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::FORBIDDEN);
        anyhow::ensure!(blocked_b["error"]["code"] == "KILL_SWITCH_ACTIVE");
        anyhow::ensure!(blocked_b["error"]["scope_level"] == "global");

        Ok(())
    }
    .await;

    rls_pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_a).await?;
    cleanup_pg_tenant(&admin_pool, tenant_b).await?;
    reset_global_budget_state(&admin_pool).await?;
    sqlx::raw_sql(&format!(
        "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {role_name};
         REVOKE USAGE ON SCHEMA public FROM {role_name};
         DROP ROLE IF EXISTS {role_name};"
    ))
    .execute(&admin_pool)
    .await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_external_runtime_usage_accounting_and_shared_buckets() -> Result<()>
{
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "External Runtime Usage Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state.clone());
    let headers = [
        ("x-mdn-agents-subject", "admin-ext"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let outcome: Result<()> = async {
        let agent = state
            .create_agent(test_create_agent(
                "Delegated Codex Agent",
                "orchestrator",
                "mock",
                "codex-5",
                "External runtime test",
                vec!["agent_cli.exec"],
            ))
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let session = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "Delegated runtime session".to_string(),
                message: None,
            })
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;

        let session_str = session.id.to_string();
        let agent_str = agent.id.to_string();

        // Set session cap = 1000 tokens
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "session",
                "scope_key": session_str,
                "max_tokens": 1000,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        // Record codex_cli & claude_code external runtime.usage via record_runtime_adapter_turn_metadata
        let codex_cfg = execution::AgentCliProfileConfig {
            command: "codex".to_string(),
            args: vec![],
            env: Vec::new(),
            timeout_seconds: Some(60),
            remote_computer_required: false,
            runtime_type: "codex_cli".to_string(),
            source: execution::AgentCliProfileConfigSource::Environment,
        };
        let codex_events = vec![execution::RuntimeAdapterEvent {
            index: 0,
            adapter_event_type: "turn.completed".to_string(),
            event: json!({
                "type": "turn.completed",
                "turn_id": "turn-codex-1",
                "usage": {
                    "input_tokens": 300,
                    "output_tokens": 150,
                    "total_tokens": 450,
                    "cost_microusd": 1800
                }
            }),
        }];
        execution::record_runtime_adapter_turn_metadata(
            &state,
            session.id,
            "codex-cli",
            &codex_cfg,
            &codex_events,
            &[],
            None,
        )
        .await
        .map_err(|e| anyhow::anyhow!(e.message))?;

        // Re-ingesting identical turn metadata must be idempotent (zero double charge!)
        execution::record_runtime_adapter_turn_metadata(
            &state,
            session.id,
            "codex-cli",
            &codex_cfg,
            &codex_events,
            &[],
            None,
        )
        .await
        .map_err(|e| anyhow::anyhow!(e.message))?;

        let claude_cfg = execution::AgentCliProfileConfig {
            command: "claude".to_string(),
            args: vec![],
            env: Vec::new(),
            timeout_seconds: Some(60),
            remote_computer_required: false,
            runtime_type: "claude_code".to_string(),
            source: execution::AgentCliProfileConfigSource::Environment,
        };
        let claude_events = vec![execution::RuntimeAdapterEvent {
            index: 0,
            adapter_event_type: "result".to_string(),
            event: json!({
                "type": "result",
                "turn_id": "turn-claude-2",
                "usage": {
                    "input_tokens": 200,
                    "output_tokens": 100,
                    "total_tokens": 300,
                    "cost_microusd": 1200
                }
            }),
        }];
        execution::record_runtime_adapter_turn_metadata(
            &state,
            session.id,
            "claude-code",
            &claude_cfg,
            &claude_events,
            &[],
            None,
        )
        .await
        .map_err(|e| anyhow::anyhow!(e.message))?;

        // Verify runtime.usage events are deduplicated (exactly 2 events matching the 2 ledger entries)
        // and carry ledger_entry_id with exact 450 + 300 = 750 total tokens!
        let events = state
            .list_events(session.id)
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let usage_events: Vec<_> = events
            .iter()
            .filter(|e| e.event_type == "runtime.usage")
            .collect();
        anyhow::ensure!(
            usage_events.len() == 2,
            "expected exactly 2 deduplicated runtime.usage events (zero duplicate replay append), got {}: {usage_events:?}",
            usage_events.len()
        );
        let event_token_sum: i64 = usage_events
            .iter()
            .map(|ev| ev.payload["usage"]["total_tokens"].as_i64().unwrap_or(0))
            .sum();
        anyhow::ensure!(
            event_token_sum == 750,
            "expected deduplicated runtime.usage event token sum == 750, got {event_token_sum}"
        );
        for ev in &usage_events {
            anyhow::ensure!(
                ev.payload["ledger_entry_id"].as_str().is_some(),
                "runtime.usage event must include ledger_entry_id: {}",
                ev.payload
            );
        }

        // Verify ledger & summary show exact 450 + 300 = 750 tokens, 3000 microusd across buckets!
        let (_, _, ledger) = send_json_request(
            &app,
            Method::GET,
            "/v1/budgets/ledger?source_service=external-runtime",
            &headers,
            None,
        )
        .await;
        anyhow::ensure!(
            ledger["entries"].as_array().map(Vec::len) == Some(2),
            "expected exactly 2 deduplicated external-runtime ledger entries: {ledger}"
        );

        let (_, _, summary) = send_json_request(
            &app,
            Method::GET,
            &format!("/v1/budgets/summary?session_id={session_str}&agent_id={agent_str}"),
            &headers,
            None,
        )
        .await;
        anyhow::ensure!(summary["totals"]["actual_settled"]["tokens"] == 750);
        anyhow::ensure!(summary["totals"]["actual_settled"]["cost_microusd"] == 3000);

        // Cross-service mdn-foundry reservation for 300 tokens on the SAME session now fails with 429 BUDGET_EXCEEDED
        // because 750 (external-runtime) + 300 > 1000!
        let (st, _, blocked) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "shared-bucket-check",
                Some(tenant_id),
                "mdn-foundry",
                Some(&agent_str),
                Some(&session_str),
                None,
                "openai",
                "gpt-5",
                200,
                100,
                500,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::TOO_MANY_REQUESTS,
            "expected 429 on shared session bucket: {blocked}"
        );
        anyhow::ensure!(blocked["error"]["code"] == "BUDGET_EXCEEDED");
        anyhow::ensure!(blocked["error"]["scope_level"] == "session");

        // Pre-launch external runtime gate blocks when kill switch enabled
        let _ = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &headers,
            Some(json!({
                "scope_level": "provider",
                "provider": "pi",
                "enabled": true,
                "reason": "stop_pi"
            })),
        )
        .await;
        let gate_err = crate::budget_ledger_runtime::enforce_external_runtime_budget_gate(
            &state, session.id, "pi", None,
        )
        .await
        .expect_err("external runtime gate must block active kill switch");
        anyhow::ensure!(gate_err.message.contains("KILL_SWITCH_ACTIVE"));

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_companion_state_machine_and_truthful_replay_invariants()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Companion State Machine Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state);
    let headers = [
        ("x-mdn-agents-subject", "admin-companion"),
        ("x-mdn-agents-roles", "admin"),
    ];

    let outcome: Result<()> = async {
        // --- Reservation A: walk reserved -> dispatched -> held_unknown -> settled ---
        // Verify truthful reserve replay status, strict /dispatch gating, and unsent rejection at every post-dispatch state!
        let payload_a = sample_reserve_payload(
            "companion-state-a",
            Some(tenant_id),
            "mdn-foundry",
            Some("agent-sm"),
            Some("sess-sm"),
            Some("run-sm-a"),
            "openai",
            "gpt-5",
            600,
            400,
            5000,
            Some(120),
        );
        let (st, _, created_a) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_a.clone()),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);
        anyhow::ensure!(created_a["status"] == "reserved");
        let id_a = created_a["reservation_id"]
            .as_str()
            .context("id_a")?
            .to_string();

        // 1. Replay while reserved -> replayed: true, status: "reserved"
        let (st, _, rep_reserved) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_a.clone()),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(rep_reserved["replayed"] == true);
        anyhow::ensure!(rep_reserved["status"] == "reserved");

        // 2. Dispatch -> dispatched; replay reserve MUST report status: "dispatched"
        let (st, _, disp_a) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_a}/dispatch"),
            &headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(disp_a["status"] == "dispatched");
        anyhow::ensure!(disp_a["replayed"] == false);

        let (st, _, rep_dispatched) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_a.clone()),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(rep_dispatched["replayed"] == true);
        anyhow::ensure!(
            rep_dispatched["status"] == "dispatched",
            "reserve replay must report actual status 'dispatched', got: {rep_dispatched}"
        );

        // Reject unsent on dispatched -> 409 RECONCILE_CONFLICT, hold unchanged
        let (st, _, err_unsent_disp) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_a}/reconcile"),
            &headers,
            Some(json!({ "outcome": "unsent" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(err_unsent_disp["error"]["code"] == "RECONCILE_CONFLICT");
        anyhow::ensure!(err_unsent_disp["error"]["reason"] == "invalid_reconcile_transition");
        let (_, _, sum_disp) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(sum_disp["totals"]["reserved_held"]["tokens"] == 1000);
        anyhow::ensure!(sum_disp["totals"]["reserved_held"]["cost_microusd"] == 5000);

        // 3. Transition to held_unknown via outcome_unknown
        let (st, _, held_a) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_a}/reconcile"),
            &headers,
            Some(json!({ "outcome": "outcome_unknown", "error_code": "stream_reset" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(held_a["status"] == "held_unknown");

        // Replay reserve MUST report status: "held_unknown"
        let (st, _, rep_held) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_a.clone()),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(rep_held["replayed"] == true);
        anyhow::ensure!(
            rep_held["status"] == "held_unknown",
            "reserve replay must report actual status 'held_unknown', got: {rep_held}"
        );

        // /dispatch on held_unknown MUST reject with 409
        let (st, _, disp_held_err) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_a}/dispatch"),
            &headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT,
            "expected 409 dispatching held_unknown, got {st}: {disp_held_err}"
        );
        anyhow::ensure!(disp_held_err["error"]["code"] == "INVALID_RESERVATION_STATE");

        // reconcile(unsent) on held_unknown MUST reject with 409 and keep 100% hold!
        let (st, _, err_unsent_held) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_a}/reconcile"),
            &headers,
            Some(json!({ "outcome": "unsent" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(err_unsent_held["error"]["code"] == "RECONCILE_CONFLICT");
        let (_, _, sum_held) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(sum_held["totals"]["reserved_held"]["tokens"] == 1000);
        anyhow::ensure!(sum_held["totals"]["reserved_held"]["cost_microusd"] == 5000);

        // 4. Settle via succeeded
        let (st, _, settled_a) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_a}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 300, "output_tokens": 100, "actual_cost_microusd": 1800 }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(settled_a["status"] == "settled");

        // Replay reserve MUST report status: "settled"
        let (st, _, rep_settled) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_a),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(rep_settled["replayed"] == true);
        anyhow::ensure!(
            rep_settled["status"] == "settled",
            "reserve replay must report actual status 'settled', got: {rep_settled}"
        );

        // /dispatch on settled MUST reject with 409
        let (st, _, disp_settled_err) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_a}/dispatch"),
            &headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(disp_settled_err["error"]["code"] == "INVALID_RESERVATION_STATE");

        // reconcile(unsent) on settled MUST reject with 409 RECONCILE_CONFLICT and keep settled totals unchanged
        let (st, _, err_unsent_settled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_a}/reconcile"),
            &headers,
            Some(json!({ "outcome": "unsent" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(err_unsent_settled["error"]["code"] == "RECONCILE_CONFLICT");
        let (_, _, sum_settled) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(sum_settled["totals"]["reserved_held"]["tokens"] == 0);
        anyhow::ensure!(sum_settled["totals"]["actual_settled"]["tokens"] == 400);
        anyhow::ensure!(sum_settled["totals"]["actual_settled"]["cost_microusd"] == 1800);

        // --- Reservation B: reserved expires before /dispatch -> /dispatch 409, reserve replay reports expired_held_unknown ---
        let payload_b = sample_reserve_payload(
            "companion-state-b-expired-reserved",
            Some(tenant_id),
            "mdn-foundry",
            Some("agent-sm"),
            Some("sess-sm"),
            Some("run-sm-b"),
            "openai",
            "gpt-5",
            250,
            250,
            2000,
            Some(10),
        );
        let (st, _, created_b) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_b.clone()),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);
        let id_b = created_b["reservation_id"]
            .as_str()
            .context("id_b")?
            .to_string();

        sqlx::query(
            "UPDATE budget_reservations SET expires_at = NOW() - INTERVAL '10 seconds' WHERE id = $1",
        )
        .bind(Uuid::parse_str(&id_b)?)
        .execute(&pool)
        .await?;

        // Direct reserve replay (without any prior reaper call) MUST reap conservatively and report status: "expired_held_unknown"
        let (st, _, rep_exp_b) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_b),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(rep_exp_b["replayed"] == true);
        anyhow::ensure!(
            rep_exp_b["status"] == "expired_held_unknown",
            "reserve replay must never fabricate 'reserved' for expired lease: {rep_exp_b}"
        );

        // /dispatch on expired_held_unknown MUST reject with 409
        let (st, _, disp_exp_b) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_b}/dispatch"),
            &headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(disp_exp_b["error"]["code"] == "INVALID_RESERVATION_STATE");

        // reconcile(unsent) on expired_held_unknown MUST reject with 409 and retain 100% hold (500 tokens / 2000 microusd)
        let (st, _, unsent_exp_b) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_b}/reconcile"),
            &headers,
            Some(json!({ "outcome": "unsent" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CONFLICT);
        anyhow::ensure!(unsent_exp_b["error"]["code"] == "RECONCILE_CONFLICT");

        // --- Reservation C: dispatched expires BEFORE reaper runs -> /dispatch MUST reject with 409 RESERVATION_EXPIRED ---
        let payload_c = sample_reserve_payload(
            "companion-state-c-expired-dispatched",
            Some(tenant_id),
            "mdn-foundry",
            Some("agent-sm"),
            Some("sess-sm"),
            Some("run-sm-c"),
            "openai",
            "gpt-5",
            300,
            200,
            3000,
            Some(10),
        );
        let (st, _, created_c) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_c.clone()),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);
        let id_c = created_c["reservation_id"]
            .as_str()
            .context("id_c")?
            .to_string();

        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_c}/dispatch"),
            &headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        sqlx::query(
            "UPDATE budget_reservations SET expires_at = NOW() - INTERVAL '10 seconds' WHERE id = $1",
        )
        .bind(Uuid::parse_str(&id_c)?)
        .execute(&pool)
        .await?;

        let (st, _, disp_exp_c) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_c}/dispatch"),
            &headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT,
            "expired dispatched reservation must reject /dispatch with 409, got {st}: {disp_exp_c}"
        );
        anyhow::ensure!(disp_exp_c["error"]["code"] == "RESERVATION_EXPIRED");

        // Reserve replay on C also truthfully reports expired_held_unknown
        let (st, _, rep_exp_c) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload_c),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        anyhow::ensure!(rep_exp_c["replayed"] == true);
        anyhow::ensure!(rep_exp_c["status"] == "expired_held_unknown");

        let (st, _, snapshot) = send_json_request(
            &app,
            Method::GET,
            &format!("/v1/budgets/reservations/{id_c}"),
            &headers,
            None,
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::OK
                && snapshot["status"] == "expired_held_unknown"
                && snapshot["expired_at"].is_string()
                && snapshot["provider_request_id"].is_null()
                && snapshot["provider_request_id_bound"] == false
                && snapshot["released"].is_null(),
            "{st} {snapshot}"
        );

        // Final check: both B (500/2000) and C (500/3000) retain 100% conservative hold (1000 tokens / 5000 microusd)!
        let (_, _, final_sum) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &headers, None).await;
        anyhow::ensure!(final_sum["totals"]["expired_held_unknown_count"] == 2);
        anyhow::ensure!(final_sum["totals"]["reserved_held"]["tokens"] == 1000);
        anyhow::ensure!(final_sum["totals"]["reserved_held"]["cost_microusd"] == 5000);

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_trusted_settlement_auth_evidence_and_provider_request_id_conflict()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _no_dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust_tenant = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID", "1");
    let _trust_subject = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "1");
    let _ingress = EnvVarGuard::set(
        "MDN_AGENTS_TRUSTED_INGRESS_TOKEN",
        "trusted-ingress-audit-r1-0123456789",
    );
    let _svc_token = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "budget-svc-audit-r1-0123456789",
    );
    let _settle_token = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SETTLEMENT_TOKEN",
        "budget-settle-audit-r1-0123456789",
    );

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let suffix = Uuid::new_v4().simple().to_string();
    let role_name = format!("mdn_bud_settle_{}", &suffix[..12]);
    let tenant_a = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_a, "Audit R1 Settlement Tenant").await?;
    for (uid, role) in [
        ("operator", "operator"),
        ("admin", "admin"),
        ("viewer", "viewer"),
    ] {
        sqlx::query("INSERT INTO memberships (tenant_id, user_id, role) VALUES ($1, $2, $3)")
            .bind(tenant_a)
            .bind(uid)
            .bind(role)
            .execute(&admin_pool)
            .await?;
    }

    sqlx::raw_sql(&format!(
        "CREATE ROLE {role_name} NOLOGIN NOSUPERUSER NOBYPASSRLS;
         GRANT USAGE ON SCHEMA public TO {role_name};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role_name};"
    ))
    .execute(&admin_pool)
    .await?;

    let role_clone = role_name.clone();
    let rls_pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let set_role = format!("SET ROLE {role_clone}");
            Box::pin(async move {
                conn.execute(set_role.as_str()).await?;
                let tid = current_request_tenant_id(tenant_a);
                conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                    .await?;
                conn.execute("SET mandoforge.platform_admin = 'false'")
                    .await?;
                Ok(())
            })
        })
        .before_acquire(move |conn, _| {
            Box::pin(async move {
                let tid = current_request_tenant_id(tenant_a);
                conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                    .await?;
                conn.execute("SET mandoforge.platform_admin = 'false'")
                    .await?;
                Ok(true)
            })
        })
        .connect(&database_url)
        .await?;

    let state = pg_test_state(rls_pool.clone(), tenant_a, TenantRuntimeMode::TenantRouted);
    let app = build_router(state);

    let tenant_a_str = tenant_a.to_string();
    let svc_headers = [
        ("x-mdn-agents-tenant-id", tenant_a_str.as_str()),
        ("authorization", "Bearer budget-svc-audit-r1-0123456789"),
    ];
    let settler_headers = [
        ("x-mdn-agents-tenant-id", tenant_a_str.as_str()),
        ("authorization", "Bearer budget-settle-audit-r1-0123456789"),
    ];
    let op_headers = [
        ("x-mdn-agents-tenant-id", tenant_a_str.as_str()),
        (
            "authorization",
            "Bearer trusted-ingress-audit-r1-0123456789",
        ),
        ("x-mdn-agents-subject", "operator"),
    ];

    let outcome: Result<()> = async {
        // 1. Service reserves & dispatches K (100/312) and marks outcome_unknown -> held_unknown
        let (st, _, res_k) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(sample_reserve_payload(
                "audit-r1-k",
                Some(tenant_a),
                "mdn-foundry",
                Some("a"),
                Some("s"),
                Some("r"),
                "synthetic",
                "fake",
                40,
                60,
                312,
                Some(120),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "res_k failed: {res_k}");
        let id_k = res_k["reservation_id"].as_str().context("id_k")?;

        // Ordinary operator CANNOT dispatch a service-created reservation -> 403 DISPATCH_FORBIDDEN
        let (st, _, op_disp) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/dispatch"),
            &op_headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::FORBIDDEN,
            "operator must not dispatch service reservation: {st} {op_disp}"
        );
        anyhow::ensure!(op_disp["error"]["code"] == "DISPATCH_FORBIDDEN");

        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/dispatch"),
            &svc_headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "outcome_unknown",
                "provider_request_id": "record-88"
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        // Once provider_request_id="record-88" is bound during held_unknown, supplying a DIFFERENT
        // provider_request_id on outcome_unknown OR on transition to settled MUST fail with 409 RECONCILE_CONFLICT!
        let (st, _, swap_unk) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "outcome_unknown",
                "provider_request_id": "forged-pid"
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT,
            "swapping provider_request_id on held_unknown must return 409: {st} {swap_unk}"
        );
        anyhow::ensure!(swap_unk["error"]["code"] == "RECONCILE_CONFLICT");
        anyhow::ensure!(swap_unk["error"]["reason"] == "provider_request_id_mismatch");

        let (st, _, swap_settle) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 },
                "provider_request_id": "forged-pid"
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT,
            "swapping provider_request_id on held_unknown->settled must return 409: {st} {swap_settle}"
        );
        anyhow::ensure!(swap_settle["error"]["code"] == "RECONCILE_CONFLICT");
        anyhow::ensure!(swap_settle["error"]["reason"] == "provider_request_id_mismatch");

        // Ordinary operator attempting succeeded 0/0/0 MUST get 403 SETTLEMENT_FORBIDDEN (hold untouched!)
        let (st, _, op_zero) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &op_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::FORBIDDEN,
            "operator must not preempt service settlement: {st} {op_zero}"
        );
        anyhow::ensure!(op_zero["error"]["code"] == "SETTLEMENT_FORBIDDEN");

        // Even service bearer attempting UNVERIFIED succeeded 0/0/0 MUST get 422 UNVERIFIED_ZERO_USAGE_SETTLEMENT!
        let (st, _, svc_zero) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::UNPROCESSABLE_ENTITY,
            "unverified service zero settlement must fail with 422: {st} {svc_zero}"
        );
        anyhow::ensure!(svc_zero["error"]["code"] == "UNVERIFIED_ZERO_USAGE_SETTLEMENT");

        // Hold MUST still be 100/312 intact so real service settlement succeeds cleanly!
        let (_, _, sum_before) =
            send_json_request(&app, Method::GET, "/v1/budgets/summary", &svc_headers, None).await;
        anyhow::ensure!(sum_before["totals"]["reserved_held"]["tokens"] == 100);
        anyhow::ensure!(sum_before["totals"]["reserved_held"]["cost_microusd"] == 312);

        // Settle real usage omitting provider_request_id -> preserves first-bound "record-88" atomically via COALESCE!
        let (st, _, real_settled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "real settlement must succeed: {real_settled}");
        anyhow::ensure!(real_settled["settled"]["total_tokens"] == 40);
        anyhow::ensure!(real_settled["settled"]["actual_cost_microusd"] == 88);
        let entry_k = real_settled["ledger_entry_id"]
            .as_str()
            .context("entry_k")?
            .to_string();

        // Ledger entry MUST preserve the first-bound provider_request_id ("record-88")!
        let (_, _, ledger_k) =
            send_json_request(&app, Method::GET, "/v1/budgets/ledger", &svc_headers, None).await;
        anyhow::ensure!(
            ledger_k["entries"][0]["provider_request_id"] == "record-88",
            "expected preserved provider_request_id 'record-88': {ledger_k}"
        );

        // Ordinary operator MUST NOT bypass settled-replay authority checks on another actor's reservation (403 SETTLEMENT_FORBIDDEN).
        let (st, _, op_replay) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &op_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 },
                "provider_request_id": "record-88"
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::FORBIDDEN && op_replay["error"]["code"] == "SETTLEMENT_FORBIDDEN",
            "operator must not probe/replay another caller's settled reservation: {st} {op_replay}"
        );

        // Trusted settlement caller CAN idempotently replay already-settled immutable fact (200 replayed=true)
        let (st, _, svc_replay) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 },
                "provider_request_id": "record-88"
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "service replay of settled fact failed: {svc_replay}");
        anyhow::ensure!(svc_replay["replayed"] == true);
        anyhow::ensure!(svc_replay["ledger_entry_id"] == entry_k);

        // Swapped provider_request_id on settled replay MUST return 409 RECONCILE_CONFLICT!
        let (st, _, pid_conflict) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_k}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 },
                "provider_request_id": "different"
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT,
            "swapped provider_request_id must return 409: {st} {pid_conflict}"
        );
        anyhow::ensure!(pid_conflict["error"]["code"] == "RECONCILE_CONFLICT");

        // 2. Reservation J expires after dispatch -> operator blocked (403); bare failed_unbilled blocked (422);
        //    ambiguous error_code ("timeout") blocked (422); verified pre-execution error_code + proof via settler token -> 200 OK!
        let (st, _, res_j) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(sample_reserve_payload(
                "audit-r1-j",
                Some(tenant_a),
                "mdn-foundry",
                Some("a"),
                Some("s"),
                Some("r"),
                "synthetic",
                "fake",
                40,
                60,
                312,
                Some(10),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);
        let id_j = res_j["reservation_id"].as_str().context("id_j")?;
        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_j}/dispatch"),
            &svc_headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        sqlx::query(
            "UPDATE budget_reservations SET expires_at = NOW() - INTERVAL '15 seconds' WHERE id = $1",
        )
        .bind(Uuid::parse_str(id_j)?)
        .execute(&admin_pool)
        .await?;

        let (st, _, op_unbilled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_j}/reconcile"),
            &op_headers,
            Some(json!({ "outcome": "failed_unbilled" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::FORBIDDEN);
        anyhow::ensure!(op_unbilled["error"]["code"] == "SETTLEMENT_FORBIDDEN");

        let (st, _, bare_svc_unbilled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_j}/reconcile"),
            &svc_headers,
            Some(json!({ "outcome": "failed_unbilled" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::UNPROCESSABLE_ENTITY);
        anyhow::ensure!(bare_svc_unbilled["error"]["code"] == "UNVERIFIED_UNBILLED_RELEASE");

        let (st, _, ambiguous_unbilled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_j}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "failed_unbilled",
                "error_code": "timeout",
                "provider_request_id": "req-timeout"
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::UNPROCESSABLE_ENTITY);
        anyhow::ensure!(ambiguous_unbilled["error"]["code"] == "UNVERIFIED_UNBILLED_RELEASE");

        // Dedicated settlement token with verified pre-execution evidence releases cleanly!
        let (st, _, ok_unbilled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_j}/reconcile"),
            &settler_headers,
            Some(json!({
                "outcome": "failed_unbilled",
                "error_code": "provider_400_invalid_request",
                "provider_request_id": "req-400-verified",
                "proof": {
                    "kind": "provider_pre_execution_rejection",
                    "http_status": 400
                }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "verified failed_unbilled failed: {ok_unbilled}");
        anyhow::ensure!(ok_unbilled["released"]["tokens"] == 100);
        anyhow::ensure!(ok_unbilled["released"]["cost_microusd"] == 312);

        // 3. Verified zero-usage succeeded with provider_request_id + attested_zero_usage succeeds cleanly!
        let (st, _, res_m) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(sample_reserve_payload(
                "audit-r1-m-zero-attested",
                Some(tenant_a),
                "mdn-foundry",
                Some("a"),
                Some("s"),
                Some("r"),
                "synthetic",
                "fake",
                40,
                60,
                312,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED);
        let id_m = res_m["reservation_id"].as_str().context("id_m")?;
        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_m}/dispatch"),
            &svc_headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);
        let (st, _, ok_zero) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{id_m}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 },
                "provider_request_id": "req-zero-attested-1",
                "proof": {
                    "kind": "provider_receipt",
                    "attested_zero_usage": true
                }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "attested zero usage failed: {ok_zero}");
        anyhow::ensure!(ok_zero["status"] == "settled");

        Ok(())
    }
    .await;

    rls_pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_a).await?;
    reset_global_budget_state(&admin_pool).await?;
    sqlx::raw_sql(&format!(
        "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {role_name};
         REVOKE USAGE ON SCHEMA public FROM {role_name};
         DROP ROLE IF EXISTS {role_name};"
    ))
    .execute(&admin_pool)
    .await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_all_seven_kill_switches_block_pre_dispatch_and_serialize()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _no_dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust_tenant = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID", "1");
    let _trust_subject = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "1");
    let _ingress = EnvVarGuard::set(
        "MDN_AGENTS_TRUSTED_INGRESS_TOKEN",
        "trusted-ingress-ks-dispatch-0123456789",
    );
    let _svc_token = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "budget-svc-ks-dispatch-0123456789",
    );
    let _plat_token = EnvVarGuard::set(
        "MDN_AGENTS_PLATFORM_ADMIN_TOKEN",
        "platform-admin-ks-dispatch-0123456789",
    );

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "KS Pre-Dispatch Tenant").await?;
    sqlx::query("INSERT INTO memberships (tenant_id, user_id, role) VALUES ($1, 'admin', 'admin')")
        .bind(tenant_id)
        .execute(&admin_pool)
        .await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 12).await?;
    let state = pg_test_state(pool.clone(), tenant_id, TenantRuntimeMode::TenantRouted);
    let app = build_router(state);

    let tid_str = tenant_id.to_string();
    let svc_h = [
        ("x-mdn-agents-tenant-id", tid_str.as_str()),
        ("authorization", "Bearer budget-svc-ks-dispatch-0123456789"),
    ];
    let tenant_admin_h = [
        ("x-mdn-agents-tenant-id", tid_str.as_str()),
        (
            "authorization",
            "Bearer trusted-ingress-ks-dispatch-0123456789",
        ),
        ("x-mdn-agents-subject", "admin"),
    ];
    let plat_admin_h = [
        ("x-mdn-agents-tenant-id", tid_str.as_str()),
        (
            "authorization",
            "Bearer platform-admin-ks-dispatch-0123456789",
        ),
    ];

    let outcome: Result<()> = async {
        let cases = vec![
            ("global", true, json!({ "scope_level": "global", "enabled": true, "reason": "ks_global" })),
            ("tenant", false, json!({ "scope_level": "tenant", "enabled": true, "reason": "ks_tenant" })),
            ("agent", false, json!({ "scope_level": "agent", "scope_key": "a", "enabled": true, "reason": "ks_agent" })),
            ("session", false, json!({ "scope_level": "session", "scope_key": "s", "enabled": true, "reason": "ks_session" })),
            ("run", false, json!({ "scope_level": "run", "scope_key": "r", "enabled": true, "reason": "ks_run" })),
            ("provider", false, json!({ "scope_level": "provider", "provider": "synthetic", "enabled": true, "reason": "ks_provider" })),
            ("model", false, json!({ "scope_level": "model", "model": "fake", "enabled": true, "reason": "ks_model" })),
        ];

        for (level, is_global, enable_body) in cases {
            // 1. Reserve BEFORE kill switch is enabled
            let payload = sample_reserve_payload(
                &format!("pre-dispatch-ks-{level}"),
                Some(tenant_id),
                "mdn-foundry",
                Some("a"),
                Some("s"),
                Some("r"),
                "synthetic",
                "fake",
                40,
                60,
                312,
                Some(120),
            );
            let (st, _, res) = send_json_request(
                &app,
                Method::POST,
                "/v1/budgets/reservations",
                &svc_h,
                Some(payload.clone()),
            )
            .await;
            anyhow::ensure!(st == StatusCode::CREATED, "reserve for {level} failed: {res}");
            let res_id = res["reservation_id"].as_str().context("res_id")?.to_string();

            // 2. Activate kill switch AFTER reserve and BEFORE first /dispatch
            let ks_headers = if is_global { &plat_admin_h[..] } else { &tenant_admin_h[..] };
            let (st, _, ks_resp) = send_json_request(
                &app,
                Method::PUT,
                "/v1/budgets/kill-switches",
                ks_headers,
                Some(enable_body.clone()),
            )
            .await;
            anyhow::ensure!(st == StatusCode::OK, "enable {level} ks failed: {ks_resp}");

            // 3. First /dispatch MUST be blocked with 403 KILL_SWITCH_ACTIVE and keep status == "reserved"!
            let (st, _, disp_denied) = send_json_request(
                &app,
                Method::POST,
                &format!("/v1/budgets/reservations/{res_id}/dispatch"),
                &svc_h,
                Some(json!({})),
            )
            .await;
            anyhow::ensure!(
                st == StatusCode::FORBIDDEN,
                "first /dispatch must be blocked by {level} kill switch, got {st}: {disp_denied}"
            );
            anyhow::ensure!(disp_denied["error"]["code"] == "KILL_SWITCH_ACTIVE");
            anyhow::ensure!(disp_denied["error"]["scope_level"] == level);
            anyhow::ensure!(disp_denied["error"]["retryable"] == false);

            // Replay reserve confirms reservation stayed "reserved" (never transitioned to dispatched!)
            let (st, _, rep) = send_json_request(
                &app,
                Method::POST,
                "/v1/budgets/reservations",
                &svc_h,
                Some(payload),
            )
            .await;
            anyhow::ensure!(st == StatusCode::OK);
            anyhow::ensure!(rep["status"] == "reserved", "must remain reserved: {rep}");

            // 4. Disable kill switch -> /dispatch now succeeds cleanly, then release via unsent on a fresh or settle!
            let mut disable_body = enable_body.clone();
            disable_body["enabled"] = json!(false);
            let (st, _, _) = send_json_request(
                &app,
                Method::PUT,
                "/v1/budgets/kill-switches",
                ks_headers,
                Some(disable_body),
            )
            .await;
            anyhow::ensure!(st == StatusCode::OK);

            let (st, _, disp_ok) = send_json_request(
                &app,
                Method::POST,
                &format!("/v1/budgets/reservations/{res_id}/dispatch"),
                &svc_h,
                Some(json!({})),
            )
            .await;
            anyhow::ensure!(st == StatusCode::OK, "dispatch after disable failed: {disp_ok}");
            anyhow::ensure!(disp_ok["status"] == "dispatched");
            anyhow::ensure!(disp_ok["replayed"] == false);
        }

        // 5. Concurrent /dispatch + kill-switch toggle serialization (zero deadlocks, only 200 or 403)
        let mut tasks = Vec::new();
        for i in 0..8usize {
            let (st, _, res) = send_json_request(
                &app,
                Method::POST,
                "/v1/budgets/reservations",
                &svc_h,
                Some(sample_reserve_payload(
                    &format!("ks-race-{i}"),
                    Some(tenant_id),
                    "mdn-foundry",
                    Some("a"),
                    Some("s"),
                    Some("r"),
                    "synthetic",
                    "fake",
                    10,
                    10,
                    50,
                    Some(120),
                )),
            )
            .await;
            anyhow::ensure!(st == StatusCode::CREATED);
            let rid = res["reservation_id"].as_str().context("rid")?.to_string();
            let app_c = app.clone();
            let tid_c = tid_str.clone();
            tasks.push(tokio::spawn(async move {
                let h = [
                    ("x-mdn-agents-tenant-id", tid_c.as_str()),
                    ("authorization", "Bearer budget-svc-ks-dispatch-0123456789"),
                ];
                send_json_request(
                    &app_c,
                    Method::POST,
                    &format!("/v1/budgets/reservations/{rid}/dispatch"),
                    &h,
                    Some(json!({})),
                )
                .await
            }));
        }
        let app_ks = app.clone();
        let tid_ks = tid_str.clone();
        let ks_task = tokio::spawn(async move {
            let h = [
                ("x-mdn-agents-tenant-id", tid_ks.as_str()),
                ("authorization", "Bearer trusted-ingress-ks-dispatch-0123456789"),
                ("x-mdn-agents-subject", "admin"),
            ];
            let (st1, _, _) = send_json_request(
                &app_ks,
                Method::PUT,
                "/v1/budgets/kill-switches",
                &h,
                Some(json!({ "scope_level": "tenant", "enabled": true, "reason": "race_on" })),
            )
            .await;
            let (st2, _, _) = send_json_request(
                &app_ks,
                Method::PUT,
                "/v1/budgets/kill-switches",
                &h,
                Some(json!({ "scope_level": "tenant", "enabled": false, "reason": "race_off" })),
            )
            .await;
            (st1, st2)
        });
        for t in tasks {
            let (st, _, body) = t.await?;
            anyhow::ensure!(
                st == StatusCode::OK || st == StatusCode::FORBIDDEN,
                "concurrent dispatch/ks must only return 200 or 403 (zero 500/deadlock), got {st}: {body}"
            );
        }
        let (st1, st2) = ks_task.await?;
        anyhow::ensure!(st1 == StatusCode::OK && st2 == StatusCode::OK);

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_platform_vs_tenant_admin_separation_and_rls() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _no_dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust_tenant = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID", "1");
    let _trust_subject = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "1");
    let _ingress = EnvVarGuard::set(
        "MDN_AGENTS_TRUSTED_INGRESS_TOKEN",
        "trusted-ingress-plat-sep-0123456789",
    );
    let _svc_token = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "budget-svc-plat-sep-0123456789",
    );
    let _plat_token = EnvVarGuard::set(
        "MDN_AGENTS_PLATFORM_ADMIN_TOKEN",
        "platform-admin-plat-sep-0123456789",
    );
    let _plat_subjects = EnvVarGuard::set("MDN_AGENTS_PLATFORM_ADMIN_SUBJECTS", "plat-root");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let suffix = Uuid::new_v4().simple().to_string();
    let role_name = format!("mdn_bud_psep_{}", &suffix[..12]);
    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_a, "Platform Sep Tenant A").await?;
    create_pg_tenant(&admin_pool, tenant_b, "Platform Sep Tenant B").await?;
    // Bonly is Admin ONLY in Tenant B; plat-root is in MDN_AGENTS_PLATFORM_ADMIN_SUBJECTS + Admin in Tenant B.
    sqlx::query("INSERT INTO memberships (tenant_id, user_id, role) VALUES ($1, 'Bonly', 'admin'), ($1, 'plat-root', 'admin')")
        .bind(tenant_b)
        .execute(&admin_pool)
        .await?;

    sqlx::raw_sql(&format!(
        "CREATE ROLE {role_name} NOLOGIN NOSUPERUSER NOBYPASSRLS;
         GRANT USAGE ON SCHEMA public TO {role_name};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role_name};"
    ))
    .execute(&admin_pool)
    .await?;

    let role_clone = role_name.clone();
    let rls_pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let set_role = format!("SET ROLE {role_clone}");
            Box::pin(async move {
                conn.execute(set_role.as_str()).await?;
                let tid = current_request_tenant_id(tenant_a);
                conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                    .await?;
                conn.execute("SET mandoforge.platform_admin = 'false'")
                    .await?;
                Ok(())
            })
        })
        .before_acquire(move |conn, _| {
            Box::pin(async move {
                let tid = current_request_tenant_id(tenant_a);
                conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                    .await?;
                conn.execute("SET mandoforge.platform_admin = 'false'")
                    .await?;
                Ok(true)
            })
        })
        .connect(&database_url)
        .await?;

    let state = pg_test_state(rls_pool.clone(), tenant_a, TenantRuntimeMode::TenantRouted);
    let app = build_router(state);

    let ta = tenant_a.to_string();
    let tb = tenant_b.to_string();
    let bonly_a = [
        ("x-mdn-agents-tenant-id", ta.as_str()),
        (
            "authorization",
            "Bearer trusted-ingress-plat-sep-0123456789",
        ),
        ("x-mdn-agents-subject", "Bonly"),
    ];
    let bonly_b = [
        ("x-mdn-agents-tenant-id", tb.as_str()),
        (
            "authorization",
            "Bearer trusted-ingress-plat-sep-0123456789",
        ),
        ("x-mdn-agents-subject", "Bonly"),
    ];
    let plat_subj_b = [
        ("x-mdn-agents-tenant-id", tb.as_str()),
        (
            "authorization",
            "Bearer trusted-ingress-plat-sep-0123456789",
        ),
        ("x-mdn-agents-subject", "plat-root"),
    ];
    let svc_a = [
        ("x-mdn-agents-tenant-id", ta.as_str()),
        ("authorization", "Bearer budget-svc-plat-sep-0123456789"),
    ];

    let outcome: Result<()> = async {
        // 1. Bonly attempting global kill switch under Tenant A -> 403 (no roles in A)
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &bonly_a,
            Some(json!({ "scope_level": "global", "enabled": true, "reason": "Bonly" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::FORBIDDEN);

        // 2. Bonly attempting global kill switch & global policy under Tenant B -> 403 PLATFORM_ADMIN_REQUIRED!
        let (st, _, ks_deny) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &bonly_b,
            Some(json!({ "scope_level": "global", "enabled": true, "reason": "Bonly" })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::FORBIDDEN,
            "tenant-only admin Bonly must receive 403 on global kill switch, got {st}: {ks_deny}"
        );
        anyhow::ensure!(ks_deny["error"]["code"] == "PLATFORM_ADMIN_REQUIRED");

        let (st, _, pol_deny) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &bonly_b,
            Some(json!({ "scope_level": "global", "max_tokens": 1, "enabled": true })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::FORBIDDEN,
            "tenant-only admin Bonly must receive 403 on global policy, got {st}: {pol_deny}"
        );
        anyhow::ensure!(pol_deny["error"]["code"] == "PLATFORM_ADMIN_REQUIRED");

        // 3. Bonly CAN still write Tenant B's own tenant-scoped kill switch (200 OK),
        //    and Tenant A's reserve + dispatch remain 100% unaffected!
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &bonly_b,
            Some(json!({ "scope_level": "tenant", "enabled": true, "reason": "tenant_b_only" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, res_a) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_a,
            Some(sample_reserve_payload(
                "tenant-a-unaffected",
                Some(tenant_a),
                "mdn-foundry",
                Some("a"),
                Some("s"),
                Some("r"),
                "synthetic",
                "fake",
                40,
                60,
                312,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "Tenant A reserve must succeed: {res_a}");
        let res_a_id = res_a["reservation_id"].as_str().context("res_a_id")?;
        let (st, _, disp_a) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_a_id}/dispatch"),
            &svc_a,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "Tenant A dispatch must succeed: {disp_a}");

        // 4. Direct PG FORCE RLS verification: NOBYPASSRLS role without mandoforge.platform_admin='true'
        //    CANNOT INSERT global rows into budget_kill_switches or budget_policies!
        let mut rls_tx = rls_pool.begin().await?;
        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, TRUE), set_config('mandoforge.platform_admin', 'false', TRUE)")
            .bind(&tb)
            .execute(&mut *rls_tx)
            .await?;
        let rls_ks_err = sqlx::query(
            "INSERT INTO budget_kill_switches (switch_key, tenant_id, scope_rank, scope_level, scope_key, enabled, reason, updated_by)
             VALUES ('global|global|global|p=*|m=*', NULL, 0, 'global', 'global', TRUE, 'rls_bypass', 'Bonly')",
        )
        .execute(&mut *rls_tx)
        .await
        .expect_err("PG FORCE RLS must reject global kill switch INSERT without platform_admin GUC");
        anyhow::ensure!(
            rls_ks_err.to_string().to_ascii_lowercase().contains("row-level security"),
            "expected RLS violation, got: {rls_ks_err}"
        );
        rls_tx.rollback().await?;

        let mut rls_tx2 = rls_pool.begin().await?;
        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, TRUE), set_config('mandoforge.platform_admin', 'false', TRUE)")
            .bind(&tb)
            .execute(&mut *rls_tx2)
            .await?;
        let rls_pol_err = sqlx::query(
            "INSERT INTO budget_policies (bucket_key, tenant_id, scope_rank, scope_level, scope_key, max_tokens, enabled, updated_by)
             VALUES ('global', NULL, 0, 'global', 'global', 1, TRUE, 'Bonly')",
        )
        .execute(&mut *rls_tx2)
        .await
        .expect_err("PG FORCE RLS must reject global policy INSERT without platform_admin GUC");
        anyhow::ensure!(
            rls_pol_err.to_string().to_ascii_lowercase().contains("row-level security"),
            "expected RLS violation, got: {rls_pol_err}"
        );
        rls_tx2.rollback().await?;

        // 5. Explicit allowlisted Platform Admin subject (`plat-root`) CAN write global kill switch (200 OK)!
        let (st, _, ok_plat) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/kill-switches",
            &plat_subj_b,
            Some(json!({ "scope_level": "global", "enabled": true, "reason": "authorized_global_stop" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "allowlisted platform admin must succeed: {ok_plat}");

        let (st, _, blocked_a) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_a,
            Some(sample_reserve_payload(
                "tenant-a-blocked-by-plat",
                Some(tenant_a),
                "mdn-foundry",
                None,
                None,
                None,
                "synthetic",
                "fake",
                10,
                10,
                10,
                Some(60),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::FORBIDDEN);
        anyhow::ensure!(blocked_a["error"]["code"] == "KILL_SWITCH_ACTIVE");

        Ok(())
    }
    .await;

    rls_pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_a).await?;
    cleanup_pg_tenant(&admin_pool, tenant_b).await?;
    reset_global_budget_state(&admin_pool).await?;
    sqlx::raw_sql(&format!(
        "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {role_name};
         REVOKE USAGE ON SCHEMA public FROM {role_name};
         DROP ROLE IF EXISTS {role_name};"
    ))
    .execute(&admin_pool)
    .await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_cold_pool_16_concurrency_non_default_tenant_zero_rls_errors()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _no_dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust_tenant = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID", "1");
    let _trust_subject = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "1");
    let _ingress = EnvVarGuard::set(
        "MDN_AGENTS_TRUSTED_INGRESS_TOKEN",
        "trusted-ingress-cold-pool-0123456789",
    );
    let _svc_token = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "budget-svc-cold-pool-0123456789",
    );

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let suffix = Uuid::new_v4().simple().to_string();
    let role_name = format!("mdn_bud_cold_{}", &suffix[..12]);
    let default_tenant = Uuid::parse_str(DEFAULT_TENANT_ID)?;
    let non_default_tenant = Uuid::new_v4();
    anyhow::ensure!(non_default_tenant != default_tenant);
    create_pg_tenant(
        &admin_pool,
        non_default_tenant,
        "Cold Pool Non-Default Tenant",
    )
    .await?;
    sqlx::query(
        "INSERT INTO memberships (tenant_id, user_id, role) VALUES ($1, 'cold-admin', 'admin')",
    )
    .bind(non_default_tenant)
    .execute(&admin_pool)
    .await?;

    // Seed tenant policy (300 tokens / 936 microusd) via admin_pool before starting the brand-new COLD pool!
    let tenant_key = non_default_tenant.to_string();
    let bucket_key = format!("tenant:{tenant_key}");
    sqlx::query(
        "INSERT INTO budget_policies (bucket_key, tenant_id, scope_rank, scope_level, scope_key, max_tokens, max_cost_microusd, enabled, updated_by)
         VALUES ($1, $2, 1, 'tenant', $3, 300, 936, TRUE, 'setup')
         ON CONFLICT (bucket_key) DO UPDATE SET max_tokens = 300, max_cost_microusd = 936, enabled = TRUE",
    )
    .bind(&bucket_key)
    .bind(non_default_tenant)
    .bind(&tenant_key)
    .execute(&admin_pool)
    .await?;

    sqlx::raw_sql(&format!(
        "CREATE ROLE {role_name} NOLOGIN NOSUPERUSER NOBYPASSRLS;
         GRANT USAGE ON SCHEMA public TO {role_name};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role_name};"
    ))
    .execute(&admin_pool)
    .await?;

    // Construct a 100% COLD PgPool (min_connections = 0, connect_lazy) with the EXACT main.rs hook pattern
    // bound to `default_tenant`, while ALL 16 concurrent callers target `non_default_tenant`!
    let role_clone = role_name.clone();
    let cold_pool = PgPoolOptions::new()
        .min_connections(0)
        .max_connections(20)
        .after_connect(move |conn, _| {
            let set_role = format!("SET ROLE {role_clone}");
            Box::pin(async move {
                conn.execute(set_role.as_str()).await?;
                let tid = current_request_tenant_id(default_tenant);
                conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                    .await?;
                conn.execute("SET mandoforge.platform_admin = 'false'")
                    .await?;
                Ok(())
            })
        })
        .before_acquire(move |conn, _| {
            Box::pin(async move {
                let tid = current_request_tenant_id(default_tenant);
                conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                    .await?;
                conn.execute("SET mandoforge.platform_admin = 'false'")
                    .await?;
                Ok(true)
            })
        })
        .connect_lazy(&database_url)?;

    // Note: AppState configured_tenant_id is `default_tenant`, NOT `non_default_tenant`!
    let state = pg_test_state(
        cold_pool.clone(),
        default_tenant,
        TenantRuntimeMode::TenantRouted,
    );
    let app = build_router(state);

    let outcome: Result<()> = async {
        // Phase 1: 16 simultaneous cold-start reserve requests via service bearer on non-default tenant
        let mut tasks = Vec::new();
        for i in 0..16usize {
            let app_c = app.clone();
            let tid_c = tenant_key.clone();
            tasks.push(tokio::spawn(async move {
                send_json_request(
                    &app_c,
                    Method::POST,
                    "/v1/budgets/reservations",
                    &[
                        ("x-mdn-agents-tenant-id", tid_c.as_str()),
                        ("authorization", "Bearer budget-svc-cold-pool-0123456789"),
                    ],
                    Some(sample_reserve_payload(
                        &format!("cold-racer-{i}"),
                        Some(non_default_tenant),
                        "mdn-foundry",
                        Some("a"),
                        Some("s"),
                        Some("r"),
                        "synthetic",
                        "fake",
                        40,
                        60,
                        312,
                        Some(120),
                    )),
                )
                .await
            }));
        }

        let mut created = 0usize;
        let mut exceeded = 0usize;
        for t in tasks {
            let (st, _, body) = t.await?;
            if st == StatusCode::CREATED {
                created += 1;
            } else if st == StatusCode::TOO_MANY_REQUESTS
                && body["error"]["code"] == "BUDGET_EXCEEDED"
            {
                exceeded += 1;
            } else {
                anyhow::bail!("unexpected cold-pool response {st}: {body}");
            }
        }
        anyhow::ensure!(
            created == 3 && exceeded == 13,
            "expected strictly 3x201 and 13x429 on 300/936 cap, got created={created} exceeded={exceeded}"
        );

        // Phase 2: Also verify cold-start membership lookup (trusted ingress user on non-default tenant)
        // on a SECOND 100% cold pool -> 0 HTTP 500s / 0 RLS errors!
        let role_clone2 = role_name.clone();
        let cold_pool2 = PgPoolOptions::new()
            .min_connections(0)
            .max_connections(16)
            .after_connect(move |conn, _| {
                let set_role = format!("SET ROLE {role_clone2}");
                Box::pin(async move {
                    conn.execute(set_role.as_str()).await?;
                    let tid = current_request_tenant_id(default_tenant);
                    conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                        .await?;
                    conn.execute("SET mandoforge.platform_admin = 'false'")
                        .await?;
                    Ok(())
                })
            })
            .before_acquire(move |conn, _| {
                Box::pin(async move {
                    let tid = current_request_tenant_id(default_tenant);
                    conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                        .await?;
                    conn.execute("SET mandoforge.platform_admin = 'false'")
                        .await?;
                    Ok(true)
                })
            })
            .connect_lazy(&database_url)?;
        let app2 = build_router(pg_test_state(
            cold_pool2.clone(),
            default_tenant,
            TenantRuntimeMode::TenantRouted,
        ));
        let mut summary_tasks = Vec::new();
        for _ in 0..8usize {
            let app_c = app2.clone();
            let tid_c = tenant_key.clone();
            summary_tasks.push(tokio::spawn(async move {
                send_json_request(
                    &app_c,
                    Method::GET,
                    "/v1/budgets/summary",
                    &[
                        ("x-mdn-agents-tenant-id", tid_c.as_str()),
                        ("authorization", "Bearer trusted-ingress-cold-pool-0123456789"),
                        ("x-mdn-agents-subject", "cold-admin"),
                    ],
                    None,
                )
                .await
            }));
        }
        for t in summary_tasks {
            let (st, _, body) = t.await?;
            anyhow::ensure!(st == StatusCode::OK, "cold-pool membership summary failed: {st} {body}");
            anyhow::ensure!(body["totals"]["reserved_held"]["tokens"] == 300);
            anyhow::ensure!(body["totals"]["reserved_held"]["cost_microusd"] == 936);
        }
        cold_pool2.close().await;

        Ok(())
    }
    .await;

    cold_pool.close().await;
    cleanup_pg_tenant(&admin_pool, non_default_tenant).await?;
    reset_global_budget_state(&admin_pool).await?;
    sqlx::raw_sql(&format!(
        "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {role_name};
         REVOKE USAGE ON SCHEMA public FROM {role_name};
         DROP ROLE IF EXISTS {role_name};"
    ))
    .execute(&admin_pool)
    .await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
async fn memory_budget_ledger_internal_runtime_never_forges_zero_usage_attestation_and_holds_unmeasured_judge()
 {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let judge_calls = Arc::new(AtomicUsize::new(0));
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.eval_judge_config = Some(EvalJudgeConfig {
        endpoint: "https://judge.example.test/judge".to_string(),
        timeout_seconds: 5,
    });
    // Judge returns NO usage telemetry and NO provider_request_id.
    state.eval_judge_client = Arc::new(CountableJudgeClient {
        calls: judge_calls.clone(),
        usage: None,
        provider_request_id: None,
    });
    let app = build_router(state.clone());
    let admin_headers = [
        ("x-mdn-agents-subject", "admin-zero-forge"),
        ("x-mdn-agents-roles", "admin"),
    ];

    // 1. Direct InternalBudgetReservation::settle_succeeded(0, 0, 0, None) MUST fail closed
    //    with 422 UNVERIFIED_ZERO_USAGE_SETTLEMENT (never synthesizing internal-receipt or
    //    attested_zero_usage=true!).
    let mut direct_res = crate::budget_ledger_runtime::InternalBudgetReservation::reserve(
        &state,
        format!("internal-no-forge:{}", Uuid::new_v4()),
        BudgetReservationScope {
            agent_id: Some("agent-no-forge".to_string()),
            session_id: None,
            run_id: None,
        },
        "openai".to_string(),
        "gpt-5".to_string(),
        Some("orchestrator".to_string()),
        None,
        None,
        Some("test.no_forge".to_string()),
        100,
        50,
        300,
    )
    .await
    .expect("reserve internal budget");
    direct_res
        .mark_dispatched(&state)
        .await
        .expect("dispatch internal budget");
    let direct_id = direct_res.reservation_id;
    let err = direct_res
        .settle_succeeded(&state, 0, 0, 0, None)
        .await
        .expect_err("unattested internal 0/0/0 settlement MUST fail closed");
    assert_eq!(err.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(err.code, "UNVERIFIED_ZERO_USAGE_SETTLEMENT");

    let (st, _, summary) = send_json_request(
        &app,
        Method::GET,
        "/v1/budgets/summary?agent_id=agent-no-forge",
        &admin_headers,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{summary}");
    assert_eq!(summary["totals"]["reserved_held"]["tokens"], 150);
    assert_eq!(summary["totals"]["reserved_held"]["cost_microusd"], 300);
    assert_eq!(summary["totals"]["ledger_entry_count"], 0);
    let direct_view = summary["reservations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["reservation_id"] == json!(direct_id))
        .expect("direct reservation remains open");
    assert_eq!(direct_view["status"], "dispatched");
    assert!(direct_view["provider_request_id"].is_null());

    // 2. Unmeasured eval_judge completion MUST transition conservatively to held_unknown
    //    retaining its conservative token hold (zero forged ledger entry!).
    let agent = state
        .create_agent(test_create_agent(
            "Unmeasured Judge Agent",
            "orchestrator",
            "mock",
            "gpt-5",
            "System",
            vec!["file.read"],
        ))
        .await
        .expect("create agent");
    let dataset = state
        .create_eval_dataset(CreateEvalDataset {
            name: "unmeasured-judge-ds".to_string(),
            description: None,
        })
        .await
        .expect("create dataset");
    let _case = state
        .create_eval_case(
            dataset.id,
            CreateEvalCase {
                input: json!({"prompt": "Grade this answer without returning usage telemetry"}),
                expected: Some(json!({"pass": true})),
                grading_policy: json!({"kind": "judge"}),
            },
        )
        .await
        .expect("create eval case");

    let run = state
        .create_eval_run(
            dataset.id,
            CreateEvalRun {
                agent_id: agent.id,
                ..Default::default()
            },
        )
        .await
        .expect("eval run completes");
    assert_eq!(run.status, "completed");
    assert_eq!(judge_calls.load(Ordering::SeqCst), 1);

    let (st, _, judge_ledger) = send_json_request(
        &app,
        Method::GET,
        &format!(
            "/v1/budgets/ledger?provider=eval_judge&agent_id={}",
            agent.id
        ),
        &admin_headers,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{judge_ledger}");
    assert_eq!(
        judge_ledger["entries"].as_array().map(Vec::len),
        Some(0),
        "unmeasured judge must NOT forge a settled 0/0/0 ledger entry"
    );
    let judge_res = judge_ledger["reservations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["context"]["provider"] == "eval_judge")
        .expect("judge reservation recorded");
    assert_eq!(judge_res["status"], "held_unknown");
    assert_eq!(judge_res["settled_outcome"], "outcome_unknown");
    assert_eq!(judge_res["error_code"], "missing_judge_usage");
    assert!(judge_res["provider_request_id"].is_null());
    assert!(
        judge_res["reserved_held"]["tokens"].as_i64().unwrap_or(0) > 0,
        "unmeasured judge must retain non-zero conservative hold: {judge_res}"
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_dispatch_lock_wait_past_expiry_rejects_using_wall_clock()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _svc_tok = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "svc-wall-clock-token-0123456789",
    );

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Wall Clock Dispatch Fence Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 6).await?;
    let app = build_router(pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    ));
    let admin_headers = [
        ("x-mdn-agents-subject", "admin-wall"),
        ("x-mdn-agents-roles", "admin"),
    ];
    let svc_headers = [("authorization", "Bearer svc-wall-clock-token-0123456789")];

    let outcome: Result<()> = async {
        // Configure tight tenant cap = 100 tokens so conservative hold blocks overdraft.
        let (st, _, body) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &admin_headers,
            Some(json!({
                "scope_level": "tenant",
                "max_tokens": 100,
                "max_cost_microusd": 312,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "set policy failed: {st} {body}");

        // Reserve with minimum lease_ttl_seconds = 10.
        let (st, _, reserved) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(json!({
                "idempotency_key": "wall-clock-lock-wait-1",
                "scope": {
                    "agent_id": "agent-wall",
                    "session_id": "session-wall",
                    "run_id": "run-wall"
                },
                "context": {
                    "source_service": "mdn-foundry",
                    "provider": "openai",
                    "model": "gpt-5"
                },
                "estimate": {
                    "input_tokens": 60,
                    "max_output_tokens": 40,
                    "estimated_cost_microusd": 312
                },
                "lease_ttl_seconds": 10
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "reserve failed: {st} {reserved}");
        let reservation_id = Uuid::parse_str(reserved["reservation_id"].as_str().unwrap())?;

        // Hold a FOR UPDATE row lock across the entire 10s lease TTL (11s sleep) on a separate
        // PG connection so /dispatch starts BEFORE expires_at (NOW() < expires_at) but acquires
        // the lock AFTER expires_at (clock_timestamp() > expires_at).
        let locker_pool = admin_pool.clone();
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel::<()>();
        let lock_task = tokio::spawn(async move {
            let mut tx = locker_pool.begin().await?;
            sqlx::query("SELECT id FROM budget_reservations WHERE id = $1 FOR UPDATE")
                .bind(reservation_id)
                .fetch_one(&mut *tx)
                .await?;
            let _ = locked_tx.send(());
            sqlx::query("SELECT pg_sleep(11)").execute(&mut *tx).await?;
            tx.commit().await?;
            Ok::<(), anyhow::Error>(())
        });

        locked_rx.await?;
        // Wait 500ms so /dispatch definitely arrives early while lease still has ~9.5s left.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        let (dispatch_st, _, dispatch_body) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{reservation_id}/dispatch"),
            &svc_headers,
            Some(json!({ "provider_request_id": "late-wall-req" })),
        )
        .await;
        lock_task.await??;

        anyhow::ensure!(
            dispatch_st == StatusCode::CONFLICT,
            "dispatch waking past wall-clock expiry MUST return 409, got {dispatch_st} {dispatch_body}"
        );
        anyhow::ensure!(
            dispatch_body["error"]["code"] == "RESERVATION_EXPIRED",
            "expected RESERVATION_EXPIRED, got {dispatch_body}"
        );

        let row = sqlx::query(
            "SELECT status, dispatched_at, expired_at, expires_at, provider_request_id, provider_request_id_bound
             FROM budget_reservations WHERE id = $1",
        )
        .bind(reservation_id)
        .fetch_one(&admin_pool)
        .await?;
        let status: String = row.get("status");
        let dispatched_at: Option<DateTime<Utc>> = row.get("dispatched_at");
        let expired_at: Option<DateTime<Utc>> = row.get("expired_at");
        let expires_at: DateTime<Utc> = row.get("expires_at");
        let pid: Option<String> = row.get("provider_request_id");
        let pid_bound: bool = row.get("provider_request_id_bound");
        anyhow::ensure!(
            status == "expired_held_unknown",
            "expected expired_held_unknown, got {status}"
        );
        anyhow::ensure!(
            dispatched_at.is_none(),
            "dispatched_at must stay NULL when rejected past wall clock, got {dispatched_at:?}"
        );
        anyhow::ensure!(
            expired_at.is_some_and(|ts| ts >= expires_at),
            "expired_at must be >= expires_at (real wall clock): expired_at={expired_at:?}, expires_at={expires_at}"
        );
        anyhow::ensure!(pid.is_none() && !pid_bound);

        // Conservative hold MUST still prevent a second caller from overdrafting the 100/312 cap!
        let (st2, _, body2) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(json!({
                "idempotency_key": "wall-clock-overdraft-attempt",
                "scope": {
                    "agent_id": "agent-wall",
                    "session_id": "session-wall",
                    "run_id": "run-wall"
                },
                "context": {
                    "source_service": "mdn-foundry",
                    "provider": "openai",
                    "model": "gpt-5"
                },
                "estimate": {
                    "input_tokens": 10,
                    "max_output_tokens": 0,
                    "estimated_cost_microusd": 1
                },
                "lease_ttl_seconds": 30
            })),
        )
        .await;
        anyhow::ensure!(
            st2 == StatusCode::TOO_MANY_REQUESTS && body2["error"]["code"] == "BUDGET_EXCEEDED",
            "expired_held_unknown must retain conservative hold: {st2} {body2}"
        );

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_dispatch_replay_atomic_provider_request_id_and_bound_absent()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _svc_tok = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "svc-pid-3state-token-0123456789",
    );
    let _settle_tok = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SETTLEMENT_TOKEN",
        "settle-pid-3state-token-0123456789",
    );

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Provider Request ID 3-State Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let app = build_router(pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    ));
    let svc_headers = [("authorization", "Bearer svc-pid-3state-token-0123456789")];
    let settle_headers = [("authorization", "Bearer settle-pid-3state-token-0123456789")];

    let outcome: Result<()> = async {
        // Scenario A: first /dispatch without ID -> replay binds "first" -> "next" 409 ->
        // reconcile "third" 409 -> reconcile omitted preserves "first" in both tables.
        let (st, _, r1) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(json!({
                "idempotency_key": "pid-3state-replay-bind",
                "scope": { "agent_id": "agent-pid", "session_id": "sess-pid", "run_id": "run-pid" },
                "context": { "source_service": "mdn-foundry", "provider": "openai", "model": "gpt-5" },
                "estimate": { "input_tokens": 60, "max_output_tokens": 40, "estimated_cost_microusd": 312 },
                "lease_ttl_seconds": 120
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "{st} {r1}");
        let res1 = Uuid::parse_str(r1["reservation_id"].as_str().unwrap())?;

        // First /dispatch omits provider_request_id -> stays unbound (NULL, FALSE).
        let (st, _, d0) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res1}/dispatch"),
            &svc_headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK && d0["replayed"] == false, "{st} {d0}");
        let (pid0, bound0): (Option<String>, bool) = sqlx::query_as(
            "SELECT provider_request_id, provider_request_id_bound FROM budget_reservations WHERE id = $1",
        )
        .bind(res1)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(pid0.is_none() && !bound0, "expected unbound after no-id dispatch");

        // Replay /dispatch with "first" -> MUST atomically bind ("first", TRUE).
        let (st, _, d1) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res1}/dispatch"),
            &svc_headers,
            Some(json!({ "provider_request_id": "first" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK && d1["replayed"] == true, "{st} {d1}");
        let (pid1, bound1): (Option<String>, bool) = sqlx::query_as(
            "SELECT provider_request_id, provider_request_id_bound FROM budget_reservations WHERE id = $1",
        )
        .bind(res1)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            pid1.as_deref() == Some("first") && bound1,
            "dispatch replay must atomically bind first non-null id: pid={pid1:?} bound={bound1}"
        );

        // Replay /dispatch with "next" -> MUST reject with 409 RECONCILE_CONFLICT.
        let (st, _, d2) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res1}/dispatch"),
            &svc_headers,
            Some(json!({ "provider_request_id": "next" })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT && d2["error"]["code"] == "RECONCILE_CONFLICT",
            "expected 409 on mismatched dispatch replay id, got {st} {d2}"
        );

        // Replay /dispatch with same "first" and with omitted ID -> both 200 replayed=true.
        for body in [json!({ "provider_request_id": "first" }), json!({})] {
            let (st, _, dx) = send_json_request(
                &app,
                Method::POST,
                &format!("/v1/budgets/reservations/{res1}/dispatch"),
                &svc_headers,
                Some(body),
            )
            .await;
            anyhow::ensure!(st == StatusCode::OK && dx["replayed"] == true, "{st} {dx}");
        }

        // Reconcile with different "third" -> MUST reject with 409 RECONCILE_CONFLICT.
        let (st, _, rec_bad) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res1}/reconcile"),
            &settle_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 },
                "provider_request_id": "third"
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT && rec_bad["error"]["code"] == "RECONCILE_CONFLICT",
            "expected 409 on reconcile with third after first bound, got {st} {rec_bad}"
        );

        // Reconcile omitting provider_request_id -> settles 200 and preserves "first" in both tables.
        let (st, _, rec_ok) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res1}/reconcile"),
            &settle_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK && rec_ok["replayed"] == false, "{st} {rec_ok}");
        let (res_pid, res_bound, entry_pid): (Option<String>, bool, Option<String>) =
            sqlx::query_as(
                "SELECT r.provider_request_id, r.provider_request_id_bound, e.provider_request_id
                 FROM budget_reservations r
                 JOIN budget_ledger_entries e ON e.id = r.ledger_entry_id
                 WHERE r.id = $1",
            )
            .bind(res1)
            .fetch_one(&admin_pool)
            .await?;
        anyhow::ensure!(res_pid.as_deref() == Some("first") && res_bound);
        anyhow::ensure!(entry_pid.as_deref() == Some("first"));

        // Scenario B: final settlement omitting provider_request_id seals bound-absent
        // (NULL, TRUE), rejecting any later non-null provider_request_id with 409.
        let (st, _, r2) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(json!({
                "idempotency_key": "pid-3state-bound-absent-settled",
                "scope": { "agent_id": "agent-pid", "session_id": "sess-pid", "run_id": "run-pid" },
                "context": { "source_service": "mdn-foundry", "provider": "openai", "model": "gpt-5" },
                "estimate": { "input_tokens": 60, "max_output_tokens": 40, "estimated_cost_microusd": 312 },
                "lease_ttl_seconds": 120
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "{st} {r2}");
        let res2 = Uuid::parse_str(r2["reservation_id"].as_str().unwrap())?;

        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res2}/dispatch"),
            &svc_headers,
            Some(json!({})),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, s2) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res2}/reconcile"),
            &settle_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK && s2["replayed"] == false, "{st} {s2}");
        let (pid2, bound2): (Option<String>, bool) = sqlx::query_as(
            "SELECT provider_request_id, provider_request_id_bound FROM budget_reservations WHERE id = $1",
        )
        .bind(res2)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            pid2.is_none() && bound2,
            "omitted final settlement must seal bound-absent (NULL, TRUE): pid={pid2:?} bound={bound2}"
        );

        // Replay omitting ID -> 200 replayed=true with same ledger_entry_id.
        let (st, _, s2_replay) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res2}/reconcile"),
            &settle_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 }
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::OK
                && s2_replay["replayed"] == true
                && s2_replay["ledger_entry_id"] == s2["ledger_entry_id"],
            "{st} {s2_replay}"
        );

        // Replay supplying a late non-null ID against bound-absent -> MUST reject 409.
        let (st, _, s2_inject) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res2}/reconcile"),
            &settle_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 },
                "provider_request_id": "late-injected-id"
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT && s2_inject["error"]["code"] == "RECONCILE_CONFLICT",
            "expected 409 injecting ID into bound-absent reservation, got {st} {s2_inject}"
        );

        // Scenario C: pre-dispatch unsent release omitting ID also seals bound-absent.
        let (st, _, r3) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(json!({
                "idempotency_key": "pid-3state-bound-absent-unsent",
                "scope": { "agent_id": "agent-pid", "session_id": "sess-pid", "run_id": "run-pid" },
                "context": { "source_service": "mdn-foundry", "provider": "openai", "model": "gpt-5" },
                "estimate": { "input_tokens": 60, "max_output_tokens": 40, "estimated_cost_microusd": 312 },
                "lease_ttl_seconds": 120
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "{st} {r3}");
        let res3 = Uuid::parse_str(r3["reservation_id"].as_str().unwrap())?;
        let (st, _, u3) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res3}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "unsent",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK && u3["replayed"] == false, "{st} {u3}");
        let (st, _, u3_inject) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res3}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "unsent",
                "actual": { "input_tokens": 0, "output_tokens": 0, "actual_cost_microusd": 0 },
                "provider_request_id": "forged-unsent-id"
            })),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CONFLICT && u3_inject["error"]["code"] == "RECONCILE_CONFLICT",
            "expected 409 injecting ID into bound-absent unsent reservation, got {st} {u3_inject}"
        );

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_codex_app_server_runtime_usage_dedup_and_plain_uuid() -> Result<()>
{
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Codex App Server Dedup Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );

    let outcome: Result<()> = async {
        let agent = state
            .create_agent(test_create_agent(
                "Codex App Server Agent",
                "orchestrator",
                "mock",
                "codex-5",
                "App server runtime usage dedup test",
                vec!["agent_cli.exec"],
            ))
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let session = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "Codex App Server session".to_string(),
                message: None,
            })
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;

        let turn = crate::codex_app_server::CodexTurnResponse {
            turn_id: "app-turn-dedup-1".to_string(),
            thread_id: Some("thread-dedup-1".to_string()),
            status: Some("completed".to_string()),
            result: json!({
                "usage": {
                    "input_tokens": 17,
                    "output_tokens": 23,
                    "total_tokens": 40,
                    "cost_microusd": 88
                },
                "final_message": "done"
            }),
        };
        let run_id = Uuid::new_v4();
        for _ in 0..2 {
            crate::execution::record_codex_app_server_runtime_turn_completed(
                &state,
                session.id,
                run_id,
                "thread-dedup-1",
                &turn,
                "completed",
                1,
            )
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        }

        // Verify exactly 1 ledger entry (40 tokens / 88 microusd) in PG.
        let ledger_rows: Vec<(Uuid, i64, i64)> = sqlx::query_as(
            "SELECT id, total_tokens, actual_cost_microusd
             FROM budget_ledger_entries
             WHERE tenant_id = $1 AND provider = 'codex_app_server'",
        )
        .bind(tenant_id)
        .fetch_all(&admin_pool)
        .await?;
        anyhow::ensure!(
            ledger_rows.len() == 1,
            "expected exactly 1 ledger row for repeated app-server turn, got {}",
            ledger_rows.len()
        );
        let (ledger_id, ledger_tokens, ledger_cost) = ledger_rows[0];
        anyhow::ensure!(ledger_tokens == 40 && ledger_cost == 88);

        // Verify exactly 1 runtime.usage event with plain UUID string ledger_entry_id (NOT an array!).
        let usage_events: Vec<Value> = sqlx::query_scalar(
            "SELECT payload
             FROM session_events
             WHERE tenant_id = $1 AND session_id = $2 AND event_type = 'runtime.usage'
             ORDER BY seq ASC",
        )
        .bind(tenant_id)
        .bind(session.id)
        .fetch_all(&admin_pool)
        .await?;
        anyhow::ensure!(
            usage_events.len() == 1,
            "expected exactly 1 deduplicated runtime.usage event, got {}: {usage_events:?}",
            usage_events.len()
        );
        let event_ledger_id = usage_events[0]["ledger_entry_id"].as_str().ok_or_else(|| {
            anyhow::anyhow!(
                "ledger_entry_id MUST be a plain UUID string (not array), got {}",
                usage_events[0]["ledger_entry_id"]
            )
        })?;
        anyhow::ensure!(
            Uuid::parse_str(event_ledger_id)? == ledger_id,
            "event ledger_entry_id {event_ledger_id} must match ledger row {ledger_id}"
        );
        anyhow::ensure!(usage_events[0]["usage"]["total_tokens"] == 40);
        anyhow::ensure!(usage_events[0]["usage"]["cost_microusd"] == 88);

        // Verify bucket + stripe settled totals were incremented only once (40/88).
        let (bucket_tokens, bucket_cost): (i64, i64) = sqlx::query_as(
            "SELECT (b.settled_tokens::numeric + COALESCE((SELECT SUM(s.settled_tokens) FROM budget_bucket_stripes s WHERE s.bucket_key = b.bucket_key), 0))::bigint,
                    (b.settled_cost_microusd::numeric + COALESCE((SELECT SUM(s.settled_cost_microusd) FROM budget_bucket_stripes s WHERE s.bucket_key = b.bucket_key), 0))::bigint
             FROM budget_buckets b
             WHERE b.bucket_key = $1",
        )
        .bind(format!("tenant:{tenant_id}"))
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            bucket_tokens == 40 && bucket_cost == 88,
            "expected 40/88 settled in tenant bucket, got {bucket_tokens}/{bucket_cost}"
        );

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_internal_runtime_zero_usage_never_forged_and_unmeasured_judge_holds()
-> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(
        &admin_pool,
        tenant_id,
        "Internal Zero Usage No Forge Tenant",
    )
    .await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;

    let outcome: Result<()> = async {
        // Part 1: Direct InternalBudgetReservation::settle_succeeded(0, 0, 0, None) fails closed (422).
        let state = pg_test_state(
            pool.clone(),
            tenant_id,
            TenantRuntimeMode::SingleRuntimeTenant,
        );
        let mut direct_res = crate::budget_ledger_runtime::InternalBudgetReservation::reserve(
            &state,
            format!("pg-internal-no-forge:{}", Uuid::new_v4()),
            BudgetReservationScope {
                agent_id: Some("pg-agent-no-forge".to_string()),
                session_id: None,
                run_id: None,
            },
            "openai".to_string(),
            "gpt-5".to_string(),
            Some("orchestrator".to_string()),
            None,
            None,
            Some("pg.test.no_forge".to_string()),
            80,
            20,
            250,
        )
        .await
        .map_err(|e| anyhow::anyhow!(e.message))?;
        direct_res
            .mark_dispatched(&state)
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let direct_id = direct_res.reservation_id;
        let err = direct_res
            .settle_succeeded(&state, 0, 0, 0, None)
            .await
            .expect_err("PG internal 0/0/0 without explicit attestation MUST fail closed");
        anyhow::ensure!(err.status == StatusCode::UNPROCESSABLE_ENTITY);
        anyhow::ensure!(err.code == "UNVERIFIED_ZERO_USAGE_SETTLEMENT");

        let (status, pid, proof): (String, Option<String>, Option<Value>) = sqlx::query_as(
            "SELECT status, provider_request_id, settlement_proof FROM budget_reservations WHERE id = $1",
        )
        .bind(direct_id)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(status == "dispatched" && pid.is_none() && proof.is_none());

        // Part 2: Unmeasured eval judge retains conservative non-zero hold in held_unknown (0 ledger entries).
        let judge_calls = Arc::new(AtomicUsize::new(0));
        let mut unmeasured_state = pg_test_state(
            pool.clone(),
            tenant_id,
            TenantRuntimeMode::SingleRuntimeTenant,
        );
        unmeasured_state.eval_judge_config = Some(EvalJudgeConfig {
            endpoint: "https://judge.example.test/judge".to_string(),
            timeout_seconds: 5,
        });
        unmeasured_state.eval_judge_client = Arc::new(CountableJudgeClient {
            calls: judge_calls.clone(),
            usage: None,
            provider_request_id: None,
        });

        let agent = unmeasured_state
            .create_agent(test_create_agent(
                "PG Judge Agent",
                "orchestrator",
                "mock",
                "gpt-5",
                "System",
                vec!["file.read"],
            ))
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let dataset = unmeasured_state
            .create_eval_dataset(CreateEvalDataset {
                name: "pg-judge-telemetry-ds".to_string(),
                description: None,
            })
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let _case = unmeasured_state
            .create_eval_case(
                dataset.id,
                CreateEvalCase {
                    input: json!({"prompt": "Grade response with/without telemetry"}),
                    expected: Some(json!({"pass": true})),
                    grading_policy: json!({"kind": "judge"}),
                },
            )
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;

        let run1 = unmeasured_state
            .create_eval_run(
                dataset.id,
                CreateEvalRun {
                    agent_id: agent.id,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        anyhow::ensure!(run1.status == "completed");

        let unmeasured_entries: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM budget_ledger_entries WHERE tenant_id = $1 AND provider = 'eval_judge'",
        )
        .bind(tenant_id)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            unmeasured_entries == 0,
            "unmeasured judge must NOT create a forged settled ledger entry"
        );
        let (j_status, j_reserved, j_pid, j_err): (String, i64, Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT status, reserved_tokens, provider_request_id, error_code
                 FROM budget_reservations
                 WHERE tenant_id = $1 AND provider = 'eval_judge'",
            )
            .bind(tenant_id)
            .fetch_one(&admin_pool)
            .await?;
        anyhow::ensure!(j_status == "held_unknown");
        anyhow::ensure!(j_reserved > 0, "unmeasured judge must hold >0 tokens");
        anyhow::ensure!(j_pid.is_none());
        anyhow::ensure!(j_err.as_deref() == Some("missing_judge_usage"));

        // Part 3: Judge returning real telemetry settles cleanly with exact amounts + provider_request_id.
        let mut measured_state = pg_test_state(
            pool.clone(),
            tenant_id,
            TenantRuntimeMode::SingleRuntimeTenant,
        );
        measured_state.eval_judge_config = Some(EvalJudgeConfig {
            endpoint: "https://judge.example.test/judge".to_string(),
            timeout_seconds: 5,
        });
        measured_state.eval_judge_client = Arc::new(CountableJudgeClient {
            calls: judge_calls.clone(),
            usage: Some(json!({
                "input_tokens": 120,
                "output_tokens": 35,
                "actual_cost_microusd": 420
            })),
            provider_request_id: Some("pg-judge-req-1".to_string()),
        });
        let run2 = measured_state
            .create_eval_run(
                dataset.id,
                CreateEvalRun {
                    agent_id: agent.id,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?;
        anyhow::ensure!(run2.status == "completed");

        let (e_in, e_out, e_tot, e_cost, e_pid): (i64, i64, i64, i64, Option<String>) =
            sqlx::query_as(
                "SELECT input_tokens, output_tokens, total_tokens, actual_cost_microusd, provider_request_id
                 FROM budget_ledger_entries
                 WHERE tenant_id = $1 AND provider = 'eval_judge'",
            )
            .bind(tenant_id)
            .fetch_one(&admin_pool)
            .await?;
        anyhow::ensure!(
            e_in == 120 && e_out == 35 && e_tot == 155 && e_cost == 420,
            "unexpected measured judge ledger entry: {e_in}/{e_out}/{e_tot}/{e_cost}"
        );
        anyhow::ensure!(e_pid.as_deref() == Some("pg-judge-req-1"));

        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
async fn memory_budget_ledger_reservation_id_filter_and_offset_pagination() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _svc_tok = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "svc-mem-ledger-page-token-0123456789",
    );

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state);
    let svc_headers = [(
        "authorization",
        "Bearer svc-mem-ledger-page-token-0123456789",
    )];

    let mut reservation_ids = Vec::new();
    let mut ledger_entry_ids = Vec::new();
    for i in 0..5usize {
        let (st, _, res) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_headers,
            Some(json!({
                "idempotency_key": format!("mem-page-{i}"),
                "scope": { "agent_id": "ag-page" },
                "context": { "source_service": "mdn-foundry", "provider": "openai", "model": "gpt-5" },
                "estimate": { "input_tokens": 50, "max_output_tokens": 50, "estimated_cost_microusd": 200 },
                "lease_ttl_seconds": 60
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{res}");
        let res_id = res["reservation_id"].as_str().unwrap().to_string();
        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_id}/dispatch"),
            &svc_headers,
            Some(json!({})),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let (st, _, rec) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_id}/reconcile"),
            &svc_headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 10 + i as i64, "output_tokens": 5, "actual_cost_microusd": 50 + i as i64 },
                "provider_request_id": format!("mem-pid-{i}")
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{rec}");
        reservation_ids.push(res_id);
        ledger_entry_ids.push(rec["ledger_entry_id"].as_str().unwrap().to_string());
    }

    // Exact reservation_id lookup returns strictly 1 matching entry and 1 reservation.
    let target_res = &reservation_ids[0];
    let target_entry = &ledger_entry_ids[0];
    let (st, _, exact) = send_json_request(
        &app,
        Method::GET,
        &format!("/v1/budgets/ledger?reservation_id={target_res}"),
        &svc_headers,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{exact}");
    assert_eq!(exact["entries"].as_array().map(Vec::len), Some(1));
    assert_eq!(exact["reservations"].as_array().map(Vec::len), Some(1));
    assert_eq!(exact["entries"][0]["ledger_entry_id"], json!(target_entry));
    assert_eq!(
        exact["entries"][0]["provider_request_id"],
        json!("mem-pid-0")
    );

    // Offset pagination covers all 5 entries with zero duplicates and handles negative/overflow offsets.
    let mut seen = std::collections::HashSet::new();
    for (offset, expected_len) in [(0, 2), (2, 2), (4, 1), (10, 0)] {
        let (st, _, page) = send_json_request(
            &app,
            Method::GET,
            &format!("/v1/budgets/ledger?limit=2&offset={offset}"),
            &svc_headers,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{page}");
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), expected_len);
        for e in entries {
            seen.insert(e["ledger_entry_id"].as_str().unwrap().to_string());
        }
    }
    assert_eq!(seen.len(), 5);

    let (st, _, neg_page) = send_json_request(
        &app,
        Method::GET,
        "/v1/budgets/ledger?limit=2&offset=-99",
        &svc_headers,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{neg_page}");
    assert_eq!(neg_page["entries"].as_array().map(Vec::len), Some(2));
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_reservation_id_filter_offset_pagination_and_rls() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust_tenant = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID", "1");
    let _svc_tok = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "svc-pg-ledger-page-token-0123456789",
    );

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_a, "Ledger Pagination Tenant A").await?;
    create_pg_tenant(&admin_pool, tenant_b, "Ledger Pagination Tenant B").await?;

    // Run HTTP queries through an unprivileged NOSUPERUSER NOBYPASSRLS role so PG FORCE RLS
    // is empirically enforced on cross-tenant reservation_id lookups.
    let role_name = format!(
        "mdn_ledger_page_{}",
        &Uuid::new_v4().simple().to_string()[..12]
    );
    sqlx::raw_sql(&format!(
        "DO $$
         BEGIN
             IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role_name}') THEN
                 CREATE ROLE {role_name} NOLOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
             END IF;
         END $$;
         GRANT USAGE ON SCHEMA public TO {role_name};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role_name};"
    ))
    .execute(&admin_pool)
    .await?;

    let default_tenant = Uuid::nil();
    let role_clone = role_name.clone();
    let rls_pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let set_role = format!("SET ROLE {role_clone}");
            Box::pin(async move {
                conn.execute(set_role.as_str()).await?;
                let tid = current_request_tenant_id(default_tenant);
                conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                    .await?;
                conn.execute("SET mandoforge.platform_admin = 'false'")
                    .await?;
                Ok(())
            })
        })
        .before_acquire(move |conn, _| {
            Box::pin(async move {
                let tid = current_request_tenant_id(default_tenant);
                conn.execute(format!("SET mandoforge.tenant_id = '{tid}'").as_str())
                    .await?;
                conn.execute("SET mandoforge.platform_admin = 'false'")
                    .await?;
                Ok(true)
            })
        })
        .connect(&database_url)
        .await?;

    let app = build_router(pg_test_state(
        rls_pool.clone(),
        default_tenant,
        TenantRuntimeMode::TenantRouted,
    ));
    let tenant_a_str = tenant_a.to_string();
    let tenant_b_str = tenant_b.to_string();
    let svc_a = [
        ("x-mdn-agents-tenant-id", tenant_a_str.as_str()),
        (
            "authorization",
            "Bearer svc-pg-ledger-page-token-0123456789",
        ),
    ];
    let svc_b = [
        ("x-mdn-agents-tenant-id", tenant_b_str.as_str()),
        (
            "authorization",
            "Bearer svc-pg-ledger-page-token-0123456789",
        ),
    ];

    let outcome: Result<()> = async {
        // 1. Create the oldest reservation & settled ledger entry for Tenant A via real HTTP.
        let (st, _, oldest_res) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &svc_a,
            Some(json!({
                "idempotency_key": "oldest-buried-reservation",
                "scope": { "agent_id": "ag-page", "session_id": "sess-page", "run_id": "run-page" },
                "context": { "source_service": "mdn-foundry", "provider": "openai", "model": "gpt-5" },
                "estimate": { "input_tokens": 60, "max_output_tokens": 40, "estimated_cost_microusd": 312 },
                "lease_ttl_seconds": 120
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "{st} {oldest_res}");
        let oldest_res_id = Uuid::parse_str(oldest_res["reservation_id"].as_str().unwrap())?;

        let (st, _, _) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{oldest_res_id}/dispatch"),
            &svc_a,
            Some(json!({ "provider_request_id": "oldest-buried-req-1" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, oldest_settled) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{oldest_res_id}/reconcile"),
            &svc_a,
            Some(json!({
                "outcome": "succeeded",
                "actual": { "input_tokens": 17, "output_tokens": 23, "actual_cost_microusd": 88 }
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{st} {oldest_settled}");
        let oldest_entry_id = Uuid::parse_str(oldest_settled["ledger_entry_id"].as_str().unwrap())?;

        let oldest_created_at: DateTime<Utc> = sqlx::query_scalar(
            "SELECT created_at FROM budget_ledger_entries WHERE id = $1",
        )
        .bind(oldest_entry_id)
        .fetch_one(&admin_pool)
        .await?;

        // 2. Insert 260 newer reservations + settled ledger entries for Tenant A so the oldest
        //    entry is buried behind 260 newer rows (261 total entries > default 100 and > 200).
        let synthetic_fp = "a".repeat(64);
        sqlx::query(
            "WITH seq AS (
                 SELECT
                     g,
                     gen_random_uuid() AS res_id,
                     gen_random_uuid() AS entry_id,
                     $2 + make_interval(secs => g) AS ts
                 FROM generate_series(1, 260) AS g
             ),
             ins_res AS (
                 INSERT INTO budget_reservations (
                     id, tenant_id, idempotency_key, request_fingerprint,
                     created_by_subject, created_by_principal_kind,
                     agent_id, session_id, run_id,
                     source_service, provider, model,
                     estimate_input_tokens, estimate_max_output_tokens,
                     reserved_tokens, reserved_cost_microusd, lease_ttl_seconds,
                     status, retryable, expires_at, dispatched_at, settled_at,
                     settled_outcome, actual_input_tokens, actual_output_tokens,
                     actual_total_tokens, actual_cost_microusd,
                     released_tokens, released_cost_microusd,
                     provider_request_id, provider_request_id_bound,
                     ledger_entry_id, created_at, updated_at
                 )
                 SELECT
                     res_id, $1, 'newer-buried-' || g, $3,
                     'mdn-budget-service', 'service',
                     'ag-page', 'sess-page', 'run-page',
                     'mdn-foundry', 'openai', 'gpt-5',
                     20, 10,
                     30, 100, 120,
                     'settled', FALSE, ts + interval '120 seconds', ts, ts,
                     'succeeded', 10, 5,
                     15, 50,
                     15, 50,
                     'newer-pid-' || g, TRUE,
                     entry_id, ts, ts
                 FROM seq
                 RETURNING id
             )
             INSERT INTO budget_ledger_entries (
                 id, tenant_id, reservation_id, idempotency_key,
                 agent_id, session_id, run_id,
                 source_service, provider, model, outcome,
                 reserved_tokens, reserved_cost_microusd,
                 input_tokens, output_tokens, total_tokens, actual_cost_microusd,
                 released_tokens, released_cost_microusd,
                 provider_request_id, created_at
             )
             SELECT
                 entry_id, $1, res_id, 'newer-buried-' || g,
                 'ag-page', 'sess-page', 'run-page',
                 'mdn-foundry', 'openai', 'gpt-5', 'succeeded',
                 30, 100,
                 10, 5, 15, 50,
                 15, 50,
                 'newer-pid-' || g, ts
             FROM seq",
        )
        .bind(tenant_a)
        .bind(oldest_created_at)
        .bind(&synthetic_fp)
        .execute(&admin_pool)
        .await?;

        // 3. Default GET /v1/budgets/ledger (limit=100, offset=0) returns 100 newest rows and
        //    does NOT contain the buried oldest entry.
        let (st, _, default_page) =
            send_json_request(&app, Method::GET, "/v1/budgets/ledger", &svc_a, None).await;
        anyhow::ensure!(st == StatusCode::OK, "{st} {default_page}");
        let default_entries = default_page["entries"].as_array().unwrap();
        anyhow::ensure!(default_entries.len() == 100);
        anyhow::ensure!(
            !default_entries
                .iter()
                .any(|e| e["ledger_entry_id"] == json!(oldest_entry_id)),
            "oldest entry should be buried past default limit=100"
        );

        // 4. Exact filter GET /v1/budgets/ledger?reservation_id=<oldest> deterministically
        //    locates the buried oldest entry (len == 1) and exact reservation!
        let (st, _, exact_resp) = send_json_request(
            &app,
            Method::GET,
            &format!("/v1/budgets/ledger?reservation_id={oldest_res_id}"),
            &svc_a,
            None,
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{st} {exact_resp}");
        let exact_entries = exact_resp["entries"].as_array().unwrap();
        let exact_reservations = exact_resp["reservations"].as_array().unwrap();
        anyhow::ensure!(
            exact_entries.len() == 1 && exact_reservations.len() == 1,
            "expected exactly 1 entry & 1 reservation, got entries={} reservations={}",
            exact_entries.len(),
            exact_reservations.len()
        );
        anyhow::ensure!(exact_entries[0]["ledger_entry_id"] == json!(oldest_entry_id));
        anyhow::ensure!(exact_entries[0]["reservation_id"] == json!(oldest_res_id));
        anyhow::ensure!(exact_entries[0]["provider_request_id"] == json!("oldest-buried-req-1"));
        anyhow::ensure!(exact_entries[0]["settled"]["input_tokens"] == 17);
        anyhow::ensure!(exact_entries[0]["settled"]["output_tokens"] == 23);
        anyhow::ensure!(exact_entries[0]["settled"]["total_tokens"] == 40);
        anyhow::ensure!(exact_entries[0]["settled"]["actual_cost_microusd"] == 88);
        anyhow::ensure!(exact_reservations[0]["reservation_id"] == json!(oldest_res_id));
        anyhow::ensure!(exact_reservations[0]["ledger_entry_id"] == json!(oldest_entry_id));

        // 5. Offset pagination GET /v1/budgets/ledger?limit=100&offset=200 paginates past entry
        //    #200 and locates the oldest entry cleanly; 3 pages cover all 261 entries with 0 gaps.
        let mut all_ids = std::collections::HashSet::new();
        for (offset, expected_count) in [(0, 100usize), (100, 100usize), (200, 61usize)] {
            let (st, _, page) = send_json_request(
                &app,
                Method::GET,
                &format!("/v1/budgets/ledger?limit=100&offset={offset}"),
                &svc_a,
                None,
            )
            .await;
            anyhow::ensure!(st == StatusCode::OK, "offset={offset} failed: {st} {page}");
            let entries = page["entries"].as_array().unwrap();
            let reservations = page["reservations"].as_array().unwrap();
            anyhow::ensure!(
                entries.len() == expected_count && reservations.len() == expected_count,
                "offset={offset}: expected {expected_count}, got entries={} reservations={}",
                entries.len(),
                reservations.len()
            );
            if offset == 200 {
                let oldest = entries.last().unwrap();
                anyhow::ensure!(oldest["ledger_entry_id"] == json!(oldest_entry_id));
                anyhow::ensure!(oldest["reservation_id"] == json!(oldest_res_id));
                anyhow::ensure!(oldest["provider_request_id"] == json!("oldest-buried-req-1"));
                anyhow::ensure!(oldest["settled"]["total_tokens"] == 40);
                anyhow::ensure!(oldest["settled"]["actual_cost_microusd"] == 88);
            }
            for e in entries {
                all_ids.insert(e["ledger_entry_id"].as_str().unwrap().to_string());
            }
        }
        anyhow::ensure!(
            all_ids.len() == 261,
            "expected 261 unique ledger entries across 3 pages, got {}",
            all_ids.len()
        );

        // Negative offset clamps safely to 0.
        let (st, _, neg_resp) = send_json_request(
            &app,
            Method::GET,
            "/v1/budgets/ledger?limit=10&offset=-42",
            &svc_a,
            None,
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::OK && neg_resp["entries"].as_array().map(Vec::len) == Some(10),
            "{st} {neg_resp}"
        );

        // 6. Cross-tenant GET /v1/budgets/ledger?reservation_id=<tenant_a_res_id> as Tenant B
        //    MUST return 0 entries and 0 reservations under PG FORCE RLS.
        let (st, _, cross_resp) = send_json_request(
            &app,
            Method::GET,
            &format!("/v1/budgets/ledger?reservation_id={oldest_res_id}"),
            &svc_b,
            None,
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{st} {cross_resp}");
        anyhow::ensure!(
            cross_resp["entries"].as_array().map(Vec::len) == Some(0)
                && cross_resp["reservations"].as_array().map(Vec::len) == Some(0),
            "cross-tenant reservation_id lookup MUST return 0 rows under FORCE RLS: {cross_resp}"
        );

        Ok(())
    }
    .await;

    rls_pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_a).await?;
    cleanup_pg_tenant(&admin_pool, tenant_b).await?;
    reset_global_budget_state(&admin_pool).await?;
    sqlx::raw_sql(&format!(
        "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {role_name};
         REVOKE USAGE ON SCHEMA public FROM {role_name};
         DROP ROLE IF EXISTS {role_name};"
    ))
    .execute(&admin_pool)
    .await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
async fn memory_budget_reservation_snapshot() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let tenant_id = state.tenant_id;
    let app = build_router(state);
    check_reservation_snapshots(&app, &app, tenant_id, Uuid::new_v4()).await
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_reservation_snapshot_under_force_rls() -> Result<()> {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin = PgPoolOptions::new().connect(&database_url).await?;
    run_migrations(&admin).await?;
    reset_global_budget_state(&admin).await?;
    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    create_pg_tenant(&admin, tenant_a, "Snapshot A").await?;
    create_pg_tenant(&admin, tenant_b, "Snapshot B").await?;

    // Give the reader no write privileges and a different session tenant. The GET must
    // bind the authenticated tenant inside its transaction, even on a reused connection.
    let role = format!("snapshot_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(&format!(
        "CREATE ROLE {role} NOLOGIN NOSUPERUSER NOBYPASSRLS;
         GRANT USAGE ON SCHEMA public TO {role};
         GRANT SELECT ON budget_reservations TO {role};"
    ))
    .execute(&admin)
    .await?;
    let setup = format!("SET ROLE {role}; SET mandoforge.tenant_id = '{tenant_b}'");
    let reader = PgPoolOptions::new()
        .max_connections(1)
        .after_connect(move |conn, _| {
            let setup = setup.clone();
            Box::pin(async move {
                conn.execute(setup.as_str()).await?;
                Ok(())
            })
        })
        .connect(&database_url)
        .await?;
    let outcome: Result<()> = async {
        let forced: bool = sqlx::query_scalar(
            "SELECT relforcerowsecurity AND row_security_active(oid)
             FROM pg_class WHERE oid = 'budget_reservations'::regclass",
        )
        .fetch_one(&reader)
        .await?;
        anyhow::ensure!(forced);
        let mode = TenantRuntimeMode::TenantRouted;
        let writer_app = build_router(pg_test_state(admin.clone(), tenant_a, mode));
        let reader_app = build_router(pg_test_state(reader.clone(), tenant_b, mode));
        check_reservation_snapshots(&writer_app, &reader_app, tenant_a, tenant_b).await?;
        let visible: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM budget_reservations")
            .fetch_one(&reader)
            .await?;
        anyhow::ensure!(visible == 0, "tenant A leaked into the pooled session");
        Ok(())
    }
    .await;

    reader.close().await;
    sqlx::raw_sql(&format!("DROP OWNED BY {role}; DROP ROLE {role};"))
        .execute(&admin)
        .await?;
    cleanup_pg_tenant(&admin, tenant_a).await?;
    cleanup_pg_tenant(&admin, tenant_b).await?;
    reset_global_budget_state(&admin).await?;
    admin.close().await;
    outcome
}

async fn check_reservation_snapshots(
    writer: &Router,
    reader: &Router,
    tenant_a: Uuid,
    tenant_b: Uuid,
) -> Result<()> {
    let _dev = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID", "1");
    let _token = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN",
        "snapshot-service-token-0123456789",
    );
    let auth = ("authorization", "Bearer snapshot-service-token-0123456789");
    let a = tenant_a.to_string();
    let b = tenant_b.to_string();
    let headers = [("x-mdn-agents-tenant-id", a.as_str()), auth];
    let other = [("x-mdn-agents-tenant-id", b.as_str()), auth];

    for (outcome, pid, error, input, output, cost) in [
        ("succeeded", Some("X"), None, 11, 19, 77),
        ("failed", Some("Y"), Some("provider_failure"), 17, 23, 88),
        (
            "failed_unbilled",
            Some("Z"),
            Some("invalid_request_error"),
            0,
            0,
            0,
        ),
        ("unsent", None, None, 0, 0, 0),
    ] {
        let key = format!("snapshot-{outcome}");
        let payload = sample_reserve_payload(
            &key,
            Some(tenant_a),
            "mdn-foundry",
            None,
            None,
            None,
            "openai",
            "gpt-5",
            60,
            40,
            312,
            None,
        );
        let (status, _, res) = send_json_request(
            writer,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(payload),
        )
        .await;
        anyhow::ensure!(status == StatusCode::CREATED, "{status} {res}");
        let id = Uuid::parse_str(res["reservation_id"].as_str().unwrap())?;
        let uri = format!("/v1/budgets/reservations/{id}");
        let (status, _, reserved) =
            send_json_request(reader, Method::GET, &uri, &headers, None).await;
        anyhow::ensure!(status == StatusCode::OK, "{status} {reserved}");
        anyhow::ensure!(reserved["created_at"].is_string() && reserved["updated_at"].is_string());
        anyhow::ensure!(
            reserved
                == json!({
                    "reservation_id": id, "tenant_id": tenant_a, "idempotency_key": key,
                    "status": "reserved", "retryable": false, "reserved": {"tokens": 100, "cost_microusd": 312},
                    "settled_outcome": null, "actual_input_tokens": null, "actual_output_tokens": null,
                    "actual_total_tokens": null, "actual_cost_microusd": null, "released": null,
                    "provider_request_id": null, "provider_request_id_bound": false,
                    "error_code": null, "ledger_entry_id": null, "expires_at": res["expires_at"],
                    "dispatched_at": null, "expired_at": null, "settled_at": null,
                    "created_at": reserved["created_at"], "updated_at": reserved["updated_at"]
                }),
            "{reserved}"
        );

        if outcome == "succeeded" {
            let invalid = [headers[0], ("authorization", "Bearer invalid")];
            for unauth in [&headers[..1], &invalid[..]] {
                let (status, _, body) =
                    send_json_request(reader, Method::GET, &uri, unauth, None).await;
                anyhow::ensure!(status == StatusCode::UNAUTHORIZED, "{status} {body}");
            }
            let (status, _, body) = send_json_request(
                reader,
                Method::GET,
                &format!("{uri}?tenant_id={tenant_b}"),
                &headers,
                None,
            )
            .await;
            anyhow::ensure!(
                status == StatusCode::FORBIDDEN && body["error"]["code"] == "TENANT_MISMATCH",
                "{status} {body}"
            );
            let (status, _, cross) =
                send_json_request(reader, Method::GET, &uri, &other, None).await;
            anyhow::ensure!(
                status == StatusCode::NOT_FOUND
                    && cross["error"]["code"] == "RESERVATION_NOT_FOUND",
                "{status} {cross}"
            );
            let missing = format!("/v1/budgets/reservations/{}", Uuid::new_v4());
            let (status, _, body) =
                send_json_request(reader, Method::GET, &missing, &headers, None).await;
            anyhow::ensure!(
                status == StatusCode::NOT_FOUND && body == cross,
                "{status} {body}"
            );
        }

        if outcome != "unsent" {
            let (status, _, body) = send_json_request(
                writer,
                Method::POST,
                &format!("{uri}/dispatch"),
                &headers,
                Some(json!({"provider_request_id": pid})),
            )
            .await;
            anyhow::ensure!(status == StatusCode::OK, "{status} {body}");
            let (status, _, dispatched) =
                send_json_request(reader, Method::GET, &uri, &headers, None).await;
            anyhow::ensure!(
                status == StatusCode::OK
                    && dispatched["status"] == "dispatched"
                    && dispatched["dispatched_at"].is_string()
                    && dispatched["provider_request_id"] == json!(pid)
                    && dispatched["provider_request_id_bound"] == true,
                "{dispatched}"
            );
        }
        if outcome == "succeeded" {
            let (status, _, body) = send_json_request(
                writer,
                Method::POST,
                &format!("{uri}/reconcile"),
                &headers,
                Some(json!({"outcome": "outcome_unknown"})),
            )
            .await;
            anyhow::ensure!(status == StatusCode::OK, "{status} {body}");
            let (status, _, ledger) =
                send_json_request(writer, Method::GET, "/v1/budgets/ledger", &headers, None).await;
            anyhow::ensure!(
                status == StatusCode::OK && ledger["entries"] == json!([]),
                "{ledger}"
            );
            let (status, _, held) =
                send_json_request(reader, Method::GET, &uri, &headers, None).await;
            anyhow::ensure!(
                status == StatusCode::OK
                    && held["status"] == "held_unknown"
                    && held["settled_outcome"] == "outcome_unknown"
                    && held["provider_request_id"] == "X"
                    && held["provider_request_id_bound"] == true
                    && held["ledger_entry_id"].is_null()
                    && held["actual_total_tokens"].is_null()
                    && held["released"].is_null(),
                "{held}"
            );
        }

        let payload = json!({
            "outcome": outcome, "error_code": error,
            "actual": {"input_tokens": input, "output_tokens": output, "actual_cost_microusd": cost}
        });
        let (status, _, receipt) = send_json_request(
            writer,
            Method::POST,
            &format!("{uri}/reconcile"),
            &headers,
            Some(payload),
        )
        .await;
        anyhow::ensure!(
            status == StatusCode::OK && receipt["ledger_entry_id"].is_string(),
            "{status} {receipt}"
        );
        let (status, _, settled) =
            send_json_request(reader, Method::GET, &uri, &headers, None).await;
        anyhow::ensure!(
            status == StatusCode::OK
                && settled["status"] == "settled"
                && settled["settled_outcome"] == outcome
                && settled["settled_at"].is_string()
                && settled["actual_input_tokens"] == input
                && settled["actual_output_tokens"] == output
                && settled["actual_total_tokens"] == input + output
                && settled["actual_cost_microusd"] == cost
                && settled["released"]
                    == json!({"tokens": 100 - input - output, "cost_microusd": 312 - cost})
                && settled["reserved"] == reserved["reserved"]
                && settled["ledger_entry_id"] == receipt["ledger_entry_id"]
                && settled["provider_request_id"] == json!(pid)
                && settled["provider_request_id_bound"] == true
                && settled["error_code"] == json!(error),
            "{status} {settled}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn budget_ledger_p0_p1_security_overflow_redaction_and_case_switch_regressions() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _svc_tok = EnvVarGuard::set("MDN_AGENTS_BUDGET_SERVICE_TOKEN", "svc-sec-test-token-123");
    let _settle_tok = EnvVarGuard::set(
        "MDN_AGENTS_BUDGET_SETTLEMENT_TOKEN",
        "settle-sec-test-token-456",
    );
    let _plat_tok = EnvVarGuard::set("MDN_AGENTS_PLATFORM_ADMIN_TOKEN", "plat-sec-test-token-789");

    // P0-2: Forbidden platform secret env keys include all budget/platform tokens.
    assert!(crate::execution::is_forbidden_platform_secret_env_key(
        "MDN_AGENTS_BUDGET_SERVICE_TOKEN"
    ));
    assert!(crate::execution::is_forbidden_platform_secret_env_key(
        "MDN_AGENTS_BUDGET_SETTLEMENT_TOKEN"
    ));
    assert!(crate::execution::is_forbidden_platform_secret_env_key(
        "MDN_AGENTS_PLATFORM_ADMIN_TOKEN"
    ));
    assert!(crate::execution::is_forbidden_platform_secret_env_key(
        "MDN_AGENTS_PLATFORM_ADMIN_SUBJECTS"
    ));

    // P2-14: Structured upstream status matching (no body substring spoofing).
    assert!(
        crate::budget_ledger_runtime::provider_error_is_confirmed_unbilled(&AppError::bad_request(
            "provider request failed with status 401 Unauthorized: invalid key"
        ))
    );
    assert!(
        crate::budget_ledger_runtime::provider_error_is_confirmed_unbilled(&AppError::bad_request(
            "eval judge failed with status 422 Unprocessable Entity"
        ))
    );
    assert!(
        !crate::budget_ledger_runtime::provider_error_is_confirmed_unbilled(
            &AppError::bad_request(
                "provider request failed with status 500 Internal Server Error: provider returned 400"
            )
        )
    );

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let tenant_id = state.configured_tenant_id().to_string();
    let app = build_router(state.clone());
    let op_headers = [
        ("x-mdn-agents-tenant-id", tenant_id.as_str()),
        ("x-mdn-agents-subject", "op-alice"),
        ("x-mdn-agents-roles", "operator"),
    ];
    let other_op_headers = [
        ("x-mdn-agents-tenant-id", tenant_id.as_str()),
        ("x-mdn-agents-subject", "op-bob"),
        ("x-mdn-agents-roles", "operator"),
    ];
    let viewer_headers = [
        ("x-mdn-agents-tenant-id", tenant_id.as_str()),
        ("x-mdn-agents-subject", "viewer-carol"),
        ("x-mdn-agents-roles", "viewer"),
    ];
    let settle_headers = [
        ("x-mdn-agents-tenant-id", tenant_id.as_str()),
        ("authorization", "Bearer settle-sec-test-token-456"),
    ];
    let svc_headers = [
        ("x-mdn-agents-tenant-id", tenant_id.as_str()),
        ("authorization", "Bearer svc-sec-test-token-123"),
    ];
    let plat_headers = [
        ("x-mdn-agents-tenant-id", tenant_id.as_str()),
        ("authorization", "Bearer plat-sec-test-token-789"),
    ];

    // P0-3: Budget bearer tokens must NEVER authenticate on non-budget API routes.
    let (st, _, _) = send_json_request(&app, Method::GET, "/api/agents", &svc_headers, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _, _) =
        send_json_request(&app, Method::GET, "/api/agents", &settle_headers, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _, _) = send_json_request(&app, Method::GET, "/api/agents", &plat_headers, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // P0-1: Non-admin user reserves 1 token without dispatching, then tries to forge succeeded i64::MAX -> 403!
    let (st, _, res1) = send_json_request(
        &app,
        Method::POST,
        "/v1/budgets/reservations",
        &op_headers,
        Some(json!({
            "idempotency_key": "p0-forged-settle-1",
            "tenant_id": tenant_id,
            "scope": {},
            "context": { "source_service": "mdn-agents", "provider": "openai", "model": "gpt-4o" },
            "estimate": { "input_tokens": 1, "max_output_tokens": 0, "estimated_cost_microusd": 0 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{res1}");
    let res1_id = res1["reservation_id"].as_str().unwrap().to_string();

    let (st, _, forge_err) = send_json_request(
        &app,
        Method::POST,
        &format!("/v1/budgets/reservations/{res1_id}/reconcile"),
        &op_headers,
        Some(json!({
            "outcome": "succeeded",
            "actual": { "input_tokens": i64::MAX, "output_tokens": 0, "actual_cost_microusd": i64::MAX }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{forge_err}");
    assert_eq!(forge_err["error"]["code"], "SETTLEMENT_FORBIDDEN");

    // P1-9: Settlement token and Viewer can both read GET /v1/budgets/reservations/{id}.
    let (st, _, snap_settle) = send_json_request(
        &app,
        Method::GET,
        &format!("/v1/budgets/reservations/{res1_id}"),
        &settle_headers,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{snap_settle}");
    let (st, _, snap_viewer) = send_json_request(
        &app,
        Method::GET,
        &format!("/v1/budgets/reservations/{res1_id}"),
        &viewer_headers,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{snap_viewer}");

    // Owner user CAN release their own undispatched reservation as `unsent`.
    let (st, _, unsent_ok) = send_json_request(
        &app,
        Method::POST,
        &format!("/v1/budgets/reservations/{res1_id}/reconcile"),
        &op_headers,
        Some(json!({ "outcome": "unsent" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{unsent_ok}");

    // P1-8: Another unauthorized user calling reconcile on the already-settled reservation gets 403 (no oracle/receipt leak!).
    let (st, _, oracle_err) = send_json_request(
        &app,
        Method::POST,
        &format!("/v1/budgets/reservations/{res1_id}/reconcile"),
        &other_op_headers,
        Some(json!({ "outcome": "unsent" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{oracle_err}");
    assert_eq!(oracle_err["error"]["code"], "SETTLEMENT_FORBIDDEN");

    // P0-1b: Arithmetic overflow on unpolicied bucket returns clean 400 (never panics/wraps).
    let (st, _, res2) = send_json_request(
        &app,
        Method::POST,
        "/v1/budgets/reservations",
        &svc_headers,
        Some(json!({
            "idempotency_key": "p0-overflow-seed",
            "tenant_id": tenant_id,
            "scope": {},
            "context": { "source_service": "mdn-agents", "provider": "openai", "model": "gpt-4o" },
            "estimate": { "input_tokens": 100, "max_output_tokens": 0, "estimated_cost_microusd": 100 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{res2}");
    let res2_id = res2["reservation_id"].as_str().unwrap().to_string();

    let (st, _, ovf_reserve) = send_json_request(
        &app,
        Method::POST,
        "/v1/budgets/reservations",
        &svc_headers,
        Some(json!({
            "idempotency_key": "p0-overflow-reserve",
            "tenant_id": tenant_id,
            "scope": {},
            "context": { "source_service": "mdn-agents", "provider": "openai", "model": "gpt-4o" },
            "estimate": { "input_tokens": i64::MAX, "max_output_tokens": 0, "estimated_cost_microusd": 0 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{ovf_reserve}");
    assert_eq!(ovf_reserve["error"]["reason"], "bucket_counter_overflow");

    // P2-16: outcome_unknown rejects non-zero actual values.
    let (st, _, unk_err) = send_json_request(
        &app,
        Method::POST,
        &format!("/v1/budgets/reservations/{res2_id}/reconcile"),
        &settle_headers,
        Some(json!({
            "outcome": "outcome_unknown",
            "actual": { "input_tokens": 10, "output_tokens": 0, "actual_cost_microusd": 0 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{unk_err}");
    assert_eq!(
        unk_err["error"]["reason"],
        "outcome_unknown_requires_zero_actuals"
    );

    // P1-7: Non-platform-admin summary omits `global` bucket; platform admin sees it.
    let (st, _, op_sum) =
        send_json_request(&app, Method::GET, "/v1/budgets/summary", &op_headers, None).await;
    assert_eq!(st, StatusCode::OK, "{op_sum}");
    assert!(
        op_sum["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .all(|b| b["scope_level"] != "global"),
        "non-platform-admin must not see global bucket counters: {op_sum}"
    );
    let (st, _, plat_sum) = send_json_request(
        &app,
        Method::GET,
        "/v1/budgets/summary",
        &plat_headers,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{plat_sum}");
    assert!(
        plat_sum["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b["scope_level"] == "global"),
        "platform admin should see global bucket: {plat_sum}"
    );

    // P1-11: Enabling provider kill switch "OpenAI" and disabling "openai" updates the same canonical row.
    let (st, _, sw_on) = send_json_request(
        &app,
        Method::PUT,
        "/v1/budgets/kill-switches",
        &plat_headers,
        Some(json!({
            "scope_level": "provider",
            "provider": "OpenAI",
            "enabled": true,
            "reason": "mixed-case-on"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{sw_on}");
    let (st, _, sw_off) = send_json_request(
        &app,
        Method::PUT,
        "/v1/budgets/kill-switches",
        &plat_headers,
        Some(json!({
            "scope_level": "provider",
            "provider": "openai",
            "enabled": false,
            "reason": "lowercase-off"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{sw_off}");
    assert_eq!(sw_on["switch_key"], sw_off["switch_key"]);
    let (st, _, res_after_off) = send_json_request(
        &app,
        Method::POST,
        "/v1/budgets/reservations",
        &svc_headers,
        Some(json!({
            "idempotency_key": "p1-11-after-case-toggle",
            "tenant_id": tenant_id,
            "scope": {},
            "context": { "source_service": "mdn-agents", "provider": "OpenAI", "model": "gpt-4o" },
            "estimate": { "input_tokens": 10, "max_output_tokens": 10, "estimated_cost_microusd": 10 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{res_after_off}");
}

#[test]
fn striped_budget_ledger_stripe_index_determinism_and_uniform_bounds() {
    use crate::store_budget_ledger::{
        BUDGET_STRIPE_COUNT, deterministic_stripe_index, reservation_stripe_index,
    };

    assert_eq!(BUDGET_STRIPE_COUNT, 16);
    let mut seen = [0usize; 16];
    let tenant_id = Uuid::new_v4();
    for i in 0..512 {
        let key = format!("agent-turn-idemp-{i}");
        let idx_a = deterministic_stripe_index(&key);
        let idx_b = deterministic_stripe_index(&key);
        assert_eq!(idx_a, idx_b, "stripe index must be deterministic");
        assert!(
            (0..BUDGET_STRIPE_COUNT).contains(&idx_a),
            "stripe index {idx_a} out of 0..16 bounds"
        );
        seen[idx_a as usize] += 1;

        let res_id = deterministic_record_id(tenant_id, "res", &[&key]);
        assert_eq!(
            reservation_stripe_index(tenant_id, res_id),
            reservation_stripe_index(tenant_id, res_id),
            "reserve and reconcile must deterministically target the same stripe_idx"
        );
    }
    for (stripe, hits) in seen.iter().enumerate() {
        assert!(
            *hits >= 10,
            "expected all 16 stripes to receive uniform traffic across 512 keys, stripe {stripe} got {hits}"
        );
    }
}

#[test]
fn striped_budget_ledger_policy_off_reserve_policy_on_fold_settle_conservation() {
    use crate::store_budget_ledger::{
        BucketCounterDelta, fold_stripes_into_bucket_counters, reservation_stripe_index,
    };

    let tenant_id = Uuid::new_v4();
    let res1 = Uuid::new_v4();
    let res2 = Uuid::new_v4();
    let anchor = DateTime::parse_from_rfc3339("2026-06-01T12:00:59Z")
        .unwrap()
        .with_timezone(&Utc);

    // 1. Policy OFF: parent `budget_buckets.rate_window_started_at` rotated once to `anchor` (`12:00:59Z`);
    //    two reservations write to stripes (`+120/+600` and `+80/+400`) under that shared `anchor`.
    let mut base = BucketCounterDelta {
        window_started_at: anchor,
        ..BucketCounterDelta::default()
    };
    let mut stripes = [BucketCounterDelta::default(); 16];
    let s1 = reservation_stripe_index(tenant_id, res1) as usize;
    let s2 = reservation_stripe_index(tenant_id, res2) as usize;
    stripes[s1].reserved_tokens += 120;
    stripes[s1].reserved_cost_microusd += 600;
    stripes[s1].window_started_at = anchor;
    stripes[s1].window_requests += 1;
    stripes[s1].window_tokens += 120;

    stripes[s2].reserved_tokens += 80;
    stripes[s2].reserved_cost_microusd += 400;
    stripes[s2].window_started_at = anchor;
    stripes[s2].window_requests += 1;
    stripes[s2].window_tokens += 80;

    // 2. Policy ON (`upsert_policy`): atomically folds all 16 stripes into `budget_buckets` and drains stripes.
    base = fold_stripes_into_bucket_counters(base, &stripes).expect("fold succeeds");
    stripes = [BucketCounterDelta::default(); 16];
    assert_eq!(
        base,
        BucketCounterDelta {
            reserved_tokens: 200,
            settled_tokens: 0,
            reserved_cost_microusd: 1_000,
            settled_cost_microusd: 0,
            window_started_at: anchor,
            window_requests: 2,
            window_tokens: 200,
        }
    );

    // 3. Settle both reservations while Policy is ON (`res1` settles at 90/450; `res2` settles unsent 0/0).
    base.reserved_tokens = (base.reserved_tokens - 120).max(0);
    base.reserved_cost_microusd = (base.reserved_cost_microusd - 600).max(0);
    base.settled_tokens += 90;
    base.settled_cost_microusd += 450;
    base.window_tokens = (base.window_tokens - 120 + 90).max(0);

    base.reserved_tokens = (base.reserved_tokens - 80).max(0);
    base.reserved_cost_microusd = (base.reserved_cost_microusd - 400).max(0);
    base.window_requests = (base.window_requests - 1).max(0);
    base.window_tokens = (base.window_tokens - 80).max(0);

    let final_totals =
        fold_stripes_into_bucket_counters(base, &stripes).expect("post-settle fold succeeds");
    assert_eq!(
        final_totals,
        BucketCounterDelta {
            reserved_tokens: 0,
            settled_tokens: 90,
            reserved_cost_microusd: 0,
            settled_cost_microusd: 450,
            window_started_at: anchor,
            window_requests: 1,
            window_tokens: 90,
        }
    );
}

#[test]
fn striped_budget_ledger_policy_on_reserve_policy_off_negative_stripe_settle_policy_on_fold_conservation()
 {
    use crate::store_budget_ledger::{
        BucketCounterDelta, fold_stripes_into_bucket_counters, reservation_stripe_index,
    };

    let tenant_id = Uuid::new_v4();
    let res_id = Uuid::new_v4();
    let anchor = DateTime::parse_from_rfc3339("2026-06-01T12:00:55Z")
        .unwrap()
        .with_timezone(&Utc);

    // 1. Policy ON at `12:00:55Z`: reservation (+150 tokens, +750 microusd) lands directly on parent `budget_buckets`.
    let base = BucketCounterDelta {
        reserved_tokens: 150,
        settled_tokens: 25,
        reserved_cost_microusd: 750,
        settled_cost_microusd: 125,
        window_started_at: anchor,
        window_requests: 1,
        window_tokens: 150,
    };
    let mut stripes = [BucketCounterDelta::default(); 16];

    // 2. Policy OFF (`upsert_policy(enabled=false)`): fold is a no-op since stripes are empty.
    let base_after_off =
        fold_stripes_into_bucket_counters(base, &stripes).expect("disable fold succeeds");
    assert_eq!(base_after_off, base);

    // 3. Settle across minute boundary at `12:01:03Z` (`< 12:00:55Z + 60s`) while Policy is OFF:
    //    writes signed negative reserved & window deltas under the shared `anchor = 12:00:55Z`!
    let s = reservation_stripe_index(tenant_id, res_id) as usize;
    stripes[s].reserved_tokens -= 150;
    stripes[s].settled_tokens += 110;
    stripes[s].reserved_cost_microusd -= 750;
    stripes[s].settled_cost_microusd += 550;
    stripes[s].window_started_at = anchor;
    stripes[s].window_requests = 0;
    stripes[s].window_tokens = 110 - 150; // -40
    assert!(
        stripes[s].reserved_tokens < 0
            && stripes[s].reserved_cost_microusd < 0
            && stripes[s].window_tokens < 0,
        "individual stripe must hold signed negative reserved and window deltas"
    );

    // Also place a stale stripe from an expired earlier window (`anchor - 70s`) to prove it is ignored!
    let stale_idx = (s + 1) % 16;
    stripes[stale_idx].window_started_at = anchor - ChronoDuration::seconds(70);
    stripes[stale_idx].window_requests = 99;
    stripes[stale_idx].window_tokens = 99_999;

    // 4. Policy ON again: `base + SUM(stripes matching anchor)` conserves exact totals!
    let folded = fold_stripes_into_bucket_counters(base_after_off, &stripes)
        .expect("re-enable fold conserves exact totals");
    assert_eq!(
        folded,
        BucketCounterDelta {
            reserved_tokens: 0,
            settled_tokens: 135,
            reserved_cost_microusd: 0,
            settled_cost_microusd: 675,
            window_started_at: anchor,
            window_requests: 1,
            window_tokens: 110,
        }
    );
}

#[test]
fn striped_budget_ledger_shared_window_anchor_handles_codex_counterexamples_1_and_2() {
    use crate::store_budget_ledger::{BucketCounterDelta, fold_stripes_into_bucket_counters};

    let t0 = DateTime::parse_from_rfc3339("2026-06-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let ts = |secs: i64| t0 + ChronoDuration::seconds(secs);

    // Counterexample 1: Unpolicied reserves at `0s, 40s, 70s, 105s, 125s`, where `0s` and `125s`
    // hit the EXACT SAME stripe (`stripe 3`), followed by enabling `RPM = 3` at `126s`.
    let mut parent = BucketCounterDelta::default();
    let mut stripes = [BucketCounterDelta::default(); 16];
    let apply_unpolicied_reserve = |parent: &mut BucketCounterDelta,
                                    stripes: &mut [BucketCounterDelta; 16],
                                    stripe_idx: usize,
                                    now: DateTime<Utc>,
                                    tokens: i64| {
        if (now - parent.window_started_at).num_seconds() >= 60 {
            parent.window_started_at = now;
            parent.window_requests = 0;
            parent.window_tokens = 0;
        }
        let s = &mut stripes[stripe_idx];
        s.reserved_tokens += tokens;
        if s.window_started_at == parent.window_started_at {
            s.window_requests += 1;
            s.window_tokens += tokens;
        } else if s.window_started_at < parent.window_started_at {
            s.window_started_at = parent.window_started_at;
            s.window_requests = 1;
            s.window_tokens = tokens;
        }
    };

    apply_unpolicied_reserve(&mut parent, &mut stripes, 3, ts(0), 100);
    apply_unpolicied_reserve(&mut parent, &mut stripes, 5, ts(40), 100);
    apply_unpolicied_reserve(&mut parent, &mut stripes, 7, ts(70), 100);
    apply_unpolicied_reserve(&mut parent, &mut stripes, 9, ts(105), 100);
    // `125s` hits the EXACT SAME stripe 3 as `0s`, overwriting stripe 3's stale `0s` window with `70s`!
    apply_unpolicied_reserve(&mut parent, &mut stripes, 3, ts(125), 100);

    let folded_126s =
        fold_stripes_into_bucket_counters(parent, &stripes).expect("fold at 126s succeeds");
    assert_eq!(folded_126s.window_started_at, ts(70));
    assert_eq!(
        folded_126s.window_requests, 3,
        "at 126s active window [70s, 130s) must contain all 3 requests (70s, 105s, 125s)"
    );
    assert_eq!(folded_126s.reserved_tokens, 500);

    // Counterexample 2: `0s` reserve (stripe 2), `5s` `unsent` full refund (stripe 2), `50s` new reserve (stripe 11),
    // `61s` enable `RPM = 1` -> parent anchor stayed `0s`, so at `55s` count is `1` and at `61s` `[0s, 60s)` is expired!
    let mut parent2 = BucketCounterDelta::default();
    let mut stripes2 = [BucketCounterDelta::default(); 16];
    apply_unpolicied_reserve(&mut parent2, &mut stripes2, 2, ts(0), 200);
    // `5s` unsent refund on stripe 2:
    stripes2[2].reserved_tokens -= 200;
    assert_eq!(stripes2[2].window_started_at, parent2.window_started_at);
    stripes2[2].window_requests -= 1;
    stripes2[2].window_tokens -= 200;
    // `50s` new reserve on stripe 11 (within `[0s, 60s)` — parent anchor stays `ts(0)`!):
    apply_unpolicied_reserve(&mut parent2, &mut stripes2, 11, ts(50), 300);

    let folded2 = fold_stripes_into_bucket_counters(parent2, &stripes2).expect("fold2 succeeds");
    assert_eq!(folded2.window_started_at, ts(0));
    assert_eq!(folded2.window_requests, 1);
    assert_eq!(folded2.window_tokens, 300);
    assert!(
        (ts(55) - folded2.window_started_at).num_seconds() < 60,
        "at 55s window [0s, 60s) is still active with 1 request"
    );
    assert!(
        (ts(61) - folded2.window_started_at).num_seconds() >= 60,
        "at 61s window [0s, 60s) expires identically to single-row refresh_rate_window"
    );
}

#[test]
fn striped_budget_ledger_partition_specs_by_policy_preserves_canonical_rank_order() {
    use crate::{
        store_budget_ledger::{ordered_bucket_specs, partition_specs_by_policy},
        types::budget_ledger::{BudgetPolicyRecord, BudgetReservationScope},
    };

    let tenant_id = Uuid::new_v4();
    let scope = BudgetReservationScope {
        agent_id: Some("agent-1".to_string()),
        session_id: Some("sess-1".to_string()),
        run_id: Some("run-1".to_string()),
    };
    let specs = ordered_bucket_specs(tenant_id, &scope);
    assert_eq!(specs.len(), 5);

    // Enable policy ONLY on `tenant` (rank 1) and `run` (rank 4); leave `global` (rank 0) disabled
    // and `agent`/`session` (ranks 2, 3) absent.
    let now = Utc::now();
    let mut policies = HashMap::new();
    policies.insert(
        "global".to_string(),
        BudgetPolicyRecord {
            bucket_key: "global".to_string(),
            tenant_id: None,
            scope_rank: 0,
            scope_level: "global".to_string(),
            scope_key: "global".to_string(),
            max_tokens: Some(10_000),
            max_cost_microusd: None,
            max_rpm: None,
            max_tpm: None,
            enabled: false,
            updated_by: "admin".to_string(),
            created_at: now,
            updated_at: now,
        },
    );
    for idx in [1usize, 4usize] {
        let s = &specs[idx];
        policies.insert(
            s.bucket_key.clone(),
            BudgetPolicyRecord {
                bucket_key: s.bucket_key.clone(),
                tenant_id: s.tenant_id,
                scope_rank: s.rank,
                scope_level: s.level.as_str().to_string(),
                scope_key: s.scope_key.clone(),
                max_tokens: Some(5_000),
                max_cost_microusd: None,
                max_rpm: None,
                max_tpm: None,
                enabled: true,
                updated_by: "admin".to_string(),
                created_at: now,
                updated_at: now,
            },
        );
    }

    let (policied, unpolicied) = partition_specs_by_policy(&specs, &policies);
    let policied_ranks: Vec<i16> = policied.iter().map(|s| s.rank).collect();
    let unpolicied_ranks: Vec<i16> = unpolicied.iter().map(|s| s.rank).collect();
    assert_eq!(policied_ranks, vec![1, 4]);
    assert_eq!(unpolicied_ranks, vec![0, 2, 3]);
}

#[test]
fn striped_budget_ledger_fold_overflow_and_pool_acquire_timeout_config() {
    use crate::store_budget_ledger::{BucketCounterDelta, fold_stripes_into_bucket_counters};

    let base = BucketCounterDelta {
        settled_tokens: i64::MAX - 5,
        ..BucketCounterDelta::default()
    };
    let stripes = [BucketCounterDelta {
        reserved_tokens: 10,
        ..BucketCounterDelta::default()
    }];
    let err = fold_stripes_into_bucket_counters(base, &stripes)
        .expect_err("reserved + settled exceeding i64::MAX must fail closed");
    assert_eq!(err.reason, "bucket_counter_overflow");

    assert_eq!(
        db_acquire_timeout_from_lookup(|_| None),
        Duration::from_secs(10)
    );
    assert_eq!(
        db_acquire_timeout_from_lookup(|_| Some("0".to_string())),
        Duration::from_secs(10)
    );
    assert_eq!(
        db_acquire_timeout_from_lookup(|_| Some("25".to_string())),
        Duration::from_secs(25)
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_cross_minute_60s_window_policy_off_to_on_and_cross_policy_settle()
-> Result<()> {
    use crate::store_budget_ledger::ScopedTestBudgetClock;

    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(&admin_pool, tenant_id, "Cross Minute 60s Window Tenant").await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 4).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state);
    let headers = [
        ("x-mdn-agents-subject", "admin-cross-min-60s"),
        ("x-mdn-agents-roles", "admin"),
    ];
    let parse_ts = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);

    let outcome: Result<()> = async {
        // --- Part 1: Fixed cross-minute timestamps `12:00:59 -> 12:01:01 -> 12:01:02 -> 12:01:59` ---
        let t_12_00_59 = parse_ts("2026-06-01T12:00:59Z");
        let t_12_01_01 = parse_ts("2026-06-01T12:01:01Z");
        let t_12_01_02 = parse_ts("2026-06-01T12:01:02Z");
        let t_12_01_59 = parse_ts("2026-06-01T12:01:59Z");

        let clock = ScopedTestBudgetClock::set(t_12_00_59);
        let agent_a = "agent-cross-min-rpm-tpm";
        let bucket_a = format!("tenant:{tenant_id}:agent:{agent_a}");

        // 1a. At 12:00:59 (Policy OFF): 1 reservation of 1200 tokens (800 in + 400 out).
        let (st, _, res1) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "cross-min-12-00-59",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_a),
                None,
                None,
                "openai",
                "gpt-5",
                800,
                400,
                500,
                Some(300),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "{res1}");

        // 1b. Two seconds later across the minute boundary at 12:01:01: summary must STILL show active window (1 req, 1200 tokens)!
        clock.set_to(t_12_01_01);
        let (st, _, sum_12_01_01) = send_json_request(
            &app,
            Method::GET,
            &format!("/v1/budgets/summary?agent_id={agent_a}"),
            &headers,
            None,
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{sum_12_01_01}");
        let agent_a_sum = sum_12_01_01["buckets"]
            .as_array()
            .context("buckets array")?
            .iter()
            .find(|b| b["bucket_key"].as_str() == Some(bucket_a.as_str()))
            .context("agent_a bucket summary")?;
        anyhow::ensure!(
            agent_a_sum["window_requests"] == 1 && agent_a_sum["window_tokens"] == 1200,
            "at 12:01:01 (2s after 12:00:59) unpolicied summary must preserve 1/1200, got {agent_a_sum}"
        );

        // 1c. At 12:01:01: enable policy with `max_rpm = 2, max_tpm = 1500` -> stripes drain, folded window_started_at == 12:00:59!
        let (st, _, pol_on) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": agent_a,
                "max_rpm": 2,
                "max_tpm": 1500,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{pol_on}");

        let stripe_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM budget_bucket_stripes WHERE bucket_key = $1",
        )
        .bind(&bucket_a)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(stripe_count == 0, "expected 0 stripes after fold");
        let (folded_start, folded_reqs, folded_toks): (DateTime<Utc>, i64, i64) = sqlx::query_as(
            "SELECT rate_window_started_at, window_requests, window_tokens
             FROM budget_buckets
             WHERE bucket_key = $1",
        )
        .bind(&bucket_a)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            folded_start == t_12_00_59 && folded_reqs == 1 && folded_toks == 1200,
            "expected folded (12:00:59Z, 1, 1200), got ({folded_start}, {folded_reqs}, {folded_toks})"
        );

        // 1d. At 12:01:02 (3s after 12:00:59): 400-token request (1200 + 400 = 1600 > 1500) MUST be rejected by TPM!
        clock.set_to(t_12_01_02);
        let (st, _, tpm_rej) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "cross-min-12-01-02-tpm",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_a),
                None,
                None,
                "openai",
                "gpt-5",
                200,
                200,
                100,
                Some(300),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::TOO_MANY_REQUESTS && tpm_rej["error"]["reason"] == "tpm_limit_exceeded",
            "expected 429 tpm_limit_exceeded at 12:01:02, got {st}: {tpm_rej}"
        );

        // Tighten `max_rpm = 1` at 12:01:02 -> 10-token request MUST be rejected by RPM!
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": agent_a,
                "max_rpm": 1,
                "max_tpm": 1500,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, rpm_rej) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "cross-min-12-01-02-rpm",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_a),
                None,
                None,
                "openai",
                "gpt-5",
                5,
                5,
                10,
                Some(300),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::TOO_MANY_REQUESTS && rpm_rej["error"]["reason"] == "rpm_limit_exceeded",
            "expected 429 rpm_limit_exceeded at 12:01:02, got {st}: {rpm_rej}"
        );

        // 1e. At 12:01:59 (exactly 60s after 12:00:59): window tumbles naturally and request SUCCEEDS!
        clock.set_to(t_12_01_59);
        let (st, _, ok_after_60s) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "cross-min-12-01-59-ok",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_a),
                None,
                None,
                "openai",
                "gpt-5",
                50,
                50,
                50,
                Some(300),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CREATED,
            "expected 201 CREATED once 60s elapsed at 12:01:59, got {st}: {ok_after_60s}"
        );

        // --- Part 2: Cross-minute Policy ON (12:00:55) -> Reserve 1000 -> Policy OFF (12:00:58) -> Settle 650 (12:01:03) -> Policy ON (12:01:05) ---
        let t_12_00_55 = parse_ts("2026-06-01T12:00:55Z");
        let t_12_00_58 = parse_ts("2026-06-01T12:00:58Z");
        let t_12_01_03 = parse_ts("2026-06-01T12:01:03Z");
        let t_12_01_05 = parse_ts("2026-06-01T12:01:05Z");
        let t_12_01_06 = parse_ts("2026-06-01T12:01:06Z");

        clock.set_to(t_12_00_55);
        let agent_b = "agent-cross-min-settle";
        let bucket_b = format!("tenant:{tenant_id}:agent:{agent_b}");
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": agent_b,
                "max_tokens": 5000,
                "max_tpm": 1500,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, res_b) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "cross-min-on-res-1000",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_b),
                None,
                None,
                "openai",
                "gpt-5",
                600,
                400,
                500,
                Some(300),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "{res_b}");
        let res_b_id = res_b["reservation_id"]
            .as_str()
            .context("res_b_id")?
            .to_string();

        // Disable policy at 12:00:58.
        clock.set_to(t_12_00_58);
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": agent_b,
                "max_tokens": 5000,
                "max_tpm": 1500,
                "enabled": false
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        // Settle 650 actual tokens across the minute boundary at 12:01:03 (8s after 12:00:55)!
        clock.set_to(t_12_01_03);
        let (st, _, rec_b) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{res_b_id}/reconcile"),
            &headers,
            Some(json!({
                "outcome": "succeeded",
                "actual": {
                    "input_tokens": 400,
                    "output_tokens": 250,
                    "actual_cost_microusd": 325
                },
                "provider_request_id": "req-cross-min-650"
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{rec_b}");

        // Re-enable policy at 12:01:05 and verify exact conservation:
        // reserved=0, settled=650, rate_window_started_at=12:00:55Z, window_requests=1, window_tokens=650!
        clock.set_to(t_12_01_05);
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": agent_b,
                "max_tokens": 5000,
                "max_tpm": 1500,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (b_res, b_set, b_res_cost, b_set_cost, b_win_start, b_win_reqs, b_win_toks): (
            i64,
            i64,
            i64,
            i64,
            DateTime<Utc>,
            i64,
            i64,
        ) = sqlx::query_as(
            "SELECT reserved_tokens, settled_tokens, reserved_cost_microusd, settled_cost_microusd,
                    rate_window_started_at, window_requests, window_tokens
             FROM budget_buckets
             WHERE bucket_key = $1",
        )
        .bind(&bucket_b)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            b_res == 0
                && b_set == 650
                && b_res_cost == 0
                && b_set_cost == 325
                && b_win_start == t_12_00_55
                && b_win_reqs == 1
                && b_win_toks == 650,
            "expected folded cross-minute counters (0, 650, 0, 325, 12:00:55Z, 1, 650), got ({b_res}, {b_set}, {b_res_cost}, {b_set_cost}, {b_win_start}, {b_win_reqs}, {b_win_toks})"
        );

        // At 12:01:06 (still inside [12:00:55, 12:01:55)): 900 tokens (650 + 900 = 1550 > 1500) is blocked by TPM,
        // while 850 tokens (650 + 850 = 1500 <= 1500) succeeds!
        clock.set_to(t_12_01_06);
        let (st, _, over_tpm) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "cross-min-settle-over-tpm",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_b),
                None,
                None,
                "openai",
                "gpt-5",
                500,
                400,
                450,
                Some(300),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::TOO_MANY_REQUESTS && over_tpm["error"]["reason"] == "tpm_limit_exceeded",
            "expected 429 tpm_limit_exceeded for 650+900>1500, got {st}: {over_tpm}"
        );

        let (st, _, exact_tpm) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "cross-min-settle-exact-tpm",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_b),
                None,
                None,
                "openai",
                "gpt-5",
                500,
                350,
                425,
                Some(300),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CREATED,
            "expected 201 CREATED for 650+850==1500, got {st}: {exact_tpm}"
        );

        // --- Part 3: Codex Counterexample 1 (`0s, 40s, 70s, 105s, 125s` unpolicied reserves -> `126s` enable `RPM = 3`) ---
        let t0 = parse_ts("2026-06-01T13:00:00Z");
        let ts = |secs: i64| t0 + ChronoDuration::seconds(secs);
        let agent_c = "agent-codex-counterexample-1";
        let bucket_c = format!("tenant:{tenant_id}:agent:{agent_c}");

        for (idx, offset_s) in [0_i64, 40, 70, 105, 125].into_iter().enumerate() {
            clock.set_to(ts(offset_s));
            if offset_s == 40 {
                // Also pre-seed `ts(0)` on ALL 16 stripes of `bucket_c` so whichever `stripe_idx`
                // `125s` lands on is 100% guaranteed to overwrite a stripe that previously held `0s`!
                sqlx::query(
                    "INSERT INTO budget_bucket_stripes (
                         bucket_key, stripe_idx, tenant_id,
                         reserved_tokens, settled_tokens, reserved_cost_microusd, settled_cost_microusd,
                         window_started_at, window_requests, window_tokens, updated_at
                     )
                     SELECT $1, g::smallint, $2, 0, 0, 0, 0, $3, 1, 10, $3
                     FROM generate_series(0, 15) AS g
                     ON CONFLICT (bucket_key, stripe_idx) DO NOTHING",
                )
                .bind(&bucket_c)
                .bind(tenant_id)
                .bind(ts(0))
                .execute(&admin_pool)
                .await?;
            }
            let (st, _, body) = send_json_request(
                &app,
                Method::POST,
                "/v1/budgets/reservations",
                &headers,
                Some(sample_reserve_payload(
                    &format!("ce1-res-{idx}-{offset_s}s"),
                    Some(tenant_id),
                    "mdn-foundry",
                    Some(agent_c),
                    None,
                    None,
                    "openai",
                    "gpt-5",
                    50,
                    50,
                    50,
                    Some(600),
                )),
            )
            .await;
            anyhow::ensure!(st == StatusCode::CREATED, "ce1 {offset_s}s: {body}");
        }

        clock.set_to(ts(126));
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": agent_c,
                "max_rpm": 3,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (c_win_start, c_win_reqs): (DateTime<Utc>, i64) = sqlx::query_as(
            "SELECT rate_window_started_at, window_requests
             FROM budget_buckets
             WHERE bucket_key = $1",
        )
        .bind(&bucket_c)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            c_win_start == ts(70) && c_win_reqs == 3,
            "Counterexample 1: expected folded window (t0+70s, 3), got ({c_win_start}, {c_win_reqs})"
        );

        let (st, _, ce1_rej) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "ce1-126s-blocked",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_c),
                None,
                None,
                "openai",
                "gpt-5",
                10,
                10,
                10,
                Some(600),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::TOO_MANY_REQUESTS && ce1_rej["error"]["reason"] == "rpm_limit_exceeded",
            "Counterexample 1: expected 429 rpm_limit_exceeded at 126s, got {st}: {ce1_rej}"
        );

        clock.set_to(ts(130));
        let (st, _, ce1_ok) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "ce1-130s-allowed",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_c),
                None,
                None,
                "openai",
                "gpt-5",
                10,
                10,
                10,
                Some(600),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CREATED,
            "Counterexample 1: expected 201 CREATED at 130s, got {st}: {ce1_ok}"
        );

        // --- Part 4: Codex Counterexample 2 (`0s` reserve -> `5s` unsent refund -> `50s` reserve -> `61s` enable `RPM = 1`) ---
        let t2_0 = parse_ts("2026-06-01T14:00:00Z");
        let ts2 = |secs: i64| t2_0 + ChronoDuration::seconds(secs);
        let agent_d = "agent-codex-counterexample-2";
        let bucket_d = format!("tenant:{tenant_id}:agent:{agent_d}");

        clock.set_to(ts2(0));
        let (st, _, ce2_r0) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "ce2-0s-res",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_d),
                None,
                None,
                "openai",
                "gpt-5",
                100,
                100,
                100,
                Some(600),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "{ce2_r0}");
        let ce2_r0_id = ce2_r0["reservation_id"].as_str().context("ce2_r0_id")?;

        clock.set_to(ts2(5));
        let (st, _, ce2_unsent) = send_json_request(
            &app,
            Method::POST,
            &format!("/v1/budgets/reservations/{ce2_r0_id}/reconcile"),
            &headers,
            Some(json!({ "outcome": "unsent" })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{ce2_unsent}");

        clock.set_to(ts2(50));
        let (st, _, ce2_r50) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "ce2-50s-res",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_d),
                None,
                None,
                "openai",
                "gpt-5",
                150,
                150,
                150,
                Some(600),
            )),
        )
        .await;
        anyhow::ensure!(st == StatusCode::CREATED, "{ce2_r50}");

        // At `55s` (still inside `[0s, 60s)`): summary must report `window_requests == 1, window_tokens == 300`!
        clock.set_to(ts2(55));
        let (st, _, sum_55s) = send_json_request(
            &app,
            Method::GET,
            &format!("/v1/budgets/summary?agent_id={agent_d}"),
            &headers,
            None,
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{sum_55s}");
        let d_sum = sum_55s["buckets"]
            .as_array()
            .context("buckets")?
            .iter()
            .find(|b| b["bucket_key"].as_str() == Some(bucket_d.as_str()))
            .context("bucket_d")?;
        anyhow::ensure!(
            d_sum["window_requests"] == 1 && d_sum["window_tokens"] == 300,
            "Counterexample 2 at 55s: expected 1/300 in [0s, 60s), got {d_sum}"
        );

        // At `61s` (`>= 0s + 60s`): enable `RPM = 1`; `[0s, 60s)` is expired so request at `61s` starts `[61s, 121s)` and `62s` is rejected!
        clock.set_to(ts2(61));
        let (st, _, _) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "agent",
                "scope_key": agent_d,
                "max_rpm": 1,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK);

        let (st, _, ce2_61_ok) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "ce2-61s-new-win",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_d),
                None,
                None,
                "openai",
                "gpt-5",
                20,
                20,
                20,
                Some(600),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::CREATED,
            "Counterexample 2 at 61s: expected 201 CREATED on expired [0s, 60s), got {st}: {ce2_61_ok}"
        );

        clock.set_to(ts2(62));
        let (st, _, ce2_62_rej) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "ce2-62s-blocked",
                Some(tenant_id),
                "mdn-foundry",
                Some(agent_d),
                None,
                None,
                "openai",
                "gpt-5",
                20,
                20,
                20,
                Some(600),
            )),
        )
        .await;
        anyhow::ensure!(
            st == StatusCode::TOO_MANY_REQUESTS && ce2_62_rej["error"]["reason"] == "rpm_limit_exceeded",
            "Counterexample 2 at 62s: expected 429 rpm_limit_exceeded, got {st}: {ce2_62_rej}"
        );

        // --- Part 5: Bounded Constant O(1) Row-Size Verification Across 100 Multi-Window Unpolicied Reservations ---
        let t3_0 = parse_ts("2026-06-01T15:00:00Z");
        let agent_e = "agent-constant-row-size";
        let bucket_e = format!("tenant:{tenant_id}:agent:{agent_e}");
        for i in 0..100_i64 {
            // Advance 5s per reservation across 500s (>8 full 60s window rotations across all 16 stripes!).
            clock.set_to(t3_0 + ChronoDuration::seconds(i * 5));
            let (st, _, body) = send_json_request(
                &app,
                Method::POST,
                "/v1/budgets/reservations",
                &headers,
                Some(sample_reserve_payload(
                    &format!("o1-size-res-{i}"),
                    Some(tenant_id),
                    "mdn-foundry",
                    Some(agent_e),
                    None,
                    None,
                    "openai",
                    "gpt-5",
                    10,
                    10,
                    10,
                    Some(3600),
                )),
            )
            .await;
            anyhow::ensure!(st == StatusCode::CREATED, "o1 res {i}: {body}");
        }
        let max_row_bytes: i32 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(pg_column_size(s.*)), 0)
             FROM budget_bucket_stripes s
             WHERE s.bucket_key = $1",
        )
        .bind(&bucket_e)
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            max_row_bytes > 0 && max_row_bytes <= 256,
            "expected strictly constant O(1) stripe row size <= 256 bytes after 100 multi-window reservations, got {max_row_bytes} bytes"
        );

        drop(clock);
        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_budget_ledger_lock_wait_crossing_60s_rotates_skipped_global_and_for_no_key_update_avoids_fk_deadlock()
-> Result<()> {
    use crate::store_budget_ledger::ScopedTestBudgetClock;

    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _plat_tok = EnvVarGuard::set(
        "MDN_AGENTS_PLATFORM_ADMIN_TOKEN",
        "plat-round4-concur-token-0123456789",
    );

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let admin_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;
    reset_global_budget_state(&admin_pool).await?;

    let tenant_id = Uuid::new_v4();
    create_pg_tenant(
        &admin_pool,
        tenant_id,
        "Round 4 Concurrency Interleaving Tenant",
    )
    .await?;
    let pool = setup_pg_budget_pool(&database_url, tenant_id, 8).await?;
    let state = pg_test_state(
        pool.clone(),
        tenant_id,
        TenantRuntimeMode::SingleRuntimeTenant,
    );
    let app = build_router(state);
    let tenant_str = tenant_id.to_string();
    let parse_ts = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);

    let outcome: Result<()> = async {
        // =========================================================================
        // Controlled Interleaving 1:
        //   - `global` has NO policy and `rate_window_started_at = 12:00:00Z` with 0 existing
        //     stripe rows in `budget_bucket_stripes` (all 16 `global` stripes uncreated!).
        //   - `tenant` HAS an enabled policy (`max_tokens = 100_000`).
        //   - `holder_tx` holds `FOR NO KEY UPDATE` on `budget_buckets` (`tenant:{tenant_id}`).
        //   - Task A starts at `12:00:59Z` (`global` not expired yet -> initially skips `global`),
        //     and blocks waiting on `holder_tx`'s `tenant` row lock!
        //   - While Task A is blocked in PG, clock advances to `12:01:01Z` (`>= 12:00:00Z + 60s`)
        //     and `holder_tx` releases `tenant`.
        //   - Task A wakes up, detects `global` crossed 60s during lock wait, rolls back to
        //     `SAVEPOINT sp_prepare_policy_buckets`, re-locks `[global, tenant]` in canonical
        //     order, rotates `global` to `12:01:01Z`, and records its new `global` stripe under
        //     `12:01:01Z`!
        //   - At `12:01:02Z`, enabling `global` `max_rpm = 1` folds `window_requests == 1` at
        //     `12:01:01Z` and rejects a new request at `12:01:02Z` with `429 rpm_limit_exceeded`!
        // =========================================================================
        let t_12_00_00 = parse_ts("2026-06-02T12:00:00Z");
        let t_12_00_59 = parse_ts("2026-06-02T12:00:59Z");
        let t_12_01_01 = parse_ts("2026-06-02T12:01:01Z");
        let t_12_01_02 = parse_ts("2026-06-02T12:01:02Z");

        let clock = ScopedTestBudgetClock::set(t_12_00_00);
        let headers = [
            ("x-mdn-agents-subject", "admin-round4"),
            ("x-mdn-agents-roles", "admin"),
        ];
        let plat_headers = [
            ("x-mdn-agents-tenant-id", tenant_str.as_str()),
            ("authorization", "Bearer plat-round4-concur-token-0123456789"),
        ];

        // Enable tenant policy (`max_tokens = 100_000`) at 12:00:00Z (ensures `tenant:{tenant_id}` row exists).
        let (st, _, pol_resp) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &headers,
            Some(json!({
                "scope_level": "tenant",
                "max_tokens": 100_000,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{pol_resp}");

        // Set `global` anchor to `12:00:00Z` with 0 stripe rows in `budget_bucket_stripes`!
        sqlx::query("DELETE FROM budget_bucket_stripes WHERE bucket_key = 'global'")
            .execute(&admin_pool)
            .await?;
        sqlx::query(
            "UPDATE budget_buckets
             SET rate_window_started_at = $1,
                 window_requests = 0,
                 window_tokens = 0,
                 updated_at = $1
             WHERE bucket_key = 'global'",
        )
        .bind(t_12_00_00)
        .execute(&admin_pool)
        .await?;

        let tenant_bucket_key = format!("tenant:{tenant_id}");
        let mut holder_tx = admin_pool.begin().await?;
        let _: String = sqlx::query_scalar(
            "SELECT bucket_key FROM budget_buckets WHERE bucket_key = $1 FOR NO KEY UPDATE",
        )
        .bind(&tenant_bucket_key)
        .fetch_one(&mut *holder_tx)
        .await?;

        // Set clock to 12:00:59Z (`59s < 60s` -> `global` NOT expired yet!) and spawn Task A.
        clock.set_to(t_12_00_59);
        let app_clone = app.clone();
        let task_a = tokio::spawn(async move {
            let h = [
                ("x-mdn-agents-subject", "admin-round4"),
                ("x-mdn-agents-roles", "admin"),
            ];
            send_json_request(
                &app_clone,
                Method::POST,
                "/v1/budgets/reservations",
                &h,
                Some(sample_reserve_payload(
                    "idemp-cross-wait-a",
                    Some(tenant_id),
                    "mdn-foundry",
                    None,
                    None,
                    None,
                    "openai",
                    "gpt-5",
                    60,
                    40,
                    100,
                    Some(300),
                )),
            )
            .await
        });

        // Wait until PostgreSQL confirms Task A is actively blocked on `budget_buckets` (`Lock` wait)!
        let mut observed_wait = false;
        for _ in 0..400 {
            let waiting_count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)
                 FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND state = 'active'
                   AND wait_event_type = 'Lock'
                   AND query LIKE '%FROM budget_buckets%'",
            )
            .fetch_one(&admin_pool)
            .await?;
            if waiting_count >= 1 {
                observed_wait = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        anyhow::ensure!(
            observed_wait,
            "expected Task A to block in PostgreSQL waiting on holder_tx's tenant bucket lock"
        );

        // Advance clock across the 60s boundary to `12:01:01Z` BEFORE releasing `holder_tx`!
        clock.set_to(t_12_01_01);
        holder_tx.rollback().await?;

        let (st_a, _, body_a) = task_a.await?;
        anyhow::ensure!(st_a == StatusCode::CREATED, "Task A failed: {body_a}");

        // Verify `global` rotated to `12:01:01Z` and the newly created `global` stripe has `12:01:01Z, 1, 100`!
        let g_parent_start: DateTime<Utc> = sqlx::query_scalar(
            "SELECT rate_window_started_at FROM budget_buckets WHERE bucket_key = 'global'",
        )
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            g_parent_start == t_12_01_01,
            "expected global parent window rotated to 12:01:01Z after savepoint retry, got {g_parent_start}"
        );
        let (g_stripe_start, g_stripe_reqs, g_stripe_toks): (DateTime<Utc>, i64, i64) =
            sqlx::query_as(
                "SELECT window_started_at, window_requests, window_tokens
                 FROM budget_bucket_stripes
                 WHERE bucket_key = 'global'",
            )
            .fetch_one(&admin_pool)
            .await?;
        anyhow::ensure!(
            g_stripe_start == t_12_01_01 && g_stripe_reqs == 1 && g_stripe_toks == 100,
            "expected global stripe (12:01:01Z, 1, 100), got ({g_stripe_start}, {g_stripe_reqs}, {g_stripe_toks})"
        );

        // At `12:01:02Z`, enable `global` policy `max_rpm = 1` -> must fold `window_requests == 1` and block!
        clock.set_to(t_12_01_02);
        let (st, _, g_pol) = send_json_request(
            &app,
            Method::PUT,
            "/v1/budgets/policies",
            &plat_headers,
            Some(json!({
                "scope_level": "global",
                "max_rpm": 1,
                "enabled": true
            })),
        )
        .await;
        anyhow::ensure!(st == StatusCode::OK, "{g_pol}");

        let (st_rej, _, rej_body) = send_json_request(
            &app,
            Method::POST,
            "/v1/budgets/reservations",
            &headers,
            Some(sample_reserve_payload(
                "idemp-global-rpm-blocked-12-01-02",
                Some(tenant_id),
                "mdn-foundry",
                None,
                None,
                None,
                "openai",
                "gpt-5",
                5,
                5,
                10,
                Some(300),
            )),
        )
        .await;
        anyhow::ensure!(
            st_rej == StatusCode::TOO_MANY_REQUESTS
                && rej_body["error"]["reason"] == "rpm_limit_exceeded"
                && rej_body["error"]["scope_level"] == "global",
            "expected 429 global rpm_limit_exceeded at 12:01:02Z, got {st_rej}: {rej_body}"
        );

        // =========================================================================
        // Controlled Interleaving 2:
        //   Drives REAL `POST /v1/budgets/reservations` (`prepare_policy_aware_buckets_pg`) as Task B!
        //   - `global` has NO policy (`rate_window_started_at = 12:00:00Z`) and 0 stripe rows
        //     in `budget_bucket_stripes` (all 16 `global` stripes uncreated!).
        //   - `tenant` HAS an enabled policy (`max_tokens = 100_000`).
        //   - `tx_a` (representing pre-expiry caller A already holding `tenant`) holds
        //     `FOR NO KEY UPDATE` on `tenant:{tenant_id}`.
        //   - Clock is set to `12:01:01Z` (`global` expired!) and REAL HTTP Task B
        //     (`POST /v1/budgets/reservations`, distinct key `idemp-real-http-fk-b`) starts:
        //     `prepare_policy_aware_buckets_pg` locks row 0 (`'global'`) FIRST and then blocks
        //     in PostgreSQL waiting on row 1 (`tenant:{tenant_id}`, held by `tx_a`)!
        //   - While real Task B holds its production lock on `'global'` and waits on `tenant`,
        //     `tx_a` inserts a brand-new `('global', 15)` row into `budget_bucket_stripes`
        //     (triggering PG17's FK `FOR KEY SHARE` check on `'global'`).
        //   - If `prepare_policy_aware_buckets_pg` used `FOR UPDATE`, PG17 would raise `40P01`
        //     deadlock! With `FOR NO KEY UPDATE`, `tx_a` succeeds immediately and commits, and
        //     real HTTP Task B completes with `201 CREATED` and zero deadlock!
        // =========================================================================
        reset_global_budget_state(&admin_pool).await?;
        sqlx::query("DELETE FROM budget_bucket_stripes WHERE bucket_key = 'global'")
            .execute(&admin_pool)
            .await?;
        sqlx::query(
            "UPDATE budget_buckets
             SET rate_window_started_at = $1,
                 window_requests = 0,
                 window_tokens = 0,
                 updated_at = $1
             WHERE bucket_key = 'global'",
        )
        .bind(t_12_00_00)
        .execute(&admin_pool)
        .await?;

        let mut tx_a = admin_pool.begin().await?;
        let _: String = sqlx::query_scalar(
            "SELECT bucket_key FROM budget_buckets WHERE bucket_key = $1 FOR NO KEY UPDATE",
        )
        .bind(&tenant_bucket_key)
        .fetch_one(&mut *tx_a)
        .await?;

        clock.set_to(t_12_01_01);
        let app_clone_b = app.clone();
        let task_b = tokio::spawn(async move {
            let h = [
                ("x-mdn-agents-subject", "admin-round4"),
                ("x-mdn-agents-roles", "admin"),
            ];
            send_json_request(
                &app_clone_b,
                Method::POST,
                "/v1/budgets/reservations",
                &h,
                Some(sample_reserve_payload(
                    "idemp-real-http-fk-b",
                    Some(tenant_id),
                    "mdn-foundry",
                    None,
                    None,
                    None,
                    "openai",
                    "gpt-5",
                    50,
                    50,
                    80,
                    Some(300),
                )),
            )
            .await
        });

        // Wait until real HTTP Task B has locked `'global'` (row 0) and is blocked waiting on `tenant` (row 1)!
        let mut b_waiting_on_tenant = false;
        for _ in 0..400 {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)
                 FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND state = 'active'
                   AND wait_event_type = 'Lock'
                   AND query LIKE '%FROM budget_buckets%'",
            )
            .fetch_one(&admin_pool)
            .await?;
            if waiting >= 1 {
                b_waiting_on_tenant = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        anyhow::ensure!(
            b_waiting_on_tenant,
            "expected real HTTP Task B (holding FOR NO KEY UPDATE on global) to block waiting on tx_a's tenant lock"
        );

        // Pick a stripe_idx (`15`) distinct from or colliding with Task B — either way `'global'` currently
        // has 0 stripe rows so `tx_a` inserts a BRAND-NEW `'global'` child row into `budget_bucket_stripes`,
        // acquiring `FOR KEY SHARE` on `'global'` while real HTTP Task B holds `'global'`!
        sqlx::query(
            "INSERT INTO budget_bucket_stripes (
                 bucket_key, stripe_idx, tenant_id,
                 reserved_tokens, settled_tokens, reserved_cost_microusd, settled_cost_microusd,
                 window_started_at, window_requests, window_tokens, updated_at
             ) VALUES ('global', 15, NULL, 40, 0, 40, 0, $1, 1, 40, $1)",
        )
        .bind(t_12_00_59)
        .execute(&mut *tx_a)
        .await?;
        tx_a.commit().await?;

        let (st_b, _, body_b) = task_b.await?;
        anyhow::ensure!(
            st_b == StatusCode::CREATED,
            "expected real HTTP Task B to succeed with 201 CREATED and zero FK deadlock, got {st_b}: {body_b}"
        );

        let global_reserved_sum: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(reserved_tokens), 0)::bigint
             FROM budget_bucket_stripes
             WHERE bucket_key = 'global'",
        )
        .fetch_one(&admin_pool)
        .await?;
        anyhow::ensure!(
            global_reserved_sum == 140,
            "expected both tx_a (40) and real HTTP Task B (100) global stripe writes to commit (total 140), got {global_reserved_sum}"
        );

        drop(clock);
        Ok(())
    }
    .await;

    pool.close().await;
    cleanup_pg_tenant(&admin_pool, tenant_id).await?;
    reset_global_budget_state(&admin_pool).await?;
    admin_pool.close().await;
    outcome
}
