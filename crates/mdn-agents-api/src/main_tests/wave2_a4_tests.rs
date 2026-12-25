use super::*;

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;

use crate::{
    foundry_event_ingestion::{
        FOUNDRY_TOOL_INBOUND_LISTENER_DELIVERIES, FOUNDRY_TOOL_SUBSCRIBE_CHANGES,
        FOUNDRY_TOOL_WATCH_MACHINERY_PROCESS, FoundryBridgeIngestResult, FoundryBridgeTriageState,
        FoundryBridgeTriageVerdict, FoundryEventStreamKind, FoundryEventTriagePolicy,
        FoundryStateTransitionRule, IngestFoundryBridgeEventsRequest, NormalizedFoundryStreamEvent,
        evaluate_foundry_event_triage, ingest_foundry_bridge_events,
    },
    observability::{HttpTelemetryExporter, OtlpBackpressurePolicy},
    store_foundry_bridge_cursors::FoundryBridgeCursorRecord,
    worker_fairshare::{
        FairShareJobCandidate, WorkerBulkheadConfig, claim_next_execution_job_fair_share,
        claim_next_session_loop_job_fair_share, order_fair_share_candidates,
    },
    worker_scheduler::{
        SchedulerBulkheadCaps, Work, WorkKind, WorkerBackend, run_worker_with_bulkhead,
    },
};

#[derive(Default)]
struct MockFoundryStreamServerState {
    received_cursors: Mutex<Vec<(String, Option<String>)>>,
    degraded_mode: AtomicBool,
    poll_count: AtomicUsize,
}

async fn mock_foundry_stream_mcp_handler(
    State(mock): State<Arc<MockFoundryStreamServerState>>,
    Json(body): Json<Value>,
) -> (StatusCode, HeaderMap, Json<Value>) {
    let mut headers = HeaderMap::new();
    headers.insert("mcp-session-id", "mock-wave2-a4-session".parse().unwrap());
    let id = body.get("id").cloned().unwrap_or(json!(1));
    let method = body.get("method").and_then(Value::as_str).unwrap_or("");

    match method {
        "initialize" => (
            StatusCode::OK,
            headers,
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "serverInfo": {"name": "mock-mdn-foundry", "version": "0.19.0"},
                    "capabilities": {"tools": {}}
                }
            })),
        ),
        "notifications/initialized" => (StatusCode::ACCEPTED, headers, Json(json!({}))),
        "tools/call" => {
            let tool = body
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or("");
            let args = body
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or(json!({}));
            let cursor = args
                .get("cursor")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            mock.received_cursors
                .lock()
                .unwrap()
                .push((tool.to_string(), cursor.clone()));
            let poll_idx = mock.poll_count.fetch_add(1, Ordering::Relaxed);

            if mock.degraded_mode.load(Ordering::Relaxed) {
                return (
                    StatusCode::OK,
                    headers,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{
                                "type": "text",
                                "text": json!({
                                    "degraded": true,
                                    "truncated": true,
                                    "next_cursor": "9999",
                                    "events": [{
                                        "event_id": "evt-degraded-1",
                                        "event_type": "order.updated",
                                        "object_type": "Order",
                                        "object_id": "ord-99",
                                        "cursor": "9999",
                                        "priority": 90,
                                        "changed_fields": ["status"],
                                        "before": {"status": "open"},
                                        "after": {"status": "escalated"}
                                    }]
                                }).to_string()
                            }]
                        }
                    })),
                );
            }

            let payload = match (tool, cursor.as_deref()) {
                (FOUNDRY_TOOL_SUBSCRIBE_CHANGES, None | Some("")) => json!({
                    "next_cursor": "104",
                    "changes": [
                        {
                            "event_id": "chg-noise-allowlist",
                            "event_type": "telemetry.heartbeat",
                            "object_type": "Order",
                            "object_id": "ord-1",
                            "cursor": "101",
                            "priority": 10,
                            "changed_fields": ["heartbeat_at"],
                            "before": {"heartbeat_at": 1},
                            "after": {"heartbeat_at": 2}
                        },
                        {
                            "event_id": "chg-noise-unchanged",
                            "event_type": "order.updated",
                            "object_type": "Order",
                            "object_id": "ord-1",
                            "cursor": "102",
                            "priority": 80,
                            "changed_fields": ["status"],
                            "before": {"status": "pending"},
                            "after": {"status": "pending"}
                        },
                        {
                            "event_id": "chg-actionable-1",
                            "event_type": "order.updated",
                            "object_type": "Order",
                            "object_id": "ord-1",
                            "cursor": "103",
                            "priority": 85,
                            "changed_fields": ["status"],
                            "before": {"status": "pending"},
                            "after": {"status": "escalated"},
                            "delivered_at": format!("2026-12-25T00:00:0{poll_idx}Z")
                        },
                        {
                            "event_id": "chg-noise-dup-or-cooldown",
                            "event_type": "order.updated",
                            "object_type": "Order",
                            "object_id": "ord-1",
                            "cursor": "104",
                            "priority": 85,
                            "changed_fields": ["status"],
                            "before": {"status": "pending"},
                            "after": {"status": "escalated"},
                            "delivered_at": "2026-12-25T00:00:09Z"
                        }
                    ]
                }),
                (FOUNDRY_TOOL_SUBSCRIBE_CHANGES, Some("104")) => json!({
                    "next_cursor": "105",
                    "changes": [
                        {
                            "event_id": "chg-actionable-2",
                            "event_type": "order.updated",
                            "object_type": "Order",
                            "object_id": "ord-2",
                            "cursor": "105",
                            "priority": 90,
                            "changed_fields": ["status"],
                            "before": {"status": "pending"},
                            "after": {"status": "escalated"}
                        }
                    ]
                }),
                (FOUNDRY_TOOL_WATCH_MACHINERY_PROCESS, None | Some("")) => json!({
                    "next_cursor": "mach-20",
                    "transitions": [
                        {
                            "event_id": "mach-noise-low-priority",
                            "event_type": "machinery.step_changed",
                            "object_type": "MachineProcess",
                            "object_id": "proc-1",
                            "cursor": "mach-19",
                            "priority": 15,
                            "changed_fields": ["state"],
                            "before": {"state": "queued"},
                            "after": {"state": "running"}
                        },
                        {
                            "event_id": "mach-actionable-1",
                            "event_type": "machinery.step_changed",
                            "object_type": "MachineProcess",
                            "object_id": "proc-1",
                            "cursor": "mach-20",
                            "priority": 90,
                            "changed_fields": ["state"],
                            "before": {"state": "running"},
                            "after": {"state": "stalled"}
                        }
                    ]
                }),
                (FOUNDRY_TOOL_INBOUND_LISTENER_DELIVERIES, None | Some("")) => json!({
                    "next_cursor": "inb-5",
                    "deliveries": [
                        {
                            "delivery_id": "inb-actionable-1",
                            "event_type": "webhook.alert",
                            "object_type": "Incident",
                            "object_id": "inc-7",
                            "cursor": "inb-5",
                            "priority": 95,
                            "changed_fields": ["severity"],
                            "before": {"severity": "low"},
                            "after": {"severity": "critical"}
                        }
                    ]
                }),
                _ => json!({
                    "next_cursor": cursor.unwrap_or_default(),
                    "events": []
                }),
            };

            (
                StatusCode::OK,
                headers,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{
                            "type": "text",
                            "text": payload.to_string()
                        }]
                    }
                })),
            )
        }
        _ => (
            StatusCode::OK,
            headers,
            Json(json!({"jsonrpc": "2.0", "id": id, "result": {}})),
        ),
    }
}

async fn spawn_mock_foundry_stream_server() -> (
    String,
    Arc<MockFoundryStreamServerState>,
    tokio::task::JoinHandle<()>,
) {
    let mock_state = Arc::new(MockFoundryStreamServerState::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock foundry stream server");
    let addr = listener.local_addr().expect("local addr");
    let app = Router::new()
        .route("/mcp", post(mock_foundry_stream_mcp_handler))
        .with_state(mock_state.clone());
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/mcp"), mock_state, handle)
}

async fn register_test_foundry_stream_server(
    state: &AppState,
    endpoint_url: &str,
) -> McpServerRecord {
    let org = state
        .create_organization(
            CreateOrganization {
                name: "Wave2 Stream Org".to_string(),
                slug: format!("wave2-stream-org-{}", Uuid::new_v4().simple()),
            },
            None,
        )
        .await
        .expect("create org");
    let team = state
        .create_team(
            org.id,
            CreateTeam {
                name: "Wave2 Stream Team".to_string(),
                slug: format!("wave2-stream-team-{}", Uuid::new_v4().simple()),
            },
        )
        .await
        .expect("create team");
    state
        .create_mcp_server(
            team.id,
            CreateMcpServerRecord {
                name: format!("foundry-stream-{}", Uuid::new_v4().simple()),
                transport: "streamable_http".to_string(),
                tool_allowlist: vec![
                    FOUNDRY_TOOL_SUBSCRIBE_CHANGES.to_string(),
                    FOUNDRY_TOOL_WATCH_MACHINERY_PROCESS.to_string(),
                    FOUNDRY_TOOL_INBOUND_LISTENER_DELIVERIES.to_string(),
                ],
                config: json!({
                    "endpoint": endpoint_url,
                    "pinned_ontology": "MDNCompany"
                }),
            },
        )
        .await
        .expect("create foundry stream mcp server")
}

#[test]
fn wave2_a4_pre_llm_deterministic_triage_drops_noise_with_zero_llm_and_zero_budget() {
    let now = Utc::now();
    let policy = FoundryEventTriagePolicy {
        allowed_event_types: vec!["order.updated".to_string()],
        allowed_object_types: vec!["Order".to_string()],
        required_changed_fields: vec!["status".to_string()],
        required_state_transitions: vec![FoundryStateTransitionRule {
            field: "status".to_string(),
            from: Some("pending".to_string()),
            to: vec!["escalated".to_string(), "failed".to_string()],
        }],
        min_priority: Some(50),
        suppress_duplicates: true,
        suppress_unchanged_payload: true,
        cooldown_secs: Some(60),
        cooldown_bypass_min_priority: Some(95),
    };
    let mut triage_state = FoundryBridgeTriageState::default();

    // 1. Disallowed event_type -> DroppedAllowlist
    let ev_allowlist = NormalizedFoundryStreamEvent {
        event_id: "e-1".to_string(),
        event_type: "heartbeat".to_string(),
        object_type: Some("Order".to_string()),
        object_id: Some("ord-1".to_string()),
        cursor: Some("1".to_string()),
        priority: 80,
        changed_fields: vec!["status".to_string()],
        before: Some(json!({"status": "pending"})),
        after: Some(json!({"status": "escalated"})),
        payload: json!({}),
    };
    let out1 = evaluate_foundry_event_triage(&ev_allowlist, &policy, &mut triage_state, now);
    assert_eq!(out1.verdict, FoundryBridgeTriageVerdict::DroppedAllowlist);
    assert_eq!(out1.llm_calls_made, 0);
    assert_eq!(out1.budget_reservations_made, 0);

    // 2. Low priority -> DroppedPriority
    let ev_priority = NormalizedFoundryStreamEvent {
        event_id: "e-2".to_string(),
        event_type: "order.updated".to_string(),
        object_type: Some("Order".to_string()),
        object_id: Some("ord-1".to_string()),
        cursor: Some("2".to_string()),
        priority: 20,
        changed_fields: vec!["status".to_string()],
        before: Some(json!({"status": "pending"})),
        after: Some(json!({"status": "escalated"})),
        payload: json!({}),
    };
    let out2 = evaluate_foundry_event_triage(&ev_priority, &policy, &mut triage_state, now);
    assert_eq!(out2.verdict, FoundryBridgeTriageVerdict::DroppedPriority);

    // 3. Unchanged snapshot -> DroppedUnchanged
    let ev_unchanged = NormalizedFoundryStreamEvent {
        event_id: "e-3".to_string(),
        event_type: "order.updated".to_string(),
        object_type: Some("Order".to_string()),
        object_id: Some("ord-1".to_string()),
        cursor: Some("3".to_string()),
        priority: 80,
        changed_fields: vec!["status".to_string()],
        before: Some(json!({"status": "pending"})),
        after: Some(json!({"status": "pending"})),
        payload: json!({}),
    };
    let out3 = evaluate_foundry_event_triage(&ev_unchanged, &policy, &mut triage_state, now);
    assert_eq!(out3.verdict, FoundryBridgeTriageVerdict::DroppedUnchanged);

    // 4. Wrong state transition -> DroppedPredicate
    let ev_wrong_transition = NormalizedFoundryStreamEvent {
        event_id: "e-4".to_string(),
        event_type: "order.updated".to_string(),
        object_type: Some("Order".to_string()),
        object_id: Some("ord-1".to_string()),
        cursor: Some("4".to_string()),
        priority: 80,
        changed_fields: vec!["status".to_string()],
        before: Some(json!({"status": "pending"})),
        after: Some(json!({"status": "completed"})),
        payload: json!({}),
    };
    let out4 = evaluate_foundry_event_triage(&ev_wrong_transition, &policy, &mut triage_state, now);
    assert_eq!(out4.verdict, FoundryBridgeTriageVerdict::DroppedPredicate);

    // 5. Actionable event -> Dispatch
    let ev_good = NormalizedFoundryStreamEvent {
        event_id: "e-5".to_string(),
        event_type: "order.updated".to_string(),
        object_type: Some("Order".to_string()),
        object_id: Some("ord-1".to_string()),
        cursor: Some("5".to_string()),
        priority: 80,
        changed_fields: vec!["status".to_string()],
        before: Some(json!({"status": "pending"})),
        after: Some(json!({"status": "escalated"})),
        payload: json!({"note": "sla breach"}),
    };
    let out5 = evaluate_foundry_event_triage(&ev_good, &policy, &mut triage_state, now);
    assert_eq!(out5.verdict, FoundryBridgeTriageVerdict::Dispatch);

    // 6. Exact duplicate event_id -> DroppedDuplicate
    let out6 = evaluate_foundry_event_triage(&ev_good, &policy, &mut triage_state, now);
    assert_eq!(out6.verdict, FoundryBridgeTriageVerdict::DroppedDuplicate);

    // 7. New event_id with same canonical payload (only volatile timestamp differs) -> DroppedUnchanged
    let mut ev_same_canonical = ev_good.clone();
    ev_same_canonical.event_id = "e-7".to_string();
    ev_same_canonical.payload =
        json!({"note": "sla breach", "delivered_at": "2026-12-25T12:00:00Z"});
    let out7 = evaluate_foundry_event_triage(
        &ev_same_canonical,
        &policy,
        &mut triage_state,
        now + ChronoDuration::seconds(5),
    );
    assert_eq!(out7.verdict, FoundryBridgeTriageVerdict::DroppedUnchanged);

    // 8. Different payload within 60s cooldown -> DroppedCooldown
    let ev_cooldown = NormalizedFoundryStreamEvent {
        event_id: "e-8".to_string(),
        event_type: "order.updated".to_string(),
        object_type: Some("Order".to_string()),
        object_id: Some("ord-1".to_string()),
        cursor: Some("8".to_string()),
        priority: 80,
        changed_fields: vec!["status".to_string()],
        before: Some(json!({"status": "pending"})),
        after: Some(json!({"status": "failed"})),
        payload: json!({"note": "different failure"}),
    };
    let out8 = evaluate_foundry_event_triage(
        &ev_cooldown,
        &policy,
        &mut triage_state,
        now + ChronoDuration::seconds(10),
    );
    assert_eq!(out8.verdict, FoundryBridgeTriageVerdict::DroppedCooldown);

    // 9. Critical priority >= 95 bypasses cooldown -> Dispatch
    let mut ev_bypass = ev_cooldown.clone();
    ev_bypass.event_id = "e-9".to_string();
    ev_bypass.priority = 99;
    let out9 = evaluate_foundry_event_triage(
        &ev_bypass,
        &policy,
        &mut triage_state,
        now + ChronoDuration::seconds(11),
    );
    assert_eq!(out9.verdict, FoundryBridgeTriageVerdict::Dispatch);
}

#[tokio::test]
async fn wave2_a4_foundry_bridge_native_ingestion_streams_cursor_and_degraded_hold() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_loopback = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let (endpoint_url, mock_state, server_handle) = spawn_mock_foundry_stream_server().await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo");
    let server = register_test_foundry_stream_server(&state, &endpoint_url).await;
    let agent = state
        .list_agents()
        .await
        .expect("list agents")
        .into_iter()
        .next()
        .expect("agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "wave2-a4-bridge-session".to_string(),
            message: None,
        })
        .await
        .expect("create session");
    let app = build_router(state.clone());

    // 1. subscribe_changes: 4 events fetched -> 3 noise dropped, 1 actionable dispatched, cursor advances to 104
    let ingest1: FoundryBridgeIngestResult = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/foundry/bridge/ingest")
            .header("x-mdn-agents-subject", "wave2-admin")
            .header("x-mdn-agents-roles", "admin")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "session_id": session.id,
                    "stream_kind": "subscribe_changes",
                    "stream_key": "sub-orders",
                    "triage_policy": {
                        "allowed_event_types": ["order.updated"],
                        "allowed_object_types": ["Order"],
                        "required_changed_fields": ["status"],
                        "min_priority": 50,
                        "suppress_duplicates": true,
                        "suppress_unchanged_payload": true
                    }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(ingest1.fetched_count, 4);
    assert_eq!(ingest1.dispatched_count, 1);
    assert_eq!(ingest1.dropped_count, 3);
    assert_eq!(ingest1.llm_calls_made, 0);
    assert_eq!(ingest1.budget_reservations_made, 0);
    assert_eq!(ingest1.cursor_after, "104");
    assert!(ingest1.cursor_advanced);
    assert_eq!(ingest1.dispatched_event_ids.len(), 1);

    // 2. Degraded read MUST NOT advance cursor!
    mock_state.degraded_mode.store(true, Ordering::Relaxed);
    let degraded: FoundryBridgeIngestResult = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/foundry/bridge/ingest")
            .header("x-mdn-agents-subject", "wave2-admin")
            .header("x-mdn-agents-roles", "admin")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "session_id": session.id,
                    "stream_kind": "subscribe_changes",
                    "stream_key": "sub-orders"
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert!(degraded.degraded_read);
    assert!(!degraded.cursor_advanced);
    assert_eq!(degraded.cursor_before, "104");
    assert_eq!(degraded.cursor_after, "104");
    assert_eq!(degraded.dispatched_count, 0);
    mock_state.degraded_mode.store(false, Ordering::Relaxed);

    // 3. Follow-up poll resumes cleanly from cursor "104" -> dispatches chg-actionable-2 and advances to "105"
    let ingest2: FoundryBridgeIngestResult = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/foundry/bridge/ingest")
            .header("x-mdn-agents-subject", "wave2-admin")
            .header("x-mdn-agents-roles", "admin")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "session_id": session.id,
                    "stream_kind": "subscribe_changes",
                    "stream_key": "sub-orders",
                    "triage_policy": {
                        "allowed_event_types": ["order.updated"],
                        "min_priority": 50
                    }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(ingest2.cursor_before, "104");
    assert_eq!(ingest2.cursor_after, "105");
    assert_eq!(ingest2.dispatched_count, 1);

    // 4. watch_machinery_process + InboundListeners native streams
    let mach: FoundryBridgeIngestResult = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/foundry/bridge/ingest")
            .header("x-mdn-agents-subject", "wave2-admin")
            .header("x-mdn-agents-roles", "admin")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "session_id": session.id,
                    "stream_kind": "watch_machinery_process",
                    "stream_key": "proc-1",
                    "triage_policy": { "min_priority": 50 }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(mach.dispatched_count, 1);
    assert_eq!(mach.dropped_count, 1);
    assert_eq!(mach.cursor_after, "mach-20");

    let inbound: FoundryBridgeIngestResult = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/foundry/bridge/ingest")
            .header("x-mdn-agents-subject", "wave2-admin")
            .header("x-mdn-agents-roles", "admin")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "session_id": session.id,
                    "stream_kind": "inbound_listeners",
                    "stream_key": "listener-alerts",
                    "triage_policy": { "min_priority": 50 }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(inbound.dispatched_count, 1);
    assert_eq!(inbound.cursor_after, "inb-5");

    // 5. Verify durable cursor list endpoint returns all 3 stream cursors
    let cursors: Vec<FoundryBridgeCursorRecord> = request_json(
        app.clone(),
        Request::builder()
            .method(Method::GET)
            .uri(format!(
                "/api/foundry/bridge/cursors?mcp_server_id={}",
                server.id
            ))
            .header("x-mdn-agents-subject", "wave2-admin")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(cursors.len(), 3);

    server_handle.abort();
}

#[tokio::test]
async fn wave2_a4_non_blocking_otlp_blackhole_and_readyz_vs_observability_privacy() {
    // Bind a TCP blackhole listener that accepts connections and deliberately stalls forever.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blackhole");
    let blackhole_addr = listener.local_addr().expect("blackhole addr");
    let blackhole_url = format!("http://{blackhole_addr}");
    let blackhole_handle = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((sock, _)) = listener.accept().await {
            sockets.push(sock);
        }
    });

    let exporter = Arc::new(
        HttpTelemetryExporter::with_options(
            4,
            Duration::from_millis(120),
            OtlpBackpressurePolicy::DropOldest,
        )
        .expect("exporter"),
    );
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.observability_config.otlp_endpoint = Some(blackhole_url.clone());
    state.telemetry_exporter = exporter.clone();
    state.seed_demo_agent().await.expect("seed demo");
    let agent = state
        .list_agents()
        .await
        .expect("list agents")
        .into_iter()
        .next()
        .expect("agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "otlp-blackhole-session".to_string(),
            message: None,
        })
        .await
        .expect("create session");
    let app = build_router(state.clone());

    // Fire 8 real HTTP event writes while OTLP points to a hung TCP blackhole.
    // Every request must complete promptly (< 500ms total!) with zero 90s blocking.
    let started = Instant::now();
    for idx in 0..8 {
        let _: Value = request_json(
            app.clone(),
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/sessions/{}/events", session.id))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "events": [{
                            "type": "user.message",
                            "payload": {"message": format!("ping-{idx}")}
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "HTTP requests must never stall on blackholed OTLP collector; elapsed={elapsed:?}"
    );

    assert!(exporter.wait_idle(Duration::from_secs(3)).await);

    // Authorized /api/observability exposes triage, OTLP drop/timeout, and bulkhead metrics
    let obs: ObservabilitySummary = request_json(
        app.clone(),
        Request::builder()
            .method(Method::GET)
            .uri("/api/observability")
            .header("x-mdn-agents-subject", "wave2-admin")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(obs.otlp_export["mode"], "async_bounded_queue");
    assert!(
        obs.otlp_export["timed_out_total"].as_u64().unwrap_or(0) >= 1,
        "expected OTLP timeout count >= 1: {}",
        obs.otlp_export
    );
    assert!(
        obs.otlp_export["dropped_queue_full_total"]
            .as_u64()
            .unwrap_or(0)
            >= 1,
        "expected OTLP bounded queue drop count >= 1: {}",
        obs.otlp_export
    );
    assert!(obs.foundry_bridge_triage.is_object());
    assert!(obs.worker_fairshare_bulkhead.is_object());

    // Unauthenticated /readyz must stay strictly aggregate-only: zero tenant IDs, zero OTLP URLs!
    let readyz_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("readyz response");
    assert_eq!(readyz_resp.status(), StatusCode::OK);
    let readyz_bytes = to_bytes(readyz_resp.into_body(), 1024 * 1024)
        .await
        .expect("readyz bytes");
    let readyz_text = String::from_utf8(readyz_bytes.to_vec()).expect("utf8");
    assert!(
        !readyz_text.contains(&state.tenant_id.to_string()),
        "/readyz must never leak tenant_id: {readyz_text}"
    );
    assert!(
        !readyz_text.contains(&blackhole_addr.to_string()),
        "/readyz must never leak OTLP endpoint URL: {readyz_text}"
    );

    blackhole_handle.abort();
}

#[tokio::test]
async fn wave2_a4_worker_scheduler_fair_share_and_bulkhead_noisy_neighbor_isolation() {
    struct FairShareTestWorker {
        pending: Mutex<VecDeque<Work>>,
        active_tenant_a: AtomicUsize,
        peak_tenant_a: AtomicUsize,
        completion_order: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl WorkerBackend for FairShareTestWorker {
        async fn discover(&self) -> anyhow::Result<VecDeque<Work>> {
            let mut guard = self.pending.lock().unwrap();
            Ok(std::mem::take(&mut *guard))
        }

        async fn run(&self, work: &Work) -> anyhow::Result<bool> {
            let tenant = work.tenant_id.as_deref().unwrap_or("unknown");
            if tenant == "tenant-a" {
                let current = self.active_tenant_a.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak_tenant_a.fetch_max(current, Ordering::SeqCst);
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
            if tenant == "tenant-a" {
                self.active_tenant_a.fetch_sub(1, Ordering::SeqCst);
            }
            self.completion_order
                .lock()
                .unwrap()
                .push(format!("{tenant}:{}", work.id));
            Ok(true)
        }
    }

    // Tenant A enqueues 20 jobs first; Tenant B enqueues 3 jobs after Tenant A.
    let mut queue = VecDeque::new();
    for i in 0..20 {
        queue.push_back(Work {
            id: format!("a-{i}"),
            session_id: Some(format!("sess-a-{i}")),
            tenant_id: Some("tenant-a".to_string()),
            agent_id: Some(format!("agent-a-{}", i % 3)),
            priority: 0,
            kind: WorkKind::Execution,
        });
    }
    for i in 0..3 {
        queue.push_back(Work {
            id: format!("b-{i}"),
            session_id: Some(format!("sess-b-{i}")),
            tenant_id: Some("tenant-b".to_string()),
            agent_id: Some("agent-b-0".to_string()),
            priority: 0,
            kind: WorkKind::Execution,
        });
    }

    let worker = FairShareTestWorker {
        pending: Mutex::new(queue),
        active_tenant_a: AtomicUsize::new(0),
        peak_tenant_a: AtomicUsize::new(0),
        completion_order: Mutex::new(Vec::new()),
    };

    let processed = run_worker_with_bulkhead(
        &worker,
        4,
        Duration::from_millis(10),
        0,
        true,
        SchedulerBulkheadCaps {
            max_in_flight_per_tenant: 2,
            max_in_flight_per_agent: 2,
        },
    )
    .await
    .expect("run worker");

    assert_eq!(processed, 23);
    assert!(
        worker.peak_tenant_a.load(Ordering::SeqCst) <= 2,
        "Tenant A must never exceed its bulkhead cap of 2; observed peak={}",
        worker.peak_tenant_a.load(Ordering::SeqCst)
    );

    let order = worker.completion_order.lock().unwrap();
    let tenant_b_positions: Vec<usize> = order
        .iter()
        .enumerate()
        .filter_map(|(idx, entry)| entry.starts_with("tenant-b:").then_some(idx))
        .collect();
    assert_eq!(tenant_b_positions.len(), 3);
    assert!(
        *tenant_b_positions.last().unwrap() < 10,
        "All 3 Tenant B jobs must finish promptly without starving behind Tenant A's 20 jobs; order={order:?}"
    );
}

#[test]
fn wave2_a4_order_fair_share_candidates_enforces_bulkhead_and_fair_order() {
    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    let agent_a = Uuid::new_v4();
    let agent_b = Uuid::new_v4();
    let t0 = Utc::now();

    let candidates = vec![
        FairShareJobCandidate {
            job_id: Uuid::new_v4(),
            tenant_id: tenant_a,
            agent_id: Some(agent_a),
            priority: 0,
            enqueued_at: t0 - ChronoDuration::seconds(10),
        },
        FairShareJobCandidate {
            job_id: Uuid::new_v4(),
            tenant_id: tenant_b,
            agent_id: Some(agent_b),
            priority: 0,
            enqueued_at: t0,
        },
    ];

    let mut tenant_active = HashMap::new();
    tenant_active.insert(tenant_a, 2);
    tenant_active.insert(tenant_b, 0);
    let ordered = order_fair_share_candidates(
        &candidates,
        &tenant_active,
        &HashMap::new(),
        &HashMap::new(),
        &HashMap::new(),
        WorkerBulkheadConfig {
            max_in_flight_per_tenant: 2,
            max_in_flight_per_agent: 2,
            global_max_in_flight: Some(4),
        },
    );
    assert_eq!(ordered.len(), 1);
    assert_eq!(ordered[0].tenant_id, tenant_b);
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_foundry_bridge_durable_cursor_force_rls_and_pre_llm_triage() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_loopback = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");

    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    // Verify FORCE ROW LEVEL SECURITY on foundry_bridge_cursors
    let (rls_enabled, rls_forced): (bool, bool) = sqlx::query_as(
        "SELECT relrowsecurity, relforcerowsecurity
         FROM pg_class
         WHERE relname = 'foundry_bridge_cursors'",
    )
    .fetch_one(&pool)
    .await
    .expect("pg_class lookup");
    assert!(
        rls_enabled && rls_forced,
        "foundry_bridge_cursors must have ENABLE + FORCE ROW LEVEL SECURITY"
    );

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, slug) in [
        (tenant_a, format!("wave2-a4-ta-{}", tenant_a.simple())),
        (tenant_b, format!("wave2-a4-tb-{}", tenant_b.simple())),
    ] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(&slug)
            .bind(&slug)
            .execute(&pool)
            .await
            .expect("insert tenant");
    }

    let make_pg_state = |tid: Uuid| {
        let mut st = test_state_with_worker(Arc::new(InlineExecutionWorker));
        st.store = StoreBackend::Postgres(pool.clone());
        st.execution_queue = ExecutionQueue::postgres(pool.clone(), tid);
        st.tenant_id = tid;
        st
    };

    let (endpoint_url, mock_state, server_handle) = spawn_mock_foundry_stream_server().await;
    let state_a = make_pg_state(tenant_a);
    let org = state_a
        .create_organization(
            CreateOrganization {
                name: "Wave2 Org".to_string(),
                slug: format!("wave2-org-{}", tenant_a.simple()),
            },
            None,
        )
        .await
        .expect("org");
    let team = state_a
        .create_team(
            org.id,
            CreateTeam {
                name: "Wave2 Team".to_string(),
                slug: format!("wave2-team-{}", tenant_a.simple()),
            },
        )
        .await
        .expect("team");
    let create_agent_input: CreateAgent = serde_json::from_value(json!({
        "name": "Wave2 Agent",
        "provider": "mock",
        "model": "mock-model",
        "system_prompt": "test"
    }))
    .expect("create agent input");
    let agent = state_a
        .create_agent(create_agent_input)
        .await
        .expect("agent");
    let session = state_a
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "PG17 Bridge Session".to_string(),
            message: None,
        })
        .await
        .expect("session");
    let mcp_server = state_a
        .create_mcp_server(
            team.id,
            CreateMcpServerRecord {
                name: format!("pg-foundry-{}", Uuid::new_v4().simple()),
                transport: "streamable_http".to_string(),
                tool_allowlist: vec![
                    FOUNDRY_TOOL_SUBSCRIBE_CHANGES.to_string(),
                    FOUNDRY_TOOL_WATCH_MACHINERY_PROCESS.to_string(),
                    FOUNDRY_TOOL_INBOUND_LISTENER_DELIVERIES.to_string(),
                ],
                config: json!({
                    "endpoint": endpoint_url,
                    "pinned_ontology": "MDNCompany"
                }),
            },
        )
        .await
        .expect("mcp server");

    let principal = Principal {
        subject_id: "wave2-admin".to_string(),
        tenant_id: tenant_a,
        roles: vec![Role::Admin],
    };

    // Ingest subscribe_changes on PG17 under tenant_a
    let res1 = ingest_foundry_bridge_events(
        &state_a,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: session.id,
            stream_kind: FoundryEventStreamKind::SubscribeChanges,
            stream_key: "sub-orders".to_string(),
            tool_name: None,
            initial_cursor: None,
            limit: Some(50),
            stream_params: None,
            triage_policy: FoundryEventTriagePolicy {
                allowed_event_types: vec!["order.updated".to_string()],
                allowed_object_types: vec!["Order".to_string()],
                required_changed_fields: vec!["status".to_string()],
                min_priority: Some(50),
                suppress_duplicates: true,
                suppress_unchanged_payload: true,
                ..Default::default()
            },
        },
    )
    .await
    .expect("pg17 subscribe_changes ingest");
    assert_eq!(res1.fetched_count, 4);
    assert_eq!(res1.dispatched_count, 1);
    assert_eq!(res1.dropped_count, 3);
    assert_eq!(res1.cursor_after, "104");
    assert_eq!(res1.llm_calls_made, 0);
    assert_eq!(res1.budget_reservations_made, 0);

    // Prove ZERO budget reservations were created in PG17 during triage!
    let reservation_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM budget_reservations WHERE tenant_id = $1")
            .bind(tenant_a)
            .fetch_one(&pool)
            .await
            .expect("count budget_reservations");
    assert_eq!(
        reservation_count, 0,
        "pre-LLM triage must make 0 budget reservations"
    );

    // Degraded read must hold durable PG cursor at "104"
    mock_state.degraded_mode.store(true, Ordering::Relaxed);
    let res_degraded = ingest_foundry_bridge_events(
        &state_a,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: session.id,
            stream_kind: FoundryEventStreamKind::SubscribeChanges,
            stream_key: "sub-orders".to_string(),
            tool_name: None,
            initial_cursor: None,
            limit: Some(50),
            stream_params: None,
            triage_policy: FoundryEventTriagePolicy::default(),
        },
    )
    .await
    .expect("degraded read returns safe hold");
    assert!(res_degraded.degraded_read);
    assert!(!res_degraded.cursor_advanced);
    assert_eq!(res_degraded.cursor_after, "104");
    mock_state.degraded_mode.store(false, Ordering::Relaxed);

    // Simulate process restart with brand-new AppState connected to PG17
    let state_a_restarted = make_pg_state(tenant_a);
    let res2 = ingest_foundry_bridge_events(
        &state_a_restarted,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: session.id,
            stream_kind: FoundryEventStreamKind::SubscribeChanges,
            stream_key: "sub-orders".to_string(),
            tool_name: None,
            initial_cursor: None,
            limit: Some(50),
            stream_params: None,
            triage_policy: FoundryEventTriagePolicy {
                allowed_event_types: vec!["order.updated".to_string()],
                min_priority: Some(50),
                ..Default::default()
            },
        },
    )
    .await
    .expect("post-restart ingest");
    assert_eq!(res2.cursor_before, "104");
    assert_eq!(res2.cursor_after, "105");
    assert_eq!(res2.dispatched_count, 1);

    // Also ingest watch_machinery_process + InboundListeners on PG17
    let mach = ingest_foundry_bridge_events(
        &state_a_restarted,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: session.id,
            stream_kind: FoundryEventStreamKind::WatchMachineryProcess,
            stream_key: "proc-1".to_string(),
            tool_name: None,
            initial_cursor: None,
            limit: Some(50),
            stream_params: None,
            triage_policy: FoundryEventTriagePolicy {
                min_priority: Some(50),
                ..Default::default()
            },
        },
    )
    .await
    .expect("pg17 watch_machinery_process");
    assert_eq!(mach.dispatched_count, 1);
    assert_eq!(mach.dropped_count, 1);
    assert_eq!(mach.cursor_after, "mach-20");

    let inbound = ingest_foundry_bridge_events(
        &state_a_restarted,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: session.id,
            stream_kind: FoundryEventStreamKind::InboundListeners,
            stream_key: "listener-alerts".to_string(),
            tool_name: None,
            initial_cursor: None,
            limit: Some(50),
            stream_params: None,
            triage_policy: FoundryEventTriagePolicy {
                min_priority: Some(50),
                ..Default::default()
            },
        },
    )
    .await
    .expect("pg17 inbound_listeners");
    assert_eq!(inbound.dispatched_count, 1);
    assert_eq!(inbound.cursor_after, "inb-5");

    // Verify tenant B sees ZERO cursors from tenant A (tenant scoping + FORCE RLS)
    let state_b = make_pg_state(tenant_b);
    let tenant_b_cursors = state_b
        .list_foundry_bridge_cursors(&Default::default())
        .await
        .expect("tenant b cursors");
    assert!(
        tenant_b_cursors.is_empty(),
        "tenant B must never see tenant A's bridge cursors"
    );

    // Verify exact session events count: 4 dispatched events (2 subscribe_changes + 1 machinery + 1 inbound)
    let session_events = state_a_restarted
        .list_events(session.id)
        .await
        .expect("list session events");
    let dispatched_wake_count = session_events
        .iter()
        .filter(|e| {
            matches!(
                e.event_type.as_str(),
                "foundry.ontology_changes" | "foundry.machinery_replanned" | "foundry.bridge.event"
            )
        })
        .count();
    assert_eq!(dispatched_wake_count, 4);

    server_handle.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_fair_share_and_bulkhead_noisy_neighbor_isolation_concurrent_claims() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    let agent_a = Uuid::new_v4();
    let agent_b = Uuid::new_v4();

    for (tid, aid, label) in [(tenant_a, agent_a, "ta"), (tenant_b, agent_b, "tb")] {
        let slug = format!("wave2-fs-{label}-{}", tid.simple());
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(&slug)
            .bind(&slug)
            .execute(&pool)
            .await
            .expect("insert tenant");
        sqlx::query(
            "INSERT INTO agents (id, tenant_id, name, kind, provider, model, system_prompt, status)
             VALUES ($1, $2, $3, 'assistant', 'mock', 'mock-model', 'fairshare test', 'active')",
        )
        .bind(aid)
        .bind(tid)
        .bind(format!("agent-{label}"))
        .execute(&pool)
        .await
        .expect("insert agent");
    }

    // Helper to enqueue execution jobs with valid FK rows in PG17.
    let enqueue_jobs = |tid: Uuid, aid: Uuid, count: usize, base_offset_secs: i64| {
        let pool = pool.clone();
        async move {
            let mut job_ids = Vec::with_capacity(count);
            let base_time = Utc::now() - ChronoDuration::seconds(base_offset_secs);
            for idx in 0..count {
                let sid = Uuid::new_v4();
                let tcid = Uuid::new_v4();
                let apid = Uuid::new_v4();
                let jid = Uuid::new_v4();
                sqlx::query(
                    "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
                     VALUES ($1, $2, $3, $4, 'idle')",
                )
                .bind(sid)
                .bind(tid)
                .bind(aid)
                .bind(format!("fs-session-{idx}"))
                .execute(&pool)
                .await
                .expect("insert session");
                sqlx::query(
                    "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
                     VALUES ($1, $2, $3, 'shell.exec', '{}'::jsonb, 'low', 'approved')",
                )
                .bind(tcid)
                .bind(tid)
                .bind(sid)
                .execute(&pool)
                .await
                .expect("insert tool_call");
                sqlx::query(
                    "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
                     VALUES ($1, $2, $3, $4, 'shell.exec', 'low', 'fairshare test', 'approved')",
                )
                .bind(apid)
                .bind(tid)
                .bind(sid)
                .bind(tcid)
                .execute(&pool)
                .await
                .expect("insert approval");
                sqlx::query(
                    "INSERT INTO execution_jobs (id, tenant_id, session_id, approval_id, tool_call_id, tool_name, status, enqueued_at, max_attempts)
                     VALUES ($1, $2, $3, $4, $5, 'shell.exec', 'queued', $6, 3)",
                )
                .bind(jid)
                .bind(tid)
                .bind(sid)
                .bind(apid)
                .bind(tcid)
                .bind(base_time + ChronoDuration::milliseconds(idx as i64 * 10))
                .execute(&pool)
                .await
                .expect("insert execution_job");
                job_ids.push((jid, sid));
            }
            job_ids
        }
    };

    // Tenant A enqueues 20 jobs EARLIER (t - 100s); Tenant B enqueues 3 jobs LATER (t - 10s).
    let _jobs_a = enqueue_jobs(tenant_a, agent_a, 20, 100).await;
    let _jobs_b = enqueue_jobs(tenant_b, agent_b, 3, 10).await;

    let config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 2,
        max_in_flight_per_agent: 2,
        global_max_in_flight: Some(4),
    };
    let tenants = vec![tenant_a, tenant_b];

    // Wave 1: 6 concurrent workers race to claim from a global pool of 4 with per-tenant cap 2!
    let mut handles = Vec::new();
    for worker_idx in 0..6 {
        let pool_clone = pool.clone();
        let tenants_clone = tenants.clone();
        handles.push(tokio::spawn(async move {
            claim_next_execution_job_fair_share(
                &pool_clone,
                &format!("pg-worker-{worker_idx}"),
                &tenants_clone,
                config,
            )
            .await
        }));
    }
    let mut wave1_claims = Vec::new();
    for handle in handles {
        if let Some(claimed) = handle.await.expect("join").expect("claim result") {
            wave1_claims.push(claimed);
        }
    }

    let wave1_a: Vec<_> = wave1_claims
        .iter()
        .filter(|(tid, _)| *tid == tenant_a)
        .collect();
    let wave1_b: Vec<_> = wave1_claims
        .iter()
        .filter(|(tid, _)| *tid == tenant_b)
        .collect();
    assert_eq!(
        wave1_claims.len(),
        4,
        "global pool cap of 4 must admit exactly 4 in-flight jobs"
    );
    assert_eq!(
        wave1_a.len(),
        2,
        "Tenant A must NEVER exceed its bulkhead cap of 2 under concurrent claims"
    );
    assert_eq!(
        wave1_b.len(),
        2,
        "Tenant B must immediately receive 2 bulkhead slots without waiting behind Tenant A's 20 jobs"
    );

    // Complete Tenant B's first 2 jobs -> next claim must immediately pick Tenant B's 3rd job
    // because Tenant B now has 0 in-flight while Tenant A still has 2 in-flight!
    for &(_, job) in &wave1_b {
        sqlx::query(
            "UPDATE execution_jobs SET status = 'completed', completed_at = now(), lease_expires_at = NULL WHERE tenant_id = $1 AND id = $2",
        )
        .bind(tenant_b)
        .bind(job.id)
        .execute(&pool)
        .await
        .expect("complete tenant b job");
    }

    let next_claim = claim_next_execution_job_fair_share(&pool, "pg-worker-next", &tenants, config)
        .await
        .expect("claim next")
        .expect("must claim tenant b 3rd job");
    assert_eq!(
        next_claim.0, tenant_b,
        "Tenant B's 3rd job must be claimed immediately while Tenant A still has 18 jobs queued"
    );

    // Verify Tenant A still has 18 queued jobs (Tenant B finished all 3 without waiting for Tenant A!)
    let tenant_a_remaining_queued: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM execution_jobs WHERE tenant_id = $1 AND status = 'queued'",
    )
    .bind(tenant_a)
    .fetch_one(&pool)
    .await
    .expect("count tenant a remaining");
    assert_eq!(tenant_a_remaining_queued, 18);

    // Also verify session_loop_jobs fair-share + bulkhead claim atomically in PG17!
    for idx in 0..4 {
        let sid = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO sessions (id, tenant_id, agent_id, title, status) VALUES ($1, $2, $3, $4, 'idle')",
        )
        .bind(sid)
        .bind(tenant_a)
        .bind(agent_a)
        .bind(format!("loop-a-{idx}"))
        .execute(&pool)
        .await
        .expect("insert loop session a");
        sqlx::query(
            "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason) VALUES ($1, $2, $3, 'queued', 'user.message')",
        )
        .bind(Uuid::new_v4())
        .bind(tenant_a)
        .bind(sid)
        .execute(&pool)
        .await
        .expect("insert loop job a");
    }
    let sid_b_loop = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO sessions (id, tenant_id, agent_id, title, status) VALUES ($1, $2, $3, 'loop-b-0', 'idle')",
    )
    .bind(sid_b_loop)
    .bind(tenant_b)
    .bind(agent_b)
    .execute(&pool)
    .await
    .expect("insert loop session b");
    sqlx::query(
        "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason) VALUES ($1, $2, $3, 'queued', 'user.message')",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_b)
    .bind(sid_b_loop)
    .execute(&pool)
    .await
    .expect("insert loop job b");

    let loop_config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 1,
        max_in_flight_per_agent: 1,
        global_max_in_flight: Some(2),
    };
    let loop_claim_1 =
        claim_next_session_loop_job_fair_share(&pool, "loop-w1", &tenants, loop_config)
            .await
            .expect("loop claim 1")
            .expect("some loop job 1");
    let loop_claim_2 =
        claim_next_session_loop_job_fair_share(&pool, "loop-w2", &tenants, loop_config)
            .await
            .expect("loop claim 2")
            .expect("some loop job 2");
    assert_ne!(
        loop_claim_1.0, loop_claim_2.0,
        "Per-tenant bulkhead cap of 1 must give one slot to each tenant"
    );
    let loop_claim_3 =
        claim_next_session_loop_job_fair_share(&pool, "loop-w3", &tenants, loop_config)
            .await
            .expect("loop claim 3");
    assert!(
        loop_claim_3.is_none(),
        "Global cap of 2 must block 3rd claim cleanly"
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_non_blocking_otlp_blackhole_and_readyz_privacy() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-otlp-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blackhole");
    let blackhole_addr = listener.local_addr().expect("addr");
    let blackhole_url = format!("http://{blackhole_addr}");
    let blackhole = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = listener.accept().await {
            held.push(sock);
        }
    });

    let exporter = Arc::new(
        HttpTelemetryExporter::with_options(
            4,
            Duration::from_millis(120),
            OtlpBackpressurePolicy::DropOldest,
        )
        .expect("exporter"),
    );
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;
    state.observability_config.otlp_endpoint = Some(blackhole_url.clone());
    state.telemetry_exporter = exporter.clone();

    let create_agent_input: CreateAgent = serde_json::from_value(json!({
        "name": "OTLP PG Agent",
        "provider": "mock",
        "model": "mock-model",
        "system_prompt": "test"
    }))
    .expect("create agent input");
    let agent = state.create_agent(create_agent_input).await.expect("agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "PG OTLP Blackhole Session".to_string(),
            message: None,
        })
        .await
        .expect("session");
    let app = build_router(state.clone());

    let started = Instant::now();
    for idx in 0..6 {
        let _: Value = request_json(
            app.clone(),
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/sessions/{}/events", session.id))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "events": [{
                            "type": "user.message",
                            "payload": {"message": format!("pg-blackhole-{idx}")}
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "PG17 HTTP event writes must complete <500ms even with blackholed OTLP collector; took {elapsed:?}"
    );
    assert!(exporter.wait_idle(Duration::from_secs(3)).await);

    let obs: ObservabilitySummary = request_json(
        app.clone(),
        Request::builder()
            .method(Method::GET)
            .uri("/api/observability")
            .header("x-mdn-agents-subject", "wave2-admin")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(obs.otlp_export["mode"], "async_bounded_queue");
    assert!(obs.otlp_export["timed_out_total"].as_u64().unwrap_or(0) >= 1);
    assert!(obs.foundry_bridge_triage.is_object());
    assert!(obs.worker_fairshare_bulkhead.is_object());

    let readyz_resp = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("readyz");
    assert_eq!(readyz_resp.status(), StatusCode::OK);
    let readyz_bytes = to_bytes(readyz_resp.into_body(), 1024 * 1024)
        .await
        .expect("readyz bytes");
    let readyz_text = String::from_utf8(readyz_bytes.to_vec()).expect("utf8");
    assert!(!readyz_text.contains(&tenant_id.to_string()));
    assert!(!readyz_text.contains(&blackhole_addr.to_string()));

    blackhole.abort();
}
