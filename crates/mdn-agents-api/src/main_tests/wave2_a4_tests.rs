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
        FOUNDRY_TOOL_INBOUND_LISTENER_DELIVERIES, FOUNDRY_TOOL_LIST_CHANGE_SUBSCRIPTIONS,
        FoundryBridgeIngestResult, FoundryBridgeTriageState, FoundryBridgeTriageVerdict,
        FoundryEventStreamKind, FoundryEventTriagePolicy, FoundryStateTransitionRule,
        IngestFoundryBridgeEventsRequest, NormalizedFoundryStreamEvent,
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

const SUB: &str = "82a37536-53ba-4a02-b3ae-f4ed82562924";
const WATCH: &str = "db4a5a06-4b26-4f11-b003-df950533bda6";
const LISTENER: &str = "5faab760-25ec-4a01-9c34-1c1a13322d3c";

fn stream_cursor(key: &str, position: u64) -> String {
    let kind = match key {
        SUB => "subscribe_changes",
        WATCH => "watch_machinery_process",
        LISTENER => "inbound_listeners",
        _ => unreachable!(),
    };
    format!("v1:{kind}:{key}:{position}")
}

fn wake_entry(key: &str, position: u64, priority: u8) -> Value {
    let after = position.to_string();
    let through = (position + 1).to_string();
    let request_id = format!("subscription:{key}:{after}");
    let event_id = derive_foundry_wake_idempotency_key(
        Uuid::parse_str(key).unwrap(),
        &after,
        &through,
        &request_id,
    );
    let event = if key == SUB {
        "ontology_changes"
    } else {
        "machinery_replanned"
    };
    let mut payload = json!({
        "schema_version": "foundry_change_wake.v1", "source_system":"mdn-foundry",
        "event":event, "subscription":key, "request_id":request_id, "conversation_id":"orders",
        "commits":{"after":after, "through":through}, "summary":"Order changed"
    });
    if key == SUB {
        payload["types"] = json!(["Order"]);
        payload["links"] = json!([]);
    } else {
        payload["object"] = json!({"type":"MachineProcess", "id":"proc-1"});
        payload["release"] = json!("release-1");
    }
    let mut entry = json!({
        "eventId":event_id, "eventType":event, "cursor":stream_cursor(key,position),
        "payload":payload, "priority":priority,
    });
    if key == WATCH {
        entry["objectType"] = json!("MachineProcess");
        entry["objectId"] = json!("proc-1");
    }
    entry
}

#[test]
fn wave2_a4_wake_unicode_limits_match_foundry_without_truncating_ids() {
    let validate = |entry: &Value, kind| {
        validate_and_canonicalize_foundry_change_wake(
            kind,
            &entry["payload"],
            entry["eventId"].as_str(),
            None,
        )
    };
    let mut watch = wake_entry(WATCH, 19, 90);
    let machinery = FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE;
    watch["payload"]["conversation_id"] = json!("会".repeat(86));
    watch["payload"]["object"]["id"] = json!("订单🙂".repeat(50));
    let (_, stored) = validate(&watch, machinery).unwrap();
    assert_eq!(
        stored["conversation_id"],
        watch["payload"]["conversation_id"]
    );
    assert_eq!(stored["object"], watch["payload"]["object"]);
    watch["payload"]["object"]["id"] = json!("🙂".repeat(129));
    assert!(validate(&watch, machinery).is_err());

    let mut change = wake_entry(SUB, 42, 90);
    let transitions: Vec<_> = (0..14).map(|i| json!({
        "transition":"enter", "object":{"type":"Order","id":format!("{}{i:02}", "界".repeat(198))}
    })).collect();
    let summary = transitions
        .iter()
        .map(|t| format!("enter:Order/{}", t["object"]["id"].as_str().unwrap()))
        .collect::<Vec<_>>()
        .join(", ");
    assert!(summary.len() > 8192);
    change["payload"]["geofence_transitions"] = json!(transitions);
    change["payload"]["summary"] = json!(summary);
    let ontology = FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE;
    let (_, stored) = validate(&change, ontology).unwrap();
    assert_eq!(stored["summary"], summary);
    assert_eq!(
        stored["geofence_transitions"],
        change["payload"]["geofence_transitions"]
    );
    change["payload"]["summary"] = json!("🙂".repeat(4097));
    assert!(validate(&change, ontology).is_err());
}

#[derive(Default)]
struct MockFoundryStreamServerState {
    received_args: Mutex<Vec<(String, Value)>>,
    degraded_mode: AtomicBool,
    override_page: Mutex<Option<Value>>,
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
            mock.received_args
                .lock()
                .unwrap()
                .push((tool.to_string(), args.clone()));
            let page = &args["eventPage"];
            let cursor = page["cursor"].as_str().unwrap_or_default();
            let (kind, key, events) = match (tool, page["streamKind"].as_str(), cursor) {
                ("ontology_list_change_subscriptions", Some("subscribe_changes"), "") => (
                    "subscribe_changes",
                    SUB,
                    vec![
                        wake_entry(SUB, 101, 10),
                        wake_entry(SUB, 102, 20),
                        wake_entry(SUB, 103, 30),
                        wake_entry(SUB, 104, 80),
                    ],
                ),
                ("ontology_list_change_subscriptions", Some("subscribe_changes"), c)
                    if c == stream_cursor(SUB, 104) =>
                {
                    ("subscribe_changes", SUB, vec![wake_entry(SUB, 105, 90)])
                }
                ("ontology_list_change_subscriptions", Some("watch_machinery_process"), "") => (
                    "watch_machinery_process",
                    WATCH,
                    vec![wake_entry(WATCH, 19, 10), wake_entry(WATCH, 20, 90)],
                ),
                ("ontology_inbound_listener_deliveries", None, "") => (
                    "inbound_listeners",
                    LISTENER,
                    vec![json!({
                        "eventId":"inb-actionable-1","eventType":"inbound_delivery",
                        "cursor":stream_cursor(LISTENER,5),
                        "payload":{"listenerId":LISTENER,"deliveryId":"inb-actionable-1",
                                   "state":"enqueued","payloadDigest":"a".repeat(64),
                                   "indexTransactionId":null,"offset":"8",
                                   "receivedAt":"2026-01-01T00:00:00.000Z"}
                    })],
                ),
                _ => ("subscribe_changes", SUB, vec![]),
            };
            let next = events
                .last()
                .map(|e| e["cursor"].as_str().unwrap())
                .unwrap_or(cursor);
            let mut payload = json!({"schemaVersion":"foundry_event_page.v1","streamKind":kind,
                "streamKey":key,"events":events,"nextCursor":next,"hasMore":false});
            if mock.degraded_mode.load(Ordering::Relaxed) {
                payload["degraded"] = json!(true);
                payload["nextCursor"] = json!("bogus");
            }
            if let Some(custom) = mock.override_page.lock().unwrap().take() {
                payload = custom;
            }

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
                    FOUNDRY_TOOL_LIST_CHANGE_SUBSCRIPTIONS.to_string(),
                    FOUNDRY_TOOL_INBOUND_LISTENER_DELIVERIES.to_string(),
                ],
                config: json!({
                    "endpoint": endpoint_url,
                    "pinned_ontology": "MDNCompany", "pinned_organization_id":"mdn"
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
        payload_is_envelope: false,
        payload: json!({}),
    };
    let out1 = evaluate_foundry_event_triage(&ev_allowlist, &policy, &triage_state, now);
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
        payload_is_envelope: false,
        payload: json!({}),
    };
    let out2 = evaluate_foundry_event_triage(&ev_priority, &policy, &triage_state, now);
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
        payload_is_envelope: false,
        payload: json!({}),
    };
    let out3 = evaluate_foundry_event_triage(&ev_unchanged, &policy, &triage_state, now);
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
        payload_is_envelope: false,
        payload: json!({}),
    };
    let out4 = evaluate_foundry_event_triage(&ev_wrong_transition, &policy, &triage_state, now);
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
        payload_is_envelope: false,
        payload: json!({"note": "sla breach"}),
    };
    let out5 = evaluate_foundry_event_triage(&ev_good, &policy, &triage_state, now);
    assert_eq!(out5.verdict, FoundryBridgeTriageVerdict::Dispatch);
    triage_state.record_outcome(&out5, now);

    // 6. Exact duplicate event_id -> DroppedDuplicate
    let out6 = evaluate_foundry_event_triage(&ev_good, &policy, &triage_state, now);
    assert_eq!(out6.verdict, FoundryBridgeTriageVerdict::DroppedDuplicate);

    // 7. New event_id with same canonical payload (only volatile timestamp differs) -> DroppedUnchanged
    let mut ev_same_canonical = ev_good.clone();
    ev_same_canonical.event_id = "e-7".to_string();
    ev_same_canonical.payload_is_envelope = true;
    ev_same_canonical.payload =
        json!({"note": "sla breach", "delivered_at": "2026-12-25T12:00:00Z"});
    let out7 = evaluate_foundry_event_triage(
        &ev_same_canonical,
        &policy,
        &triage_state,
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
        payload_is_envelope: false,
        payload: json!({"note": "different failure"}),
    };
    let out8 = evaluate_foundry_event_triage(
        &ev_cooldown,
        &policy,
        &triage_state,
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
        &triage_state,
        now + ChronoDuration::seconds(11),
    );
    assert_eq!(out9.verdict, FoundryBridgeTriageVerdict::Dispatch);
}

#[tokio::test]
async fn wave2_a4_foundry_bridge_native_ingestion_streams_cursor_and_degraded_hold() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_wake = EnvVarGuard::set(FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV, "wave2-admin");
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

    let ingest_uri = "/api/foundry/bridge/ingest";
    let admin_headers = [
        ("x-mdn-agents-subject", "wave2-admin"),
        ("x-mdn-agents-roles", "admin"),
    ];
    let base = json!({"mcp_server_id":server.id,"session_id":session.id,"stream_kind":"subscribe_changes","stream_key":SUB});
    for (field, value) in [
        ("tool_name", json!("ontology_subscribe_changes")),
        ("tool_name", json!("watch_machinery_process")),
        ("stream_params", json!({"_organization":"other"})),
        ("stream_params", json!({"eventPage":{"cursor":"other"}})),
        ("stream_key", json!("bad-key")),
        ("initial_cursor", json!(stream_cursor(WATCH, 1))),
        (
            "triage_policy",
            json!({"required_changed_fields":["status"]}),
        ),
        (
            "triage_policy",
            json!({"required_state_transitions":[{"field":"status","to":["done"]}]}),
        ),
    ] {
        let mut body = base.clone();
        body[field] = value;
        let (status, _) = request_value(
            app.clone(),
            json_request_with_headers("POST", ingest_uri, body, &admin_headers),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            ingest_uri,
            json!({
                "mcp_server_id":server.id, "session_id":session.id,
                "stream_kind":"inbound_listeners", "stream_key":LISTENER,
                "triage_policy":{"allowed_object_types":["Order"]}
            }),
            &admin_headers,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            ingest_uri,
            base.clone(),
            &[
                ("x-mdn-agents-subject", "other-admin"),
                ("x-mdn-agents-roles", "admin"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(mock_state.received_args.lock().unwrap().is_empty());

    // A malformed tail must not permit even the valid first wake to be written.
    let mut wrong = wake_entry(SUB, 102, 90);
    wrong["payload"]["subscription"] = json!(WATCH);
    *mock_state.override_page.lock().unwrap() = Some(json!({
        "schemaVersion":"foundry_event_page.v1","streamKind":"subscribe_changes",
        "streamKey":SUB,"nextCursor":stream_cursor(SUB,102),"hasMore":false,
        "events":[wake_entry(SUB,101,90),wrong]
    }));
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers("POST", ingest_uri, base.clone(), &admin_headers),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(
        state
            .list_foundry_bridge_cursors(&Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .any(|e| is_foundry_change_wake_event(&e.event_type))
    );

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
                    "stream_key": SUB,
                    "triage_policy": {
                        "allowed_event_types": ["ontology_changes"],
                        "allowed_object_types": ["Order"],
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
    assert_eq!(ingest1.cursor_after, stream_cursor(SUB, 104));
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
                    "stream_key": SUB
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert!(degraded.degraded_read);
    assert!(!degraded.cursor_advanced);
    assert_eq!(degraded.cursor_before, stream_cursor(SUB, 104));
    assert_eq!(degraded.cursor_after, stream_cursor(SUB, 104));
    assert_eq!(degraded.dispatched_count, 0);
    mock_state.degraded_mode.store(false, Ordering::Relaxed);

    // The resumed poll reads only the next wake.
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
                    "stream_key": SUB,
                    "triage_policy": {
                        "allowed_event_types": ["ontology_changes"],
                        "min_priority": 50
                    }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(ingest2.cursor_before, stream_cursor(SUB, 104));
    assert_eq!(ingest2.cursor_after, stream_cursor(SUB, 105));
    assert_eq!(ingest2.dispatched_count, 1);

    // 4. A watch is bound to payload.object, including when the outer
    // projection omits the optional object fields.
    let mut watch = wake_entry(WATCH, 20, 90);
    watch.as_object_mut().unwrap().remove("objectType");
    watch.as_object_mut().unwrap().remove("objectId");
    watch["payload"]["object"]["id"] = json!("工单🙂".repeat(50));
    *mock_state.override_page.lock().unwrap() = Some(json!({
        "schemaVersion":"foundry_event_page.v1", "streamKind":"watch_machinery_process",
        "streamKey":WATCH,"events":[wake_entry(WATCH,19,10),watch],
        "nextCursor":stream_cursor(WATCH,20),"hasMore":false
    }));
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
                    "stream_key": WATCH,
                    "triage_policy": { "min_priority": 50, "allowed_object_types":["MachineProcess"] }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(mach.dispatched_count, 1);
    assert_eq!(mach.dropped_count, 1);
    assert_eq!(mach.cursor_after, stream_cursor(WATCH, 20));
    assert_eq!(
        mach.outcomes[1].entity_key,
        format!("MachineProcess:{}", "工单🙂".repeat(50))
    );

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
                    "stream_key": LISTENER,
                    "triage_policy": { "min_priority": 50 }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(inbound.dispatched_count, 1);
    assert_eq!(inbound.cursor_after, stream_cursor(LISTENER, 5));

    let empty: FoundryBridgeIngestResult = request_json(
        app.clone(),
        json_request_with_headers("POST", ingest_uri, base.clone(), &admin_headers),
    )
    .await;
    assert!(!empty.cursor_advanced);
    assert_eq!(empty.fetched_count, 0);
    assert_eq!(empty.cursor_after, stream_cursor(SUB, 105));
    let calls = mock_state.received_args.lock().unwrap().clone();
    assert_eq!(
        calls[1],
        (
            "ontology_list_change_subscriptions".into(),
            json!({
                "_ontology":"MDNCompany","_organization":"mdn",
                "eventPage":{"version":1,"streamKind":"subscribe_changes","subscriptionId":SUB,"limit":50}
            })
        )
    );
    assert_eq!(calls[2], calls[3]);
    assert_eq!(calls[3].1["eventPage"]["cursor"], stream_cursor(SUB, 104));
    assert_eq!(
        calls[4],
        (
            "ontology_list_change_subscriptions".into(),
            json!({
                "_ontology":"MDNCompany","_organization":"mdn",
                "eventPage":{"version":1,"streamKind":"watch_machinery_process","subscriptionId":WATCH,"limit":50}
            })
        )
    );
    assert_eq!(
        calls[5],
        (
            "ontology_inbound_listener_deliveries".into(),
            json!({
                "_ontology":"MDNCompany","_organization":"mdn",
                "eventPage":{"version":1},"listenerId":LISTENER,"limit":50
            })
        )
    );

    // Replaying via the push route returns the pulled wake and its existing audit.
    let change = wake_entry(SUB, 104, 80);
    let push_body = json!({"events":[{
        "type": "foundry.ontology_changes",
        "payload": change["payload"],
        "idempotency_key": change["eventId"],
    }]});
    let pushed: Vec<SessionEvent> = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            push_body,
            &admin_headers,
        ),
    )
    .await;
    assert_eq!(pushed[0].id, ingest1.dispatched_event_ids[0]);
    assert_eq!(pushed[0].payload["subscription"], SUB);
    assert_eq!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .unwrap()
            .iter()
            .filter(|a| a.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION
                && a.resource_id == Some(pushed[0].id))
            .count(),
        1
    );
    assert!(
        state
            .list_session_loop_jobs()
            .await
            .unwrap()
            .iter()
            .any(|job| job.session_id == session.id
                && job
                    .pending_event_seq_end
                    .is_some_and(|seq| seq >= pushed[0].seq))
    );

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

    // Simulate a lost cursor commit following a successful receipt append.
    // Retrying must repair the cursor but not count, broadcast or cool down again.
    let StoreBackend::Memory(inner) = &state.store else {
        unreachable!()
    };
    inner
        .write()
        .await
        .foundry_bridge_cursors
        .remove(&inbound.cursor_record.unwrap().id);
    let crate::store_events::SessionEventSubscription::Memory(mut notifications) =
        crate::store_events::subscribe_session_events(&state)
            .await
            .unwrap()
    else {
        unreachable!()
    };
    let retried: FoundryBridgeIngestResult = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            ingest_uri,
            json!({
                "mcp_server_id":server.id,"session_id":session.id,
                "stream_kind":"inbound_listeners","stream_key":LISTENER,
                "triage_policy":{"cooldown_secs":60},
            }),
            &admin_headers,
        ),
    )
    .await;
    assert_eq!(retried.cursor_after, stream_cursor(LISTENER, 5));
    assert_eq!(retried.dispatched_count, 0);
    assert_eq!(retried.triage_breakdown["dropped_duplicate"], 1);
    let retried_state = retried.cursor_record.unwrap().triage_state;
    assert_eq!(retried_state["entity_dispatch_order"], json!([]));
    assert_eq!(
        retried_state["recent_event_ids"],
        json!(["inb-actionable-1"])
    );
    while let Ok(event) = notifications.try_recv() {
        assert_ne!(event.id, inbound.dispatched_event_ids[0]);
    }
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
    let _allow_wake = EnvVarGuard::set(FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV, "wave2-admin");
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
                    FOUNDRY_TOOL_LIST_CHANGE_SUBSCRIPTIONS.to_string(),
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
        roles_from_credentials: false,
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
            stream_key: SUB.to_string(),
            tool_name: None,
            initial_cursor: None,
            limit: Some(50),
            stream_params: None,
            triage_policy: FoundryEventTriagePolicy {
                allowed_event_types: vec!["ontology_changes".to_string()],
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
    assert_eq!(res1.cursor_after, stream_cursor(SUB, 104));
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

    // Degraded read must hold the durable PG cursor.
    mock_state.degraded_mode.store(true, Ordering::Relaxed);
    let res_degraded = ingest_foundry_bridge_events(
        &state_a,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: session.id,
            stream_kind: FoundryEventStreamKind::SubscribeChanges,
            stream_key: SUB.to_string(),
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
    assert_eq!(res_degraded.cursor_after, stream_cursor(SUB, 104));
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
            stream_key: SUB.to_string(),
            tool_name: None,
            initial_cursor: None,
            limit: Some(50),
            stream_params: None,
            triage_policy: FoundryEventTriagePolicy {
                allowed_event_types: vec!["ontology_changes".to_string()],
                min_priority: Some(50),
                ..Default::default()
            },
        },
    )
    .await
    .expect("post-restart ingest");
    assert_eq!(res2.cursor_before, stream_cursor(SUB, 104));
    assert_eq!(res2.cursor_after, stream_cursor(SUB, 105));
    assert_eq!(res2.dispatched_count, 1);

    assert_eq!(
        res2.cursor_record.as_ref().unwrap().triage_state["entity_dispatch_order"],
        json!(["event:ontology_changes"]),
    );

    // A stale revision cannot revert the committed subscription cursor.
    let pg_stale = state_a_restarted
        .upsert_foundry_bridge_cursor(
            crate::store_foundry_bridge_cursors::UpsertFoundryBridgeCursor {
                mcp_server_id: mcp_server.id,
                stream_kind: "subscribe_changes".to_string(),
                stream_key: SUB.to_string(),
                session_id: session.id,
                cursor_value: "102".to_string(),
                expected_revision: Some(1),
                last_event_id: Some("stale".to_string()),
                last_event_digest: Some("stale".to_string()),
                last_triage_verdict: Some("dispatch".to_string()),
                dispatched_delta: 1,
                dropped_delta: 0,
                last_accepted_at: Some(Utc::now()),
                last_polled_at: Some(Utc::now()),
                triage_state: json!({"stale": true}),
            },
        )
        .await
        .expect_err("PG17 stale cursor revision must return 409 Conflict");
    assert_eq!(pg_stale.status, StatusCode::CONFLICT);
    let pg_cursor_after = state_a_restarted
        .get_foundry_bridge_cursor(mcp_server.id, "subscribe_changes", SUB, session.id)
        .await
        .expect("read pg cursor")
        .expect("pg cursor exists");
    assert_eq!(pg_cursor_after.cursor_value, stream_cursor(SUB, 105));
    assert_eq!(pg_cursor_after.revision, 2);

    // Also ingest watch_machinery_process + InboundListeners on PG17
    let mach = ingest_foundry_bridge_events(
        &state_a_restarted,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: session.id,
            stream_kind: FoundryEventStreamKind::WatchMachineryProcess,
            stream_key: WATCH.to_string(),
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
    assert_eq!(mach.cursor_after, stream_cursor(WATCH, 20));

    let inbound = ingest_foundry_bridge_events(
        &state_a_restarted,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: session.id,
            stream_kind: FoundryEventStreamKind::InboundListeners,
            stream_key: LISTENER.to_string(),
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
    assert_eq!(inbound.cursor_after, stream_cursor(LISTENER, 5));

    // A wake posted first must become a replay on pull, even after an AppState restart.
    let push_session = state_a_restarted
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "PG17 Push before pull".to_string(),
            message: None,
        })
        .await
        .unwrap();
    let wake = wake_entry(WATCH, 19, 90);
    let (stored, replay) = append_incoming_session_event_with_idempotency(
        &state_a_restarted,
        push_session.id,
        IncomingSessionEvent {
            event_type: FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE.to_string(),
            payload: wake["payload"].clone(),
        },
        wake["eventId"].as_str(),
        None,
        Some(&principal),
    )
    .await
    .unwrap();
    assert!(!replay);
    // A replay must not keep a new change for this same entity on cooldown.
    *mock_state.override_page.lock().unwrap() = Some(json!({
        "schemaVersion":"foundry_event_page.v1", "streamKind":"watch_machinery_process",
        "streamKey":WATCH, "events":[wake,wake_entry(WATCH,20,90)],
        "nextCursor":stream_cursor(WATCH,20), "hasMore":false
    }));
    let state_after_push = make_pg_state(tenant_a);
    let replayed = ingest_foundry_bridge_events(
        &state_after_push,
        &principal,
        &mcp_server,
        IngestFoundryBridgeEventsRequest {
            mcp_server_id: mcp_server.id,
            session_id: push_session.id,
            stream_kind: FoundryEventStreamKind::WatchMachineryProcess,
            stream_key: WATCH.to_string(),
            tool_name: None,
            initial_cursor: None,
            limit: None,
            stream_params: None,
            triage_policy: FoundryEventTriagePolicy {
                min_priority: Some(50),
                cooldown_secs: Some(60),
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    assert_eq!(replayed.dispatched_count, 1);
    assert_eq!(
        replayed.outcomes[0].verdict,
        FoundryBridgeTriageVerdict::DroppedDuplicate
    );
    assert_eq!(
        replayed.outcomes[1].verdict,
        FoundryBridgeTriageVerdict::Dispatch
    );
    assert_eq!(replayed.triage_breakdown["dropped_duplicate"], 1);
    assert_eq!(replayed.cursor_after, stream_cursor(WATCH, 20));
    let wakes: Vec<_> = state_after_push
        .list_events(push_session.id)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| is_foundry_change_wake_event(&e.event_type))
        .collect();
    assert_eq!(wakes.len(), 2);
    assert_eq!(wakes[0].id, stored.id);
    assert_eq!(wakes[1].id, replayed.dispatched_event_ids[0]);
    assert_eq!(wakes[1].payload["commits"]["after"], "20");
    assert_eq!(
        state_after_push
            .list_audit_logs(Some(push_session.id))
            .await
            .unwrap()
            .iter()
            .filter(|log| log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION
                && log.resource_id == Some(stored.id))
            .count(),
        1
    );
    assert!(
        state_after_push
            .list_session_loop_jobs()
            .await
            .unwrap()
            .iter()
            .any(|job| job.session_id == push_session.id
                && job
                    .pending_event_seq_end
                    .is_some_and(|seq| seq >= stored.seq))
    );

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

    let baseline_exec: i64 =
        sqlx::query_scalar("SELECT mandoforge_global_inflight_count('execution', NULL)")
            .fetch_one(&pool)
            .await
            .expect("baseline exec");
    let config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 2,
        max_in_flight_per_agent: 2,
        global_max_in_flight: Some((baseline_exec + 4) as usize),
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

    let baseline_loop: i64 =
        sqlx::query_scalar("SELECT mandoforge_global_inflight_count('session_loop', NULL)")
            .fetch_one(&pool)
            .await
            .expect("baseline loop");
    let loop_config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 1,
        max_in_flight_per_agent: 1,
        global_max_in_flight: Some((baseline_loop + 2) as usize),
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

    // Clean up our running jobs so subsequent tests see clean global slots.
    sqlx::query("UPDATE execution_jobs SET status = 'completed', lease_expires_at = NULL WHERE tenant_id = ANY($1) AND status = 'running'")
        .bind(&tenants)
        .execute(&pool)
        .await
        .expect("cleanup exec jobs");
    sqlx::query("UPDATE session_loop_jobs SET status = 'completed', lease_expires_at = NULL WHERE tenant_id = ANY($1) AND status = 'running'")
        .bind(&tenants)
        .execute(&pool)
        .await
        .expect("cleanup loop jobs");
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

#[tokio::test]
async fn wave2_a4_fix3_inbound_bridge_event_refreshes_and_populates_harness_context() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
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
            title: "fix3-inbound-bridge-harness".to_string(),
            message: None,
        })
        .await
        .expect("create session");

    // Bind an active root TaskGrant with a pinned initial ContextPacket (workflow step queued so refresh is allowed).
    let grant = super::provider_harness_tests::persisted_harness_task_grant(&state, &session).await;
    state
        .update_workflow_run_root_task_grant(grant.workflow_run_id, grant.id)
        .await
        .expect("bind root grant");
    super::provider_harness_tests::set_harness_workflow_step_status(&state, &grant, "queued").await;
    let initial_packet =
        crate::semantic_synthesis_runtime::generate_and_persist_context_packet(&state, session.id)
            .await
            .expect("initial context packet");
    state
        .update_task_grant_context_packet(grant.id, initial_packet.id)
        .await
        .expect("pin initial context packet");
    let initial_packet_id = Some(initial_packet.id);

    // Persist an actionable InboundListeners event (`foundry.bridge.event`).
    let bridge_event = state
        .append_event(
            "system",
            None,
            session.id,
            crate::foundry_event_ingestion::FOUNDRY_BRIDGE_INGESTED_EVENT_TYPE,
            json!({
                "source_system": "mdn-foundry",
                "stream_kind": "inbound_listeners",
                "stream_key": "listener-alerts",
                "external_event_id": "inb-ctx-1",
                "external_event_type": "webhook.alert",
                "object_type": "Incident",
                "object_id": "inc-42",
                "payload": {"severity": "critical", "summary": "database failover triggered"}
            }),
        )
        .await
        .expect("append foundry.bridge.event");

    // Build harness context for the pending window covering the inbound bridge event.
    let ctx = crate::session_loop_runtime::build_harness_context(
        &state,
        session.id,
        Some(bridge_event.seq),
        Some(bridge_event.seq),
    )
    .await
    .expect("refreshed harness context");

    assert!(
        ctx.recent_foundry_changes.iter().any(|entry| {
            entry["event_id"] == json!(bridge_event.id)
                && entry["event_type"] == "foundry.bridge.event"
                && entry["in_pending_window"] == true
                && entry["payload"]["external_event_id"] == "inb-ctx-1"
        }),
        "HarnessContext.recent_foundry_changes must include foundry.bridge.event: {:?}",
        ctx.recent_foundry_changes
    );
    assert!(
        ctx.context_packet_id.is_some(),
        "refreshed HarnessContext must carry a context_packet_id"
    );
    assert_ne!(
        ctx.context_packet_id, initial_packet_id,
        "foundry.bridge.event must trigger ContextPacket refresh"
    );
}

#[tokio::test]
async fn wave2_a4_fix5_stale_overlapping_bridge_ingestion_rejected_by_cas() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo");
    let server = register_test_foundry_stream_server(&state, "http://127.0.0.1:9/mcp").await;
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
            title: "fix5-cas-session".to_string(),
            message: None,
        })
        .await
        .expect("create session");

    // Initial insert with expected_revision = None succeeds and yields revision = 1.
    let initial = state
        .upsert_foundry_bridge_cursor(
            crate::store_foundry_bridge_cursors::UpsertFoundryBridgeCursor {
                mcp_server_id: server.id,
                stream_kind: "subscribe_changes".to_string(),
                stream_key: "sub-cas".to_string(),
                session_id: session.id,
                cursor_value: "100".to_string(),
                expected_revision: None,
                last_event_id: Some("e-100".to_string()),
                last_event_digest: Some("dig-100".to_string()),
                last_triage_verdict: Some("dispatch".to_string()),
                dispatched_delta: 1,
                dropped_delta: 0,
                last_accepted_at: Some(Utc::now()),
                last_polled_at: Some(Utc::now()),
                triage_state: json!({"recent_event_ids": ["e-100"]}),
            },
        )
        .await
        .expect("initial cursor insert");
    assert_eq!(initial.revision, 1);

    // Concurrent second initializer (expected_revision = None) must fail with 409 Conflict.
    let dup_init = state
        .upsert_foundry_bridge_cursor(
            crate::store_foundry_bridge_cursors::UpsertFoundryBridgeCursor {
                mcp_server_id: server.id,
                stream_kind: "subscribe_changes".to_string(),
                stream_key: "sub-cas".to_string(),
                session_id: session.id,
                cursor_value: "50".to_string(),
                expected_revision: None,
                last_event_id: Some("e-50".to_string()),
                last_event_digest: Some("dig-50".to_string()),
                last_triage_verdict: Some("dispatch".to_string()),
                dispatched_delta: 1,
                dropped_delta: 0,
                last_accepted_at: Some(Utc::now()),
                last_polled_at: Some(Utc::now()),
                triage_state: json!({"recent_event_ids": ["e-50"]}),
            },
        )
        .await
        .expect_err("duplicate initializer must conflict");
    assert_eq!(dup_init.status, StatusCode::CONFLICT);

    // Fast overlapping request advances cursor from 100 -> 250 (revision 1 -> 2).
    let fast = state
        .upsert_foundry_bridge_cursor(
            crate::store_foundry_bridge_cursors::UpsertFoundryBridgeCursor {
                mcp_server_id: server.id,
                stream_kind: "subscribe_changes".to_string(),
                stream_key: "sub-cas".to_string(),
                session_id: session.id,
                cursor_value: "250".to_string(),
                expected_revision: Some(1),
                last_event_id: Some("e-250".to_string()),
                last_event_digest: Some("dig-250".to_string()),
                last_triage_verdict: Some("dispatch".to_string()),
                dispatched_delta: 3,
                dropped_delta: 2,
                last_accepted_at: Some(Utc::now()),
                last_polled_at: Some(Utc::now()),
                triage_state: json!({"recent_event_ids": ["e-100", "e-250"]}),
            },
        )
        .await
        .expect("fast cursor advance");
    assert_eq!(fast.revision, 2);
    assert_eq!(fast.cursor_value, "250");

    // Slow stale overlapping request (expected_revision = Some(1)) MUST fail with 409
    // and NEVER revert cursor_value to "150" or overwrite newer triage_state!
    let stale = state
        .upsert_foundry_bridge_cursor(
            crate::store_foundry_bridge_cursors::UpsertFoundryBridgeCursor {
                mcp_server_id: server.id,
                stream_kind: "subscribe_changes".to_string(),
                stream_key: "sub-cas".to_string(),
                session_id: session.id,
                cursor_value: "150".to_string(),
                expected_revision: Some(1),
                last_event_id: Some("e-150".to_string()),
                last_event_digest: Some("dig-150".to_string()),
                last_triage_verdict: Some("dispatch".to_string()),
                dispatched_delta: 1,
                dropped_delta: 0,
                last_accepted_at: Some(Utc::now()),
                last_polled_at: Some(Utc::now()),
                triage_state: json!({"recent_event_ids": ["e-100", "e-150"]}),
            },
        )
        .await
        .expect_err("stale overlapping commit must be rejected");
    assert_eq!(stale.status, StatusCode::CONFLICT);

    let persisted = state
        .get_foundry_bridge_cursor(server.id, "subscribe_changes", "sub-cas", session.id)
        .await
        .expect("read cursor")
        .expect("cursor exists");
    assert_eq!(persisted.cursor_value, "250");
    assert_eq!(persisted.revision, 2);
    assert_eq!(persisted.dispatched_count, 4);
    assert_eq!(
        persisted.triage_state,
        json!({"recent_event_ids": ["e-100", "e-250"]})
    );
}

#[tokio::test]
async fn wave2_a4_fix6_worker_exit_drains_healthy_otlp_and_bounds_blackhole() {
    // Part A: Healthy OTLP collector receives all queued terminal telemetry before worker exits.
    let received_logs = Arc::new(AtomicUsize::new(0));
    let logs_counter = received_logs.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind healthy otlp");
    let addr = listener.local_addr().expect("addr");
    let app = Router::new()
        .route(
            "/v1/logs",
            post(move || {
                let c = logs_counter.clone();
                async move {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    c.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"accepted": true}))
                }
            }),
        )
        .route(
            "/v1/traces",
            post(|| async { Json(json!({"accepted": true})) }),
        )
        .route(
            "/v1/metrics",
            post(|| async { Json(json!({"accepted": true})) }),
        );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let config = ObservabilityConfig {
        service_name: "mdn-agents-worker-test".to_string(),
        otlp_endpoint: Some(format!("http://{addr}")),
        collector_health_endpoint: None,
        sample_ratio: 1.0,
    };
    let exporter = HttpTelemetryExporter::with_options(
        16,
        Duration::from_secs(2),
        OtlpBackpressurePolicy::DropOldest,
    )
    .expect("exporter");

    for idx in 0..3 {
        exporter
            .export_event(
                &config,
                TelemetryEvent {
                    name: format!("worker.job.completed.{idx}"),
                    attributes: json!({"status": "ok"}),
                },
            )
            .await
            .expect("enqueue");
    }
    let drained = crate::worker_daemon::drain_worker_telemetry_on_exit(
        &exporter,
        true,
        Duration::from_secs(2),
    )
    .await;
    assert!(
        drained,
        "healthy collector must drain cleanly on worker exit"
    );
    assert_eq!(received_logs.load(Ordering::SeqCst), 3);
    assert_eq!(exporter.metrics_snapshot().exported_total, 3);
    server.abort();

    // Part B: Hung TCP blackhole collector returns within bounded drain timeout without hanging.
    let bh_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blackhole");
    let bh_addr = bh_listener.local_addr().expect("bh addr");
    let bh_server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = bh_listener.accept().await {
            held.push(sock);
        }
    });
    let bh_config = ObservabilityConfig {
        service_name: "mdn-agents-worker-test".to_string(),
        otlp_endpoint: Some(format!("http://{bh_addr}")),
        collector_health_endpoint: None,
        sample_ratio: 1.0,
    };
    let bh_exporter = HttpTelemetryExporter::with_options(
        8,
        Duration::from_secs(2),
        OtlpBackpressurePolicy::DropOldest,
    )
    .expect("bh exporter");
    bh_exporter
        .export_event(
            &bh_config,
            TelemetryEvent {
                name: "worker.job.completed.hung".to_string(),
                attributes: json!({"status": "ok"}),
            },
        )
        .await
        .expect("enqueue");
    let started = Instant::now();
    let bh_drained = crate::worker_daemon::drain_worker_telemetry_on_exit(
        &bh_exporter,
        true,
        Duration::from_millis(150),
    )
    .await;
    let elapsed = started.elapsed();
    assert!(!bh_drained, "blackhole drain should time out cleanly");
    assert!(
        elapsed < Duration::from_millis(450),
        "worker exit drain must stay tightly bounded against blackhole; elapsed={elapsed:?}"
    );
    bh_server.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_fix1_scoped_worker_cannot_claim_out_of_scope_jobs() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-fix1-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = crate::worker_daemon::ProcessRole::Worker;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;

    let env_a_input: CreateEnvironment = serde_json::from_value(json!({
        "name": format!("env-a-{}", Uuid::new_v4().simple()),
        "worker_queue_binding": {"worker_pool": "pool-a"}
    }))
    .expect("env_a input");
    let env_a = state.create_environment(env_a_input).await.expect("env_a");
    let env_b_input: CreateEnvironment = serde_json::from_value(json!({
        "name": format!("env-b-{}", Uuid::new_v4().simple()),
        "worker_queue_binding": {"worker_pool": "pool-b"}
    }))
    .expect("env_b input");
    let env_b = state.create_environment(env_b_input).await.expect("env_b");

    let org = state
        .create_organization(
            CreateOrganization {
                name: "Fix1 Org".to_string(),
                slug: format!("fix1-org-{}", tenant_id.simple()),
            },
            None,
        )
        .await
        .expect("org");
    let team_visible = state
        .create_team(
            org.id,
            CreateTeam {
                name: "Team Visible".to_string(),
                slug: format!("team-vis-{}", tenant_id.simple()),
            },
        )
        .await
        .expect("team_visible");
    let team_hidden = state
        .create_team(
            org.id,
            CreateTeam {
                name: "Team Hidden".to_string(),
                slug: format!("team-hid-{}", tenant_id.simple()),
            },
        )
        .await
        .expect("team_hidden");

    // Grant non-admin worker subject access ONLY to team_visible!
    state
        .create_membership(
            org.id,
            CreateMembership {
                user_id: "scoped-worker-sub".to_string(),
                role: "worker".to_string(),
                team_id: Some(team_visible.id),
                project_id: None,
            },
        )
        .await
        .expect("worker membership");

    let agent_vis_id = Uuid::new_v4();
    let agent_hid_id = Uuid::new_v4();
    for (aid, team_id, name) in [
        (agent_vis_id, team_visible.id, "agent-vis"),
        (agent_hid_id, team_hidden.id, "agent-hid"),
    ] {
        sqlx::query(
            "INSERT INTO agents (id, tenant_id, team_id, name, kind, provider, model, system_prompt, status)
             VALUES ($1, $2, $3, $4, 'assistant', 'mock', 'mock-model', 'fix1', 'active')",
        )
        .bind(aid)
        .bind(tenant_id)
        .bind(team_id)
        .bind(name)
        .execute(&pool)
        .await
        .expect("insert agent");
    }

    // Create 3 sessions + queued execution_jobs + queued session_loop_jobs:
    // 1. hidden team + env_a (out of visibility scope!)
    // 2. visible team + env_b (out of env_a/pool-a scope!)
    // 3. visible team + env_a (in scope!)
    let mut created_exec_jobs = HashMap::new();
    let mut created_loop_jobs = HashMap::new();
    for (label, aid, env_id, offset_secs) in [
        ("hidden_env_a", agent_hid_id, env_a.id, 300_i64),
        ("visible_env_b", agent_vis_id, env_b.id, 200_i64),
        ("visible_env_a", agent_vis_id, env_a.id, 100_i64),
    ] {
        let sid = Uuid::new_v4();
        let tcid = Uuid::new_v4();
        let apid = Uuid::new_v4();
        let ejid = Uuid::new_v4();
        let ljid = Uuid::new_v4();
        let enq = Utc::now() - ChronoDuration::seconds(offset_secs);
        sqlx::query(
            "INSERT INTO sessions (id, tenant_id, agent_id, environment_id, title, status)
             VALUES ($1, $2, $3, $4, $5, 'idle')",
        )
        .bind(sid)
        .bind(tenant_id)
        .bind(aid)
        .bind(env_id)
        .bind(label)
        .execute(&pool)
        .await
        .expect("insert session");
        sqlx::query(
            "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
             VALUES ($1, $2, $3, 'shell.exec', '{}'::jsonb, 'low', 'approved')",
        )
        .bind(tcid)
        .bind(tenant_id)
        .bind(sid)
        .execute(&pool)
        .await
        .expect("insert tool_call");
        sqlx::query(
            "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
             VALUES ($1, $2, $3, $4, 'shell.exec', 'low', 'fix1', 'approved')",
        )
        .bind(apid)
        .bind(tenant_id)
        .bind(sid)
        .bind(tcid)
        .execute(&pool)
        .await
        .expect("insert approval");
        sqlx::query(
            "INSERT INTO execution_jobs (id, tenant_id, session_id, environment_id, approval_id, tool_call_id, tool_name, status, enqueued_at, max_attempts)
             VALUES ($1, $2, $3, $4, $5, $6, 'shell.exec', 'queued', $7, 3)",
        )
        .bind(ejid)
        .bind(tenant_id)
        .bind(sid)
        .bind(env_id)
        .bind(apid)
        .bind(tcid)
        .bind(enq)
        .execute(&pool)
        .await
        .expect("insert execution_job");
        sqlx::query(
            "INSERT INTO session_loop_jobs (id, tenant_id, session_id, environment_id, status, reason, enqueued_at)
             VALUES ($1, $2, $3, $4, 'queued', 'user.message', $5)",
        )
        .bind(ljid)
        .bind(tenant_id)
        .bind(sid)
        .bind(env_id)
        .bind(enq)
        .execute(&pool)
        .await
        .expect("insert session_loop_job");
        created_exec_jobs.insert(label, ejid);
        created_loop_jobs.insert(label, ljid);
    }

    let app = build_router(state.clone());

    // Scoped worker in pool-a claims execution job -> MUST skip older hidden_env_a and visible_env_b,
    // and claim ONLY visible_env_a!
    let claim_exec_1: Value = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/execution-jobs/claim-next")
            .header("x-mdn-agents-subject", "scoped-worker-sub")
            .header("x-mdn-agents-roles", "worker")
            .header("x-mdn-agents-worker-id", "worker-pool-a-1")
            .header("x-mdn-agents-worker-pool", "pool-a")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(claim_exec_1["claimed"], true);
    assert_eq!(
        claim_exec_1["job"]["id"],
        json!(created_exec_jobs["visible_env_a"])
    );

    // Second claim in pool-a MUST return claimed: false (never claiming hidden_env_a or visible_env_b!).
    let claim_exec_2: Value = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/execution-jobs/claim-next")
            .header("x-mdn-agents-subject", "scoped-worker-sub")
            .header("x-mdn-agents-roles", "worker")
            .header("x-mdn-agents-worker-id", "worker-pool-a-1")
            .header("x-mdn-agents-worker-pool", "pool-a")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(claim_exec_2["claimed"], false);

    // Verify out-of-scope jobs remained untouched ('queued') in Postgres!
    for label in ["hidden_env_a", "visible_env_b"] {
        let status: String = sqlx::query_scalar(
            "SELECT status FROM execution_jobs WHERE tenant_id = $1 AND id = $2",
        )
        .bind(tenant_id)
        .bind(created_exec_jobs[label])
        .fetch_one(&pool)
        .await
        .expect("check exec job status");
        assert_eq!(
            status, "queued",
            "out-of-scope execution job {label} must never be mutated"
        );
    }

    // Complete the claimed visible_env_a execution job before claiming its session_loop_job,
    // because SESSION_PENDING_ACTIONS_SQL blocks session loops while an execution_job is active.
    sqlx::query(
        "UPDATE execution_jobs SET status = 'completed', completed_at = now(), lease_expires_at = NULL WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(created_exec_jobs["visible_env_a"])
    .execute(&pool)
    .await
    .expect("complete visible_env_a exec job");

    // Same exact test for session_loop_jobs with explicit x-mdn-agents-environment-id = env_a!
    let claim_loop_1: Value = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/session-loop-jobs/claim-next")
            .header("x-mdn-agents-subject", "scoped-worker-sub")
            .header("x-mdn-agents-roles", "worker")
            .header("x-mdn-agents-worker-id", "worker-env-a-1")
            .header("x-mdn-agents-environment-id", env_a.id.to_string())
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(claim_loop_1["claimed"], true);
    assert_eq!(
        claim_loop_1["job"]["id"],
        json!(created_loop_jobs["visible_env_a"])
    );

    let claim_loop_2: Value = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/session-loop-jobs/claim-next")
            .header("x-mdn-agents-subject", "scoped-worker-sub")
            .header("x-mdn-agents-roles", "worker")
            .header("x-mdn-agents-worker-id", "worker-env-a-1")
            .header("x-mdn-agents-environment-id", env_a.id.to_string())
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(claim_loop_2["claimed"], false);

    for label in ["hidden_env_a", "visible_env_b"] {
        let status: String = sqlx::query_scalar(
            "SELECT status FROM session_loop_jobs WHERE tenant_id = $1 AND id = $2",
        )
        .bind(tenant_id)
        .bind(created_loop_jobs[label])
        .fetch_one(&pool)
        .await
        .expect("check loop job status");
        assert_eq!(
            status, "queued",
            "out-of-scope session loop job {label} must never be mutated"
        );
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_fix2_claim_next_then_http_run_same_worker_succeeds_other_worker_409() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-fix2-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = crate::worker_daemon::ProcessRole::Worker;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;

    let create_agent_input: CreateAgent = serde_json::from_value(json!({
        "name": "Fix2 Agent",
        "provider": "mock",
        "model": "mock-model",
        "system_prompt": "test"
    }))
    .expect("agent input");
    let agent = state.create_agent(create_agent_input).await.expect("agent");

    // 1. Execution job: claim-next -> other worker gets 409 -> same worker runs & completes with attempt_count == 1
    let exec_session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "fix2-exec-session".to_string(),
            message: None,
        })
        .await
        .expect("exec session");
    let tc_id = Uuid::new_v4();
    let ap_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
         VALUES ($1, $2, $3, 'file.write', '{\"path\":\"fix2-ok.txt\",\"content\":\"hello from fix2\"}'::jsonb, 'low', 'approved')",
    )
    .bind(tc_id)
    .bind(tenant_id)
    .bind(exec_session.id)
    .execute(&pool)
    .await
    .expect("insert tool call");
    sqlx::query(
        "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
         VALUES ($1, $2, $3, $4, 'file.write', 'low', 'fix2', 'approved')",
    )
    .bind(ap_id)
    .bind(tenant_id)
    .bind(exec_session.id)
    .bind(tc_id)
    .execute(&pool)
    .await
    .expect("insert approval");
    let exec_job = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: exec_session.id,
            environment_id: None,
            approval_id: ap_id,
            tool_call_id: tc_id,
            tool_name: "file.write".to_string(),
            max_attempts: Some(3),
        })
        .await
        .expect("enqueue exec job");

    let app = build_router(state.clone());

    let claimed_exec: Value = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/execution-jobs/claim-next")
            .header("x-mdn-agents-subject", "worker-owner")
            .header("x-mdn-agents-roles", "admin,worker")
            .header("x-mdn-agents-worker-id", "worker-owner")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(claimed_exec["claimed"], true);
    assert_eq!(claimed_exec["job"]["id"], json!(exec_job.id));
    assert_eq!(claimed_exec["job"]["attempt_count"], 1);

    // Different worker MUST get 409 Conflict!
    let other_exec_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/execution-jobs/{}/run", exec_job.id))
                .header("x-mdn-agents-subject", "worker-other")
                .header("x-mdn-agents-roles", "admin,worker")
                .header("x-mdn-agents-worker-id", "worker-other")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("other exec run");
    assert_eq!(other_exec_resp.status(), StatusCode::CONFLICT);

    // Same worker executes the already-claimed job cleanly with attempt_count == 1!
    let ran_exec: crate::execution_queue::ExecutionJob = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri(format!("/api/execution-jobs/{}/run", exec_job.id))
            .header("x-mdn-agents-subject", "worker-owner")
            .header("x-mdn-agents-roles", "admin,worker")
            .header("x-mdn-agents-worker-id", "worker-owner")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(ran_exec.id, exec_job.id);
    assert_eq!(ran_exec.attempt_count, 1);
    assert_eq!(
        ran_exec.status,
        ExecutionJobStatus::Completed,
        "claimed execution job must complete cleanly on attempt 1 (last_error={:?})",
        ran_exec.last_error
    );

    // 2. Session-loop job: claim-next -> other worker gets 409 -> same worker runs cleanly with attempt_count == 1
    let loop_session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "fix2-loop-session".to_string(),
            message: None,
        })
        .await
        .expect("loop session");
    let _msg_ev = state
        .append_event(
            "user",
            None,
            loop_session.id,
            "user.message",
            json!({"message": "hello from fix2"}),
        )
        .await
        .expect("append user.message");

    let claimed_loop: Value = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/session-loop-jobs/claim-next")
            .header("x-mdn-agents-subject", "worker-owner")
            .header("x-mdn-agents-roles", "admin,worker")
            .header("x-mdn-agents-worker-id", "worker-owner")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(claimed_loop["claimed"], true);
    let loop_job_id =
        Uuid::parse_str(claimed_loop["job"]["id"].as_str().expect("loop job id")).expect("uuid");
    assert_eq!(claimed_loop["job"]["attempt_count"], 1);

    let other_loop_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/session-loop-jobs/{loop_job_id}/run"))
                .header("x-mdn-agents-subject", "worker-other")
                .header("x-mdn-agents-roles", "admin,worker")
                .header("x-mdn-agents-worker-id", "worker-other")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("other loop run");
    assert_eq!(other_loop_resp.status(), StatusCode::CONFLICT);

    let ran_loop: SessionLoopJob = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri(format!("/api/session-loop-jobs/{loop_job_id}/run"))
            .header("x-mdn-agents-subject", "worker-owner")
            .header("x-mdn-agents-roles", "admin,worker")
            .header("x-mdn-agents-worker-id", "worker-owner")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(ran_loop.id, loop_job_id);
    assert_eq!(ran_loop.attempt_count, 1);
    assert_eq!(ran_loop.status, SessionLoopJobStatus::Completed);
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_fix4_global_max_in_flight_one_atomic_under_concurrent_claims() {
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

    for (tid, aid, label) in [(tenant_a, agent_a, "ga"), (tenant_b, agent_b, "gb")] {
        let slug = format!("wave2-fix4-{label}-{}", tid.simple());
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(&slug)
            .bind(&slug)
            .execute(&pool)
            .await
            .expect("insert tenant");
        sqlx::query(
            "INSERT INTO agents (id, tenant_id, name, kind, provider, model, system_prompt, status)
             VALUES ($1, $2, $3, 'assistant', 'mock', 'mock-model', 'fix4', 'active')",
        )
        .bind(aid)
        .bind(tid)
        .bind(format!("agent-{label}"))
        .execute(&pool)
        .await
        .expect("insert agent");
        for idx in 0..4 {
            let sid = Uuid::new_v4();
            let tcid = Uuid::new_v4();
            let apid = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO sessions (id, tenant_id, agent_id, title, status) VALUES ($1, $2, $3, $4, 'idle')",
            )
            .bind(sid)
            .bind(tid)
            .bind(aid)
            .bind(format!("fix4-sess-{label}-{idx}"))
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
                 VALUES ($1, $2, $3, $4, 'shell.exec', 'low', 'fix4', 'approved')",
            )
            .bind(apid)
            .bind(tid)
            .bind(sid)
            .bind(tcid)
            .execute(&pool)
            .await
            .expect("insert approval");
            sqlx::query(
                "INSERT INTO execution_jobs (id, tenant_id, session_id, approval_id, tool_call_id, tool_name, status, max_attempts)
                 VALUES ($1, $2, $3, $4, $5, 'shell.exec', 'queued', 3)",
            )
            .bind(Uuid::new_v4())
            .bind(tid)
            .bind(sid)
            .bind(apid)
            .bind(tcid)
            .execute(&pool)
            .await
            .expect("insert execution_job");
            let loop_sid = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO sessions (id, tenant_id, agent_id, title, status) VALUES ($1, $2, $3, $4, 'idle')",
            )
            .bind(loop_sid)
            .bind(tid)
            .bind(aid)
            .bind(format!("fix4-loop-sess-{label}-{idx}"))
            .execute(&pool)
            .await
            .expect("insert loop session");
            sqlx::query(
                "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason)
                 VALUES ($1, $2, $3, 'queued', 'user.message')",
            )
            .bind(Uuid::new_v4())
            .bind(tid)
            .bind(loop_sid)
            .execute(&pool)
            .await
            .expect("insert session_loop_job");
        }
    }

    // Compute current DB baseline (0 on a fresh DB) so adding +1 enforces a strict single-slot
    // global cap even when other tests share the same Postgres instance.
    let baseline_exec: i64 =
        sqlx::query_scalar("SELECT mandoforge_global_inflight_count('execution', NULL)")
            .fetch_one(&pool)
            .await
            .expect("baseline exec inflight");
    let baseline_loop: i64 =
        sqlx::query_scalar("SELECT mandoforge_global_inflight_count('session_loop', NULL)")
            .fetch_one(&pool)
            .await
            .expect("baseline loop inflight");
    let exec_config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 4,
        max_in_flight_per_agent: 4,
        global_max_in_flight: Some((baseline_exec + 1) as usize),
    };
    let loop_config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 4,
        max_in_flight_per_agent: 4,
        global_max_in_flight: Some((baseline_loop + 1) as usize),
    };
    let tenants = vec![tenant_a, tenant_b];

    // 8 concurrent execution-job claimers synchronized on a barrier -> AT MOST 1 may succeed!
    let exec_barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut exec_handles = Vec::new();
    for idx in 0..8 {
        let pool_c = pool.clone();
        let tenants_c = tenants.clone();
        let b = exec_barrier.clone();
        exec_handles.push(tokio::spawn(async move {
            b.wait().await;
            claim_next_execution_job_fair_share(
                &pool_c,
                &format!("fix4-exec-w-{idx}"),
                &tenants_c,
                exec_config,
            )
            .await
        }));
    }
    let mut exec_claimed_jobs = Vec::new();
    for h in exec_handles {
        if let Some((tid, job)) = h.await.expect("join").expect("claim") {
            exec_claimed_jobs.push((tid, job.id));
        }
    }
    assert_eq!(
        exec_claimed_jobs.len(),
        1,
        "concurrent claims under global_max_in_flight=baseline+1 must admit at most 1 execution job"
    );

    // 8 concurrent session-loop claimers synchronized on a barrier -> AT MOST 1 may succeed!
    let loop_barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut loop_handles = Vec::new();
    for idx in 0..8 {
        let pool_c = pool.clone();
        let tenants_c = tenants.clone();
        let b = loop_barrier.clone();
        loop_handles.push(tokio::spawn(async move {
            b.wait().await;
            claim_next_session_loop_job_fair_share(
                &pool_c,
                &format!("fix4-loop-w-{idx}"),
                &tenants_c,
                loop_config,
            )
            .await
        }));
    }
    let mut loop_claimed_jobs = Vec::new();
    for h in loop_handles {
        if let Some((tid, job)) = h.await.expect("join").expect("claim") {
            loop_claimed_jobs.push((tid, job.id));
        }
    }
    assert_eq!(
        loop_claimed_jobs.len(),
        1,
        "concurrent claims under global_max_in_flight=baseline+1 must admit at most 1 session-loop job"
    );

    // Clean up our claimed jobs so subsequent PG tests see clean global slots.
    for (tid, jid) in exec_claimed_jobs {
        sqlx::query("UPDATE execution_jobs SET status = 'completed', lease_expires_at = NULL WHERE tenant_id = $1 AND id = $2")
            .bind(tid)
            .bind(jid)
            .execute(&pool)
            .await
            .expect("cleanup exec job");
    }
    for (tid, jid) in loop_claimed_jobs {
        sqlx::query("UPDATE session_loop_jobs SET status = 'completed', lease_expires_at = NULL WHERE tenant_id = $1 AND id = $2")
            .bind(tid)
            .bind(jid)
            .execute(&pool)
            .await
            .expect("cleanup loop job");
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_r2_fix1_singleton_tenant_barrier_global_max_in_flight_one() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    // Verify worker_global_inflight_slots contains zero tenant_id columns.
    let tenant_cols: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.columns
         WHERE table_schema = 'public'
           AND table_name = 'worker_global_inflight_slots'
           AND column_name LIKE '%tenant%'",
    )
    .fetch_one(&pool)
    .await
    .expect("check slot columns");
    assert_eq!(
        tenant_cols, 0,
        "worker_global_inflight_slots must store zero tenant columns"
    );

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    let agent_a = Uuid::new_v4();
    let agent_b = Uuid::new_v4();

    for (tid, aid, label) in [(tenant_a, agent_a, "r2f1a"), (tenant_b, agent_b, "r2f1b")] {
        let slug = format!("wave2-{label}-{}", tid.simple());
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(&slug)
            .bind(&slug)
            .execute(&pool)
            .await
            .expect("insert tenant");
        sqlx::query(
            "INSERT INTO agents (id, tenant_id, name, kind, provider, model, system_prompt, tools)
             VALUES ($1, $2, $3, 'assistant', 'mock', 'mock-model', 'test', '[]'::jsonb)",
        )
        .bind(aid)
        .bind(tid)
        .bind(format!("Agent-{label}"))
        .execute(&pool)
        .await
        .expect("insert agent");

        for i in 0..4 {
            let sid = Uuid::new_v4();
            let tcid = Uuid::new_v4();
            let apid = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
                 VALUES ($1, $2, $3, $4, 'idle')",
            )
            .bind(sid)
            .bind(tid)
            .bind(aid)
            .bind(format!("r2f1-{label}-{i}"))
            .execute(&pool)
            .await
            .expect("insert session");
            sqlx::query(
                "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
                 VALUES ($1, $2, $3, 'file.write', '{\"path\":\"a.txt\",\"content\":\"ok\"}'::jsonb, 'low', 'approved')",
            )
            .bind(tcid)
            .bind(tid)
            .bind(sid)
            .execute(&pool)
            .await
            .expect("insert tool_call");
            sqlx::query(
                "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
                 VALUES ($1, $2, $3, $4, 'file.write', 'low', 'r2f1', 'approved')",
            )
            .bind(apid)
            .bind(tid)
            .bind(sid)
            .bind(tcid)
            .execute(&pool)
            .await
            .expect("insert approval");
            sqlx::query(
                "INSERT INTO execution_jobs (id, tenant_id, session_id, approval_id, tool_call_id, tool_name, status, priority)
                 VALUES ($1, $2, $3, $4, $5, 'file.write', 'queued', 0)",
            )
            .bind(Uuid::new_v4())
            .bind(tid)
            .bind(sid)
            .bind(apid)
            .bind(tcid)
            .execute(&pool)
            .await
            .expect("insert execution_job");

            // Create a separate clean session (without pending execution_job) for session_loop_jobs.
            let loop_sid = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
                 VALUES ($1, $2, $3, $4, 'idle')",
            )
            .bind(loop_sid)
            .bind(tid)
            .bind(aid)
            .bind(format!("r2f1-loop-{label}-{i}"))
            .execute(&pool)
            .await
            .expect("insert loop session");
            sqlx::query(
                "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason)
                 VALUES ($1, $2, $3, 'queued', 'user.message')",
            )
            .bind(Uuid::new_v4())
            .bind(tid)
            .bind(loop_sid)
            .execute(&pool)
            .await
            .expect("insert session_loop_job");
        }
    }

    let baseline_exec: i64 =
        sqlx::query_scalar("SELECT mandoforge_global_inflight_count('execution', NULL)")
            .fetch_one(&pool)
            .await
            .expect("baseline exec");
    let baseline_loop: i64 =
        sqlx::query_scalar("SELECT mandoforge_global_inflight_count('session_loop', NULL)")
            .fetch_one(&pool)
            .await
            .expect("baseline loop");
    let exec_config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 8,
        max_in_flight_per_agent: 8,
        global_max_in_flight: Some((baseline_exec + 1) as usize),
    };
    let loop_config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 8,
        max_in_flight_per_agent: 8,
        global_max_in_flight: Some((baseline_loop + 1) as usize),
    };

    // 8 concurrent barrier claimers alternating SINGLETON tenants &[tenant_a] / &[tenant_b]!
    let exec_barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut exec_handles = Vec::new();
    for idx in 0..8 {
        let pool_c = pool.clone();
        let singleton = if idx % 2 == 0 {
            vec![tenant_a]
        } else {
            vec![tenant_b]
        };
        let b = exec_barrier.clone();
        exec_handles.push(tokio::spawn(async move {
            b.wait().await;
            claim_next_execution_job_fair_share(
                &pool_c,
                &format!("r2f1-exec-w-{idx}"),
                &singleton,
                exec_config,
            )
            .await
        }));
    }
    let mut exec_claimed = Vec::new();
    for h in exec_handles {
        if let Some((tid, job)) = h.await.expect("join").expect("claim") {
            exec_claimed.push((tid, job.id));
        }
    }
    assert_eq!(
        exec_claimed.len(),
        1,
        "8 concurrent singleton-tenant barrier claimers must admit at most 1 execution job globally"
    );

    let loop_barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut loop_handles = Vec::new();
    for idx in 0..8 {
        let pool_c = pool.clone();
        let singleton = if idx % 2 == 0 {
            vec![tenant_a]
        } else {
            vec![tenant_b]
        };
        let b = loop_barrier.clone();
        loop_handles.push(tokio::spawn(async move {
            b.wait().await;
            claim_next_session_loop_job_fair_share(
                &pool_c,
                &format!("r2f1-loop-w-{idx}"),
                &singleton,
                loop_config,
            )
            .await
        }));
    }
    let mut loop_claimed = Vec::new();
    for h in loop_handles {
        if let Some((tid, job)) = h.await.expect("join").expect("claim") {
            loop_claimed.push((tid, job.id));
        }
    }
    assert_eq!(
        loop_claimed.len(),
        1,
        "8 concurrent singleton-tenant barrier claimers must admit at most 1 session-loop job globally"
    );

    // Clean up our claimed jobs.
    for (tid, jid) in exec_claimed {
        sqlx::query("UPDATE execution_jobs SET status = 'completed', lease_expires_at = NULL WHERE tenant_id = $1 AND id = $2")
            .bind(tid)
            .bind(jid)
            .execute(&pool)
            .await
            .expect("cleanup exec");
    }
    for (tid, jid) in loop_claimed {
        sqlx::query("UPDATE session_loop_jobs SET status = 'completed', lease_expires_at = NULL WHERE tenant_id = $1 AND id = $2")
            .bind(tid)
            .bind(jid)
            .execute(&pool)
            .await
            .expect("cleanup loop");
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_r2_fix2_direct_start_enforces_global_and_bulkhead_caps() {
    let _env_guard = env_lock().lock().expect("env lock");
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let baseline_exec: i64 =
        sqlx::query_scalar("SELECT mandoforge_global_inflight_count('execution', NULL)")
            .fetch_one(&pool)
            .await
            .expect("baseline exec");
    let exec_cap = (baseline_exec + 1).to_string();
    let _exec_global_cap = EnvVarGuard::set("MDN_AGENTS_WORKER_GLOBAL_MAX_IN_FLIGHT", &exec_cap);
    let _tenant_cap = EnvVarGuard::set("MDN_AGENTS_WORKER_MAX_IN_FLIGHT_PER_TENANT", "8");
    let _agent_cap = EnvVarGuard::set("MDN_AGENTS_WORKER_MAX_IN_FLIGHT_PER_AGENT", "8");

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "r2f2a"), (tenant_b, "r2f2b")] {
        let slug = format!("wave2-{label}-{}", tid.simple());
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(&slug)
            .bind(&slug)
            .execute(&pool)
            .await
            .expect("insert tenant");
    }

    let make_state = |tid: Uuid| {
        let mut s = test_state_with_worker(Arc::new(InlineExecutionWorker));
        s.store = StoreBackend::Postgres(pool.clone());
        s.execution_queue = ExecutionQueue::postgres(pool.clone(), tid);
        s.tenant_id = tid;
        s
    };
    let state_a = make_state(tenant_a);
    let state_b = make_state(tenant_b);

    let make_agent_input = || -> CreateAgent {
        serde_json::from_value(json!({
            "name": "R2Fix2 Agent",
            "provider": "mock",
            "model": "mock-model",
            "system_prompt": "test"
        }))
        .expect("agent input")
    };
    let agent_a = state_a
        .create_agent(make_agent_input())
        .await
        .expect("agent a");
    let agent_b = state_b
        .create_agent(make_agent_input())
        .await
        .expect("agent b");

    // Helper to enqueue a PG execution job in a tenant
    let enqueue_exec = |state: &AppState, tid: Uuid, aid: Uuid, name: &str| {
        let pool = pool.clone();
        let state = state.clone();
        let name = name.to_string();
        async move {
            let sess = state
                .create_session(CreateSession {
                    agent_id: aid,
                    environment_id: None,
                    title: name,
                    message: None,
                })
                .await
                .expect("session");
            let tc = Uuid::new_v4();
            let ap = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
                 VALUES ($1, $2, $3, 'file.write', '{\"path\":\"x.txt\",\"content\":\"1\"}'::jsonb, 'low', 'approved')",
            )
            .bind(tc)
            .bind(tid)
            .bind(sess.id)
            .execute(&pool)
            .await
            .expect("tc");
            sqlx::query(
                "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
                 VALUES ($1, $2, $3, $4, 'file.write', 'low', 'r2f2', 'approved')",
            )
            .bind(ap)
            .bind(tid)
            .bind(sess.id)
            .bind(tc)
            .execute(&pool)
            .await
            .expect("ap");
            state
                .execution_queue
                .enqueue(ExecutionJobRequest {
                    session_id: sess.id,
                    environment_id: None,
                    approval_id: ap,
                    tool_call_id: tc,
                    tool_name: "file.write".to_string(),
                    max_attempts: Some(3),
                })
                .await
                .expect("enqueue")
        }
    };

    let exec_a1 = enqueue_exec(&state_a, tenant_a, agent_a.id, "exec-a1").await;
    let exec_a2 = enqueue_exec(&state_a, tenant_a, agent_a.id, "exec-a2").await;
    let exec_b1 = enqueue_exec(&state_b, tenant_b, agent_b.id, "exec-b1").await;

    // Direct start of exec_a1 succeeds.
    let started_a1 = state_a
        .execution_queue
        .start(exec_a1.id, "direct-w1")
        .await
        .expect("direct start a1");
    assert_eq!(started_a1.status, ExecutionJobStatus::Running);

    // Direct start of exec_a2 (same tenant) is rejected by global cap!
    let err_a2 = state_a
        .execution_queue
        .start(exec_a2.id, "direct-w2")
        .await
        .expect_err("direct start a2 must be blocked by global cap");
    assert_eq!(err_a2.status, StatusCode::TOO_MANY_REQUESTS);

    // Direct start of exec_b1 (OTHER tenant!) is ALSO rejected by global cap!
    let err_b1 = state_b
        .execution_queue
        .start(exec_b1.id, "direct-w3")
        .await
        .expect_err("direct start b1 across tenant must be blocked by global cap");
    assert_eq!(err_b1.status, StatusCode::TOO_MANY_REQUESTS);

    // Once exec_a1 completes, direct start of exec_b1 succeeds cleanly!
    state_a
        .execution_queue
        .complete(exec_a1.id)
        .await
        .expect("complete a1");
    let started_b1 = state_b
        .execution_queue
        .start(exec_b1.id, "direct-w3")
        .await
        .expect("direct start b1 after release");
    assert_eq!(started_b1.status, ExecutionJobStatus::Running);
    state_b
        .execution_queue
        .complete(exec_b1.id)
        .await
        .expect("complete b1");

    // Same exact global cap enforcement on direct start_session_loop_job across tenants!
    drop(_exec_global_cap);
    let baseline_loop: i64 =
        sqlx::query_scalar("SELECT mandoforge_global_inflight_count('session_loop', NULL)")
            .fetch_one(&pool)
            .await
            .expect("baseline loop");
    let loop_cap = (baseline_loop + 1).to_string();
    let _loop_global_cap = EnvVarGuard::set("MDN_AGENTS_WORKER_GLOBAL_MAX_IN_FLIGHT", &loop_cap);
    let s_loop_a1 = state_a
        .create_session(CreateSession {
            agent_id: agent_a.id,
            environment_id: None,
            title: "loop-a1".to_string(),
            message: None,
        })
        .await
        .expect("loop sess a1");
    let s_loop_b1 = state_b
        .create_session(CreateSession {
            agent_id: agent_b.id,
            environment_id: None,
            title: "loop-b1".to_string(),
            message: None,
        })
        .await
        .expect("loop sess b1");
    let loop_a1_id = Uuid::new_v4();
    let loop_b1_id = Uuid::new_v4();
    for (jid, tid, sid) in [
        (loop_a1_id, tenant_a, s_loop_a1.id),
        (loop_b1_id, tenant_b, s_loop_b1.id),
    ] {
        sqlx::query(
            "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason)
             VALUES ($1, $2, $3, 'queued', 'user.message')",
        )
        .bind(jid)
        .bind(tid)
        .bind(sid)
        .execute(&pool)
        .await
        .expect("insert loop");
    }

    let started_la1 = state_a
        .start_session_loop_job(loop_a1_id, "loop-w1")
        .await
        .expect("direct start loop a1");
    assert_eq!(started_la1.status, SessionLoopJobStatus::Running);

    let err_lb1 = state_b
        .start_session_loop_job(loop_b1_id, "loop-w2")
        .await
        .expect_err("direct start loop b1 across tenant must be blocked by global cap");
    assert_eq!(err_lb1.status, StatusCode::TOO_MANY_REQUESTS);

    state_a
        .complete_session_loop_job(loop_a1_id, "loop-w1", started_la1.attempt_count)
        .await
        .expect("complete loop a1");
    let started_lb1 = state_b
        .start_session_loop_job(loop_b1_id, "loop-w2")
        .await
        .expect("direct start loop b1 after release");
    assert_eq!(started_lb1.status, SessionLoopJobStatus::Running);
    state_b
        .complete_session_loop_job(loop_b1_id, "loop-w2", started_lb1.attempt_count)
        .await
        .expect("complete loop b1");
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_r2_fix3_fairshare_session_loop_skips_pending_actions() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-r2f3-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");
    let agent_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO agents (id, tenant_id, name, kind, provider, model, system_prompt, tools)
         VALUES ($1, $2, 'Fix3 Agent', 'assistant', 'mock', 'mock-model', 'test', '[]'::jsonb)",
    )
    .bind(agent_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .expect("insert agent");

    // Session 1: pending approval (must be skipped by SESSION_PENDING_ACTIONS_SQL)
    let s_pending_approval = Uuid::new_v4();
    // Session 2: tool_call in waiting_approval (must be skipped)
    let s_pending_tool = Uuid::new_v4();
    // Session 3: queued execution_job (must be skipped)
    let s_pending_exec = Uuid::new_v4();
    // Session 4: clean eligible session (MUST be claimed)
    let s_clean = Uuid::new_v4();

    for (sid, title) in [
        (s_pending_approval, "pending-approval"),
        (s_pending_tool, "pending-tool"),
        (s_pending_exec, "pending-exec"),
        (s_clean, "clean-eligible"),
    ] {
        sqlx::query(
            "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
             VALUES ($1, $2, $3, $4, 'idle')",
        )
        .bind(sid)
        .bind(tenant_id)
        .bind(agent_id)
        .bind(title)
        .execute(&pool)
        .await
        .expect("insert session");
    }

    // Seed pending approval on Session 1
    let tc1 = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
         VALUES ($1, $2, $3, 'file.write', '{}'::jsonb, 'high', 'approved')",
    )
    .bind(tc1)
    .bind(tenant_id)
    .bind(s_pending_approval)
    .execute(&pool)
    .await
    .expect("tc1");
    sqlx::query(
        "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
         VALUES ($1, $2, $3, $4, 'file.write', 'high', 'awaiting human', 'pending')",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_id)
    .bind(s_pending_approval)
    .bind(tc1)
    .execute(&pool)
    .await
    .expect("pending approval");

    // Seed waiting_approval tool_call on Session 2
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
         VALUES ($1, $2, $3, 'shell.exec', '{}'::jsonb, 'high', 'waiting_approval')",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_id)
    .bind(s_pending_tool)
    .execute(&pool)
    .await
    .expect("waiting tool_call");

    // Seed queued execution_job on Session 3
    let tc3 = Uuid::new_v4();
    let ap3 = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
         VALUES ($1, $2, $3, 'file.write', '{}'::jsonb, 'low', 'approved')",
    )
    .bind(tc3)
    .bind(tenant_id)
    .bind(s_pending_exec)
    .execute(&pool)
    .await
    .expect("tc3");
    sqlx::query(
        "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
         VALUES ($1, $2, $3, $4, 'file.write', 'low', 'ok', 'approved')",
    )
    .bind(ap3)
    .bind(tenant_id)
    .bind(s_pending_exec)
    .bind(tc3)
    .execute(&pool)
    .await
    .expect("ap3");
    sqlx::query(
        "INSERT INTO execution_jobs (id, tenant_id, session_id, approval_id, tool_call_id, tool_name, status)
         VALUES ($1, $2, $3, $4, $5, 'file.write', 'queued')",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_id)
    .bind(s_pending_exec)
    .bind(ap3)
    .bind(tc3)
    .execute(&pool)
    .await
    .expect("queued exec job");

    // Enqueue session_loop_jobs with higher priority on the 3 ineligible sessions so
    // an unguarded claimer would pick them first!
    for (sid, prio) in [
        (s_pending_approval, 100),
        (s_pending_tool, 90),
        (s_pending_exec, 80),
        (s_clean, 0),
    ] {
        sqlx::query(
            "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason, priority)
             VALUES ($1, $2, $3, 'queued', 'user.message', $4)",
        )
        .bind(Uuid::new_v4())
        .bind(tenant_id)
        .bind(sid)
        .bind(prio)
        .execute(&pool)
        .await
        .expect("insert loop job");
    }

    let config = WorkerBulkheadConfig {
        max_in_flight_per_tenant: 8,
        max_in_flight_per_agent: 8,
        global_max_in_flight: None,
    };

    // First claim MUST skip sessions 1, 2, 3 and claim ONLY s_clean!
    let first = claim_next_session_loop_job_fair_share(&pool, "r2f3-w1", &[tenant_id], config)
        .await
        .expect("claim first")
        .expect("clean session must be claimed");
    assert_eq!(first.1.session_id, s_clean);

    // Second claim MUST return None — none of the pending-action sessions may be claimed!
    let second = claim_next_session_loop_job_fair_share(&pool, "r2f3-w2", &[tenant_id], config)
        .await
        .expect("claim second");
    assert!(
        second.is_none(),
        "sessions with pending approvals/tool_calls/execution_jobs must never be claimed: {second:?}"
    );

    // Cleanup our claimed job.
    sqlx::query("UPDATE session_loop_jobs SET status = 'completed', lease_expires_at = NULL WHERE tenant_id = $1 AND id = $2")
        .bind(tenant_id)
        .bind(first.1.id)
        .execute(&pool)
        .await
        .expect("cleanup loop job");
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_r2_fix4_concurrent_same_worker_http_run_single_runner_409() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-r2f4-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");

    // Start a delayed mock OpenAI-compatible provider so two concurrent session-loop /run
    // calls genuinely overlap in flight and we can assert provider call count == 1!
    let provider_calls = Arc::new(AtomicUsize::new(0));
    let provider_calls_srv = provider_calls.clone();
    let provider_app = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move || {
            let calls = provider_calls_srv.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(250)).await;
                axum::Json(json!({
                    "id": "chatcmpl-r2f4",
                    "object": "chat.completion",
                    "choices": [{
                        "index": 0,
                        "message": { "role": "assistant", "content": "exclusive-runner-ok" },
                        "finish_reason": "stop"
                    }],
                    "usage": { "prompt_tokens": 5, "completion_tokens": 4, "total_tokens": 9 }
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind provider");
    let provider_addr = listener.local_addr().expect("addr");
    let provider_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, provider_app).await;
    });

    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _api_key_guard = EnvVarGuard::set("MDN_AGENTS_TEST_R2F4_KEY", "test-key");
    let _allow_shell = EnvVarGuard::set("MDN_AGENTS_ALLOW_HOST_SHELL_EXEC", "1");
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = crate::worker_daemon::ProcessRole::Worker;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;

    state
        .create_provider(CreateProviderRecord {
            name: "r2f4-delayed-openai".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{provider_addr}")),
            default_model: Some("gpt-5.5-mini".into()),
            config: json!({"api_key_env": "MDN_AGENTS_TEST_R2F4_KEY"}),
        })
        .await
        .expect("create provider");

    let agent_input: CreateAgent = serde_json::from_value(json!({
        "name": "R2Fix4 Agent",
        "provider": "r2f4-delayed-openai",
        "model": "gpt-5.5-mini",
        "system_prompt": "test"
    }))
    .expect("agent input");
    let agent = state.create_agent(agent_input).await.expect("agent");
    let app = build_router(state.clone());

    // 1. Session-loop job: claim-next as worker-same, then fire 2 barrier-synchronized HTTP /run
    //    requests as the SAME worker -> exactly 1 succeeds (200) and 1 gets 409 Conflict!
    let loop_session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r2f4-loop".to_string(),
            message: None,
        })
        .await
        .expect("loop session");
    state
        .append_event(
            "user",
            None,
            loop_session.id,
            "user.message",
            json!({"message": "run once only"}),
        )
        .await
        .expect("append user.message");

    let claimed_loop: Value = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/session-loop-jobs/claim-next")
            .header("x-mdn-agents-subject", "worker-same")
            .header("x-mdn-agents-roles", "admin,worker")
            .header("x-mdn-agents-worker-id", "worker-same")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(claimed_loop["claimed"], true);
    let loop_job_id = claimed_loop["job"]["id"]
        .as_str()
        .expect("loop id")
        .to_string();

    let loop_barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut loop_tasks = Vec::new();
    for _ in 0..2 {
        let app_c = app.clone();
        let b = loop_barrier.clone();
        let uri = format!("/api/session-loop-jobs/{loop_job_id}/run");
        loop_tasks.push(tokio::spawn(async move {
            b.wait().await;
            let resp = app_c
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(uri)
                        .header("x-mdn-agents-subject", "worker-same")
                        .header("x-mdn-agents-roles", "admin,worker")
                        .header("x-mdn-agents-worker-id", "worker-same")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("loop run resp");
            resp.status()
        }));
    }
    let mut loop_statuses = Vec::new();
    for t in loop_tasks {
        loop_statuses.push(t.await.expect("join"));
    }
    assert_eq!(
        loop_statuses
            .iter()
            .filter(|&&s| s == StatusCode::OK)
            .count(),
        1,
        "exactly one overlapping same-worker session-loop /run must succeed: {loop_statuses:?}"
    );
    assert_eq!(
        loop_statuses
            .iter()
            .filter(|&&s| s == StatusCode::CONFLICT)
            .count(),
        1,
        "second overlapping same-worker session-loop /run must get 409 Conflict: {loop_statuses:?}"
    );
    assert_eq!(
        provider_calls.load(Ordering::SeqCst),
        1,
        "provider must be invoked exactly once across overlapping same-worker /run calls"
    );

    // 2. Execution job: claim-next as worker-same, then fire 2 barrier-synchronized HTTP /run
    //    requests as the SAME worker against a 250ms shell.exec -> exactly 1 succeeds (200)
    //    and 1 gets 409 Conflict!
    let exec_session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r2f4-exec".to_string(),
            message: None,
        })
        .await
        .expect("exec session");
    let tc_id = Uuid::new_v4();
    let ap_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
         VALUES ($1, $2, $3, 'shell.exec', '{\"command\":\"sleep 0.25 && echo r2f4-ok\"}'::jsonb, 'low', 'approved')",
    )
    .bind(tc_id)
    .bind(tenant_id)
    .bind(exec_session.id)
    .execute(&pool)
    .await
    .expect("insert tool_call");
    sqlx::query(
        "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
         VALUES ($1, $2, $3, $4, 'shell.exec', 'low', 'r2f4', 'approved')",
    )
    .bind(ap_id)
    .bind(tenant_id)
    .bind(exec_session.id)
    .bind(tc_id)
    .execute(&pool)
    .await
    .expect("insert approval");
    let exec_job = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: exec_session.id,
            environment_id: None,
            approval_id: ap_id,
            tool_call_id: tc_id,
            tool_name: "shell.exec".to_string(),
            max_attempts: Some(3),
        })
        .await
        .expect("enqueue exec");

    let claimed_exec: Value = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/execution-jobs/claim-next")
            .header("x-mdn-agents-subject", "worker-same")
            .header("x-mdn-agents-roles", "admin,worker")
            .header("x-mdn-agents-worker-id", "worker-same")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(claimed_exec["claimed"], true);
    assert_eq!(claimed_exec["job"]["id"], json!(exec_job.id));

    let exec_barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut exec_tasks = Vec::new();
    for _ in 0..2 {
        let app_c = app.clone();
        let b = exec_barrier.clone();
        let uri = format!("/api/execution-jobs/{}/run", exec_job.id);
        exec_tasks.push(tokio::spawn(async move {
            b.wait().await;
            let resp = app_c
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(uri)
                        .header("x-mdn-agents-subject", "worker-same")
                        .header("x-mdn-agents-roles", "admin,worker")
                        .header("x-mdn-agents-worker-id", "worker-same")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("exec run resp");
            resp.status()
        }));
    }
    let mut exec_statuses = Vec::new();
    for t in exec_tasks {
        exec_statuses.push(t.await.expect("join"));
    }
    assert_eq!(
        exec_statuses
            .iter()
            .filter(|&&s| s == StatusCode::OK)
            .count(),
        1,
        "exactly one overlapping same-worker execution /run must succeed: {exec_statuses:?}"
    );
    assert_eq!(
        exec_statuses
            .iter()
            .filter(|&&s| s == StatusCode::CONFLICT)
            .count(),
        1,
        "second overlapping same-worker execution /run must get 409 Conflict: {exec_statuses:?}"
    );

    provider_handle.abort();
}

#[tokio::test]
async fn wave2_a4_r2_fix5_otlp_drain_atomic_queue_and_in_flight_no_false_idle() {
    let delivered = Arc::new(AtomicUsize::new(0));
    let delivered_srv = delivered.clone();
    let app = axum::Router::new().route(
        "/v1/logs",
        axum::routing::post(move || {
            let d = delivered_srv.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(60)).await;
                d.fetch_add(1, Ordering::SeqCst);
                StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind delayed otlp collector");
    let addr = listener.local_addr().expect("addr");
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let exporter = HttpTelemetryExporter::with_options(
        32,
        Duration::from_millis(1_500),
        OtlpBackpressurePolicy::DropOldest,
    )
    .expect("exporter");
    let config = ObservabilityConfig {
        otlp_endpoint: Some(format!("http://{addr}")),
        collector_health_endpoint: None,
        service_name: "mdn-agents-r2f5-test".to_string(),
        sample_ratio: 1.0,
    };

    // Repeatedly enqueue a single event and IMMEDIATELY drain so wait_idle() races against
    // the exact pop_front() -> export window; with atomic (queue, in_flight) lock pairing,
    // flush_and_shutdown must NEVER return true before the delayed HTTP POST finishes!
    for iter in 1..=10 {
        exporter
            .export_event(
                &config,
                TelemetryEvent {
                    name: format!("r2f5.span.{iter}"),
                    attributes: json!({"iter": iter}),
                },
            )
            .await
            .expect("enqueue");
        let drained = exporter.flush_and_shutdown(Duration::from_secs(2)).await;
        assert!(drained, "iteration {iter} should drain cleanly");
        assert_eq!(
            delivered.load(Ordering::SeqCst),
            iter,
            "flush_and_shutdown must not report idle before in-flight HTTP delivery completes (iter {iter})"
        );
    }

    server_handle.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_r3_fix2_concurrent_direct_http_run_cas_loss_returns_409() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _api_key_guard = EnvVarGuard::set("MDN_AGENTS_TEST_R3F2_KEY", "test-key");
    let _allow_shell = EnvVarGuard::set("MDN_AGENTS_ALLOW_HOST_SHELL_EXEC", "1");
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-r3f2-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");

    let provider_calls = Arc::new(AtomicUsize::new(0));
    let provider_calls_srv = provider_calls.clone();
    let provider_app = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move || {
            let calls = provider_calls_srv.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(200)).await;
                axum::Json(json!({
                    "id": "chatcmpl-r3f2",
                    "object": "chat.completion",
                    "choices": [{
                        "index": 0,
                        "message": { "role": "assistant", "content": "direct-run-ok" },
                        "finish_reason": "stop"
                    }],
                    "usage": { "prompt_tokens": 5, "completion_tokens": 4, "total_tokens": 9 }
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind provider");
    let provider_addr = listener.local_addr().expect("addr");
    let provider_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, provider_app).await;
    });

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = crate::worker_daemon::ProcessRole::Worker;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;

    state
        .create_provider(CreateProviderRecord {
            name: "r3f2-delayed-openai".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{provider_addr}")),
            default_model: Some("gpt-5.5-mini".into()),
            config: json!({"api_key_env": "MDN_AGENTS_TEST_R3F2_KEY"}),
        })
        .await
        .expect("create provider");

    let agent_input: CreateAgent = serde_json::from_value(json!({
        "name": "R3Fix2 Agent",
        "provider": "r3f2-delayed-openai",
        "model": "gpt-5.5-mini",
        "system_prompt": "test"
    }))
    .expect("agent input");
    let agent = state.create_agent(agent_input).await.expect("agent");
    let app = build_router(state.clone());

    // 1. Direct concurrent HTTP /run on a QUEUED execution job (no claim-next!) -> exact [200, 409]!
    let exec_session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r3f2-exec".to_string(),
            message: None,
        })
        .await
        .expect("exec session");
    let tc_id = Uuid::new_v4();
    let ap_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
         VALUES ($1, $2, $3, 'shell.exec', '{\"command\":\"sleep 0.2 && echo r3f2-ok\"}'::jsonb, 'low', 'approved')",
    )
    .bind(tc_id)
    .bind(tenant_id)
    .bind(exec_session.id)
    .execute(&pool)
    .await
    .expect("insert tool_call");
    sqlx::query(
        "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
         VALUES ($1, $2, $3, $4, 'shell.exec', 'low', 'r3f2', 'approved')",
    )
    .bind(ap_id)
    .bind(tenant_id)
    .bind(exec_session.id)
    .bind(tc_id)
    .execute(&pool)
    .await
    .expect("insert approval");
    let exec_job = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: exec_session.id,
            environment_id: None,
            approval_id: ap_id,
            tool_call_id: tc_id,
            tool_name: "shell.exec".to_string(),
            max_attempts: Some(3),
        })
        .await
        .expect("enqueue exec");

    let exec_barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut exec_tasks = Vec::new();
    for idx in 0..2 {
        let app_c = app.clone();
        let b = exec_barrier.clone();
        let uri = format!("/api/execution-jobs/{}/run", exec_job.id);
        let wid = format!("r3f2-exec-w-{idx}");
        exec_tasks.push(tokio::spawn(async move {
            b.wait().await;
            app_c
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(uri)
                        .header("x-mdn-agents-subject", &wid)
                        .header("x-mdn-agents-roles", "admin,worker")
                        .header("x-mdn-agents-worker-id", &wid)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("exec run resp")
                .status()
        }));
    }
    let mut exec_statuses = Vec::new();
    for t in exec_tasks {
        exec_statuses.push(t.await.expect("join"));
    }
    assert_eq!(
        exec_statuses
            .iter()
            .filter(|&&s| s == StatusCode::OK)
            .count(),
        1,
        "exactly one direct concurrent execution /run must succeed: {exec_statuses:?}"
    );
    assert_eq!(
        exec_statuses
            .iter()
            .filter(|&&s| s == StatusCode::CONFLICT)
            .count(),
        1,
        "direct execution /run CAS loser must get 409 Conflict (not 404): {exec_statuses:?}"
    );

    // 2. Direct concurrent HTTP /run on a QUEUED session-loop job (no claim-next!) -> exact [200, 409]!
    let loop_session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r3f2-loop".to_string(),
            message: None,
        })
        .await
        .expect("loop session");
    state
        .append_event(
            "user",
            None,
            loop_session.id,
            "user.message",
            json!({"message": "direct run race"}),
        )
        .await
        .expect("append user.message");
    let loop_job_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM session_loop_jobs WHERE tenant_id = $1 AND session_id = $2 AND status = 'queued' LIMIT 1",
    )
    .bind(tenant_id)
    .bind(loop_session.id)
    .fetch_one(&pool)
    .await
    .expect("queued loop job");

    let loop_barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut loop_tasks = Vec::new();
    for idx in 0..2 {
        let app_c = app.clone();
        let b = loop_barrier.clone();
        let uri = format!("/api/session-loop-jobs/{loop_job_id}/run");
        let wid = format!("r3f2-loop-w-{idx}");
        loop_tasks.push(tokio::spawn(async move {
            b.wait().await;
            app_c
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(uri)
                        .header("x-mdn-agents-subject", &wid)
                        .header("x-mdn-agents-roles", "admin,worker")
                        .header("x-mdn-agents-worker-id", &wid)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("loop run resp")
                .status()
        }));
    }
    let mut loop_statuses = Vec::new();
    for t in loop_tasks {
        loop_statuses.push(t.await.expect("join"));
    }
    assert_eq!(
        loop_statuses
            .iter()
            .filter(|&&s| s == StatusCode::OK)
            .count(),
        1,
        "exactly one direct concurrent session-loop /run must succeed: {loop_statuses:?}"
    );
    assert_eq!(
        loop_statuses
            .iter()
            .filter(|&&s| s == StatusCode::CONFLICT)
            .count(),
        1,
        "direct session-loop /run CAS loser must get 409 Conflict (not 404): {loop_statuses:?}"
    );
    assert_eq!(
        provider_calls.load(Ordering::SeqCst),
        1,
        "provider must be invoked exactly once on direct concurrent session-loop /run"
    );

    // 3. Nonexistent job IDs must still return 404 Not Found.
    let missing_exec = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/execution-jobs/{}/run", Uuid::new_v4()))
                .header("x-mdn-agents-subject", "r3f2-missing")
                .header("x-mdn-agents-roles", "admin,worker")
                .header("x-mdn-agents-worker-id", "r3f2-missing")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("missing exec resp");
    assert_eq!(missing_exec.status(), StatusCode::NOT_FOUND);

    let missing_loop = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/session-loop-jobs/{}/run", Uuid::new_v4()))
                .header("x-mdn-agents-subject", "r3f2-missing")
                .header("x-mdn-agents-roles", "admin,worker")
                .header("x-mdn-agents-worker-id", "r3f2-missing")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("missing loop resp");
    assert_eq!(missing_loop.status(), StatusCode::NOT_FOUND);

    provider_handle.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_r3_fix1_direct_start_early_error_releases_runner_token_for_immediate_retry()
 {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-r3f1-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");

    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _api_key_guard = EnvVarGuard::set("MDN_AGENTS_TEST_R3F1_KEY", "test-key");
    let provider_app = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(|| async {
            axum::Json(json!({
                "id": "chatcmpl-r3f1",
                "object": "chat.completion",
                "choices": [{
                    "index": 0,
                    "message": { "role": "assistant", "content": "r3f1-retried-ok" },
                    "finish_reason": "stop"
                }],
                "usage": { "prompt_tokens": 5, "completion_tokens": 4, "total_tokens": 9 }
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind provider");
    let provider_addr = listener.local_addr().expect("addr");
    let provider_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, provider_app).await;
    });

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = crate::worker_daemon::ProcessRole::Worker;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;

    state
        .create_provider(CreateProviderRecord {
            name: "r3f1-openai".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{provider_addr}")),
            default_model: Some("gpt-5.5-mini".into()),
            config: json!({"api_key_env": "MDN_AGENTS_TEST_R3F1_KEY"}),
        })
        .await
        .expect("create provider");

    let agent_input: CreateAgent = serde_json::from_value(json!({
        "name": "R3Fix1 Agent",
        "provider": "r3f1-openai",
        "model": "gpt-5.5-mini",
        "system_prompt": "test"
    }))
    .expect("agent input");
    let agent = state.create_agent(agent_input).await.expect("agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r3f1-retry-session".to_string(),
            message: None,
        })
        .await
        .expect("session");
    state
        .append_event(
            "user",
            None,
            session.id,
            "user.message",
            json!({"message": "hello from r3f1"}),
        )
        .await
        .expect("append user.message");
    let loop_job_id: Uuid = sqlx::query_scalar(
        "SELECT id FROM session_loop_jobs WHERE tenant_id = $1 AND session_id = $2 AND status = 'queued' LIMIT 1",
    )
    .bind(tenant_id)
    .bind(session.id)
    .fetch_one(&pool)
    .await
    .expect("queued loop job");

    // Inject a transient DB fault on `session.loop.started` INSERT scoped ONLY to this session,
    // simulating an early HTTP 500 failure immediately after direct start acquires active_runner_token.
    let fn_name = format!("fail_r3f1_{}", session.id.simple());
    let trg_name = format!("trg_fail_r3f1_{}", session.id.simple());
    sqlx::query(&format!(
        "CREATE OR REPLACE FUNCTION {fn_name}() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.session_id = '{}' AND NEW.event_type = 'session.loop.started' THEN
                 RAISE EXCEPTION 'injected_session_loop_started_failure';
             END IF;
             RETURN NEW;
         END;
         $$;",
        session.id
    ))
    .execute(&pool)
    .await
    .expect("create fault trigger fn");
    sqlx::query(&format!(
        "CREATE TRIGGER {trg_name}
         BEFORE INSERT ON session_events
         FOR EACH ROW
         EXECUTE FUNCTION {fn_name}()"
    ))
    .execute(&pool)
    .await
    .expect("create fault trigger");

    let app = build_router(state.clone());

    // 1. Direct HTTP /run starts the queued job, then hits the injected failure -> HTTP 500!
    let failed_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/session-loop-jobs/{loop_job_id}/run"))
                .header("x-mdn-agents-subject", "worker-r3f1")
                .header("x-mdn-agents-roles", "admin,worker")
                .header("x-mdn-agents-worker-id", "worker-r3f1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("direct run resp");

    // Always clean up fault trigger immediately before assertions.
    sqlx::query(&format!(
        "DROP TRIGGER IF EXISTS {trg_name} ON session_events"
    ))
    .execute(&pool)
    .await
    .expect("drop fault trigger");
    sqlx::query(&format!("DROP FUNCTION IF EXISTS {fn_name}()"))
        .execute(&pool)
        .await
        .expect("drop fault fn");

    assert_eq!(
        failed_resp.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "injected session.loop.started failure must return HTTP 500"
    );

    // 2. Verify active_runner_token was released (NULL) even though status is still 'running'!
    let (status, worker_id, active_runner_token): (String, Option<String>, Option<Uuid>) =
        sqlx::query_as(
            "SELECT status, worker_id, active_runner_token
             FROM session_loop_jobs
             WHERE tenant_id = $1 AND id = $2",
        )
        .bind(tenant_id)
        .bind(loop_job_id)
        .fetch_one(&pool)
        .await
        .expect("inspect session_loop_job");
    assert_eq!(status, "running");
    assert_eq!(worker_id.as_deref(), Some("worker-r3f1"));
    assert!(
        active_runner_token.is_none(),
        "direct-start active_runner_token must be released on early error instead of staying stuck: {active_runner_token:?}"
    );

    // 3. Immediate retry by the same worker MUST succeed cleanly without waiting for lease expiry!
    let retried: SessionLoopJob = request_json(
        app.clone(),
        Request::builder()
            .method(Method::POST)
            .uri(format!("/api/session-loop-jobs/{loop_job_id}/run"))
            .header("x-mdn-agents-subject", "worker-r3f1")
            .header("x-mdn-agents-roles", "admin,worker")
            .header("x-mdn-agents-worker-id", "worker-r3f1")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(retried.id, loop_job_id);
    assert_eq!(retried.status, SessionLoopJobStatus::Completed);
    assert_eq!(retried.attempt_count, 1);
    provider_handle.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_r4_exhausted_failed_jobs_consistently_return_404_across_both_stores() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-r4-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = crate::worker_daemon::ProcessRole::Worker;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;

    let agent_input: CreateAgent = serde_json::from_value(json!({
        "name": "R4 Agent",
        "provider": "mock",
        "model": "mock-model",
        "system_prompt": "test"
    }))
    .expect("agent input");
    let agent = state.create_agent(agent_input).await.expect("agent");
    let app = build_router(state.clone());

    // 1. Hold the loop global admission lock until two direct HTTP /run calls wait, transition
    //    the queued session_loop_job to exhausted failed (3/3), commit -> exact [404, 404]!
    let s1 = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r4-loop-barrier".to_string(),
            message: None,
        })
        .await
        .expect("session 1");
    let loop_job_1 = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason, attempt_count, max_attempts)
         VALUES ($1, $2, $3, 'queued', 'user.message', 0, 3)",
    )
    .bind(loop_job_1)
    .bind(tenant_id)
    .bind(s1.id)
    .execute(&pool)
    .await
    .expect("insert loop job 1");

    let mut lock_tx = pool.begin().await.expect("begin lock tx");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('mdn-bulkhead:loop:global', 0))")
        .execute(&mut *lock_tx)
        .await
        .expect("hold loop global lock");

    let mut waiting_loop_tasks = Vec::new();
    for idx in 0..2 {
        let app_c = app.clone();
        let uri = format!("/api/session-loop-jobs/{loop_job_1}/run");
        let wid = format!("r4-loop-race-w-{idx}");
        waiting_loop_tasks.push(tokio::spawn(async move {
            app_c
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(uri)
                        .header("x-mdn-agents-subject", &wid)
                        .header("x-mdn-agents-roles", "admin,worker")
                        .header("x-mdn-agents-worker-id", &wid)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("loop race resp")
                .status()
        }));
    }
    // Give both HTTP /run tasks time to reach the global admission lock wait.
    tokio::time::sleep(Duration::from_millis(120)).await;
    sqlx::query(
        "UPDATE session_loop_jobs
         SET status = 'failed', attempt_count = 3, max_attempts = 3, completed_at = now(), lease_expires_at = NULL
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(loop_job_1)
    .execute(&mut *lock_tx)
    .await
    .expect("mark loop job 1 exhausted failed");
    lock_tx.commit().await.expect("release lock tx");

    let mut race_statuses = Vec::new();
    for t in waiting_loop_tasks {
        race_statuses.push(t.await.expect("join"));
    }
    assert_eq!(
        race_statuses,
        vec![StatusCode::NOT_FOUND, StatusCode::NOT_FOUND],
        "concurrent direct /run against exhausted failed session_loop_job must return [404, 404]: {race_statuses:?}"
    );

    // Repeated sequential HTTP /run calls against exhausted failed session_loop_job -> 404, 404!
    for attempt in 0..2 {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/session-loop-jobs/{loop_job_1}/run"))
                    .header("x-mdn-agents-subject", "r4-loop-seq")
                    .header("x-mdn-agents-roles", "admin,worker")
                    .header("x-mdn-agents-worker-id", "r4-loop-seq")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("seq loop resp");
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "sequential call {attempt} on exhausted failed session_loop_job must return 404"
        );
    }

    // 2. Expired running session_loop_job at 3/3 attempts -> consistent 404 on BOTH 1st and 2nd calls!
    let s2 = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r4-loop-expired".to_string(),
            message: None,
        })
        .await
        .expect("session 2");
    let loop_job_2 = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason, worker_id, lease_expires_at, attempt_count, max_attempts)
         VALUES ($1, $2, $3, 'running', 'user.message', 'old-worker', now() - interval '10 seconds', 3, 3)",
    )
    .bind(loop_job_2)
    .bind(tenant_id)
    .bind(s2.id)
    .execute(&pool)
    .await
    .expect("insert expired running loop job");

    for call in 1..=2 {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/session-loop-jobs/{loop_job_2}/run"))
                    .header("x-mdn-agents-subject", "r4-expired-w")
                    .header("x-mdn-agents-roles", "admin,worker")
                    .header("x-mdn-agents-worker-id", "r4-expired-w")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("expired loop resp");
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "call {call} on expired 3/3 running session_loop_job must consistently return 404 (never 409)"
        );
    }
    let final_status: String =
        sqlx::query_scalar("SELECT status FROM session_loop_jobs WHERE tenant_id = $1 AND id = $2")
            .bind(tenant_id)
            .bind(loop_job_2)
            .fetch_one(&pool)
            .await
            .expect("loop job 2 status");
    assert_eq!(final_status, "failed");

    // 3. Parity check on execution_jobs: already-exhausted failed (3/3) execution job returns
    //    [404, 404] concurrently and 404 repeatedly on direct HTTP /run!
    let s3 = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r4-exec-exhausted".to_string(),
            message: None,
        })
        .await
        .expect("session 3");
    let tc_id = Uuid::new_v4();
    let ap_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
         VALUES ($1, $2, $3, 'file.write', '{\"path\":\"r4.txt\",\"content\":\"x\"}'::jsonb, 'low', 'approved')",
    )
    .bind(tc_id)
    .bind(tenant_id)
    .bind(s3.id)
    .execute(&pool)
    .await
    .expect("insert tc");
    sqlx::query(
        "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
         VALUES ($1, $2, $3, $4, 'file.write', 'low', 'r4', 'approved')",
    )
    .bind(ap_id)
    .bind(tenant_id)
    .bind(s3.id)
    .bind(tc_id)
    .execute(&pool)
    .await
    .expect("insert ap");
    let exec_job = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: s3.id,
            environment_id: None,
            approval_id: ap_id,
            tool_call_id: tc_id,
            tool_name: "file.write".to_string(),
            max_attempts: Some(3),
        })
        .await
        .expect("enqueue exec");
    sqlx::query(
        "UPDATE execution_jobs
         SET status = 'failed', attempt_count = 3, max_attempts = 3, completed_at = now(), lease_expires_at = NULL
         WHERE tenant_id = $1 AND id = $2",
    )
    .bind(tenant_id)
    .bind(exec_job.id)
    .execute(&pool)
    .await
    .expect("mark exec exhausted failed");

    let exec_barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut exec_tasks = Vec::new();
    for idx in 0..2 {
        let app_c = app.clone();
        let b = exec_barrier.clone();
        let uri = format!("/api/execution-jobs/{}/run", exec_job.id);
        let wid = format!("r4-exec-w-{idx}");
        exec_tasks.push(tokio::spawn(async move {
            b.wait().await;
            app_c
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(uri)
                        .header("x-mdn-agents-subject", &wid)
                        .header("x-mdn-agents-roles", "admin,worker")
                        .header("x-mdn-agents-worker-id", &wid)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("exec exhausted resp")
                .status()
        }));
    }
    let mut exec_statuses = Vec::new();
    for t in exec_tasks {
        exec_statuses.push(t.await.expect("join"));
    }
    assert_eq!(
        exec_statuses,
        vec![StatusCode::NOT_FOUND, StatusCode::NOT_FOUND],
        "concurrent direct /run on exhausted failed execution_job must return [404, 404]: {exec_statuses:?}"
    );

    let seq_exec = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/execution-jobs/{}/run", exec_job.id))
                .header("x-mdn-agents-subject", "r4-exec-seq")
                .header("x-mdn-agents-roles", "admin,worker")
                .header("x-mdn-agents-worker-id", "r4-exec-seq")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("seq exec resp");
    assert_eq!(
        seq_exec.status(),
        StatusCode::NOT_FOUND,
        "repeated direct /run on exhausted failed execution_job must return 404"
    );
}

#[tokio::test]
async fn wave2_a4_r5_terminal_jobs_return_404_and_active_contention_returns_409_memory() {
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = crate::worker_daemon::ProcessRole::Worker;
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
            title: "r5-memory-terminal".to_string(),
            message: None,
        })
        .await
        .expect("session");
    let app = build_router(state.clone());

    // 1. Pre-existing terminal execution jobs (completed, failed, canceled, outcome_unknown)
    //    must return 404 on first and repeated POST /run calls in Memory store.
    for terminal_status in [
        ExecutionJobStatus::Completed,
        ExecutionJobStatus::Failed,
        ExecutionJobStatus::Canceled,
        ExecutionJobStatus::OutcomeUnknown,
    ] {
        let job = state
            .execution_queue
            .enqueue(ExecutionJobRequest {
                session_id: session.id,
                environment_id: None,
                approval_id: Uuid::new_v4(),
                tool_call_id: Uuid::new_v4(),
                tool_name: "file.write".to_string(),
                max_attempts: Some(3),
            })
            .await
            .expect("enqueue");
        match terminal_status {
            ExecutionJobStatus::Completed => {
                state
                    .execution_queue
                    .complete(job.id)
                    .await
                    .expect("complete");
            }
            ExecutionJobStatus::Failed => {
                state.execution_queue.fail(job.id).await.expect("fail");
            }
            ExecutionJobStatus::Canceled => {
                let started = state
                    .execution_queue
                    .start(job.id, "r5-mem-w")
                    .await
                    .expect("start");
                state.execution_queue.cancel(job.id).await.expect("cancel");
                let cleanup = state
                    .execution_queue
                    .begin_cancellation_cleanup(job.id, "r5-mem-w", started.claim_generation)
                    .await
                    .expect("cleanup");
                state
                    .execution_queue
                    .acknowledge_canceled(job.id, "r5-mem-w", cleanup.claim_generation)
                    .await
                    .expect("ack canceled");
            }
            ExecutionJobStatus::OutcomeUnknown => {
                let started = state
                    .execution_queue
                    .start(job.id, "r5-mem-w")
                    .await
                    .expect("start");
                let exec = state
                    .execution_queue
                    .begin_executing_started(job.id, "r5-mem-w", started.claim_generation)
                    .await
                    .expect("executing");
                state
                    .execution_queue
                    .mark_outcome_unknown_started(
                        job.id,
                        "r5-mem-w",
                        exec.claim_generation,
                        "unknown",
                    )
                    .await
                    .expect("outcome unknown");
            }
            _ => unreachable!(),
        }
        for call in 1..=2 {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/api/execution-jobs/{}/run", job.id))
                        .header("x-mdn-agents-subject", "r5-mem-worker")
                        .header("x-mdn-agents-roles", "admin,worker")
                        .header("x-mdn-agents-worker-id", "r5-mem-worker")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("resp");
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "Memory terminal execution job ({terminal_status:?}) call {call} must return 404"
            );
        }
    }

    // 2. Pre-existing terminal session-loop jobs (completed, failed) must return 404 on first
    //    and repeated POST /run calls in Memory store.
    for target_status in [
        SessionLoopJobStatus::Completed,
        SessionLoopJobStatus::Failed,
    ] {
        let loop_session = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: format!("r5-mem-loop-{target_status:?}"),
                message: None,
            })
            .await
            .expect("loop session");
        let loop_job = state
            .enqueue_session_loop_job(loop_session.id, None, "user.message")
            .await
            .expect("enqueue loop");
        let started = state
            .start_session_loop_job(loop_job.id, "r5-mem-w")
            .await
            .expect("start loop");
        match target_status {
            SessionLoopJobStatus::Completed => {
                state
                    .complete_session_loop_job(loop_job.id, "r5-mem-w", started.attempt_count)
                    .await
                    .expect("complete loop");
            }
            SessionLoopJobStatus::Failed => {
                state
                    .fail_session_loop_job(loop_job.id, "r5-mem-w", started.attempt_count, "boom")
                    .await
                    .expect("fail loop");
            }
            _ => unreachable!(),
        }
        for call in 1..=2 {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/api/session-loop-jobs/{}/run", loop_job.id))
                        .header("x-mdn-agents-subject", "r5-mem-worker")
                        .header("x-mdn-agents-roles", "admin,worker")
                        .header("x-mdn-agents-worker-id", "r5-mem-worker")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("resp");
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "Memory terminal session-loop job ({target_status:?}) call {call} must return 404"
            );
        }
    }

    // 3. Genuine active/running contention in Memory store still returns 409 Conflict.
    let active_exec = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: session.id,
            environment_id: None,
            approval_id: Uuid::new_v4(),
            tool_call_id: Uuid::new_v4(),
            tool_name: "file.write".to_string(),
            max_attempts: Some(3),
        })
        .await
        .expect("enqueue active exec");
    state
        .execution_queue
        .start_with_runner_token(active_exec.id, "owner-w", Uuid::new_v4())
        .await
        .expect("start active exec");
    let exec_err = state
        .execution_queue
        .start_with_runner_token(active_exec.id, "contender-w", Uuid::new_v4())
        .await
        .expect_err("active exec must conflict");
    assert_eq!(exec_err.status, StatusCode::CONFLICT);

    let active_loop_session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "r5-mem-active-loop".to_string(),
            message: None,
        })
        .await
        .expect("active loop session");
    let active_loop = state
        .enqueue_session_loop_job(active_loop_session.id, None, "user.message")
        .await
        .expect("enqueue active loop");
    state
        .start_session_loop_job_with_runner_token(active_loop.id, "owner-w", Uuid::new_v4())
        .await
        .expect("start active loop");
    let loop_err = state
        .start_session_loop_job_with_runner_token(active_loop.id, "contender-w", Uuid::new_v4())
        .await
        .expect_err("active loop must conflict");
    assert_eq!(loop_err.status, StatusCode::CONFLICT);
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave2_a4_r5_terminal_jobs_return_404_across_both_stores() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(&database_url)
        .await
        .expect("connect pg17");
    run_migrations(&pool).await.expect("run migrations");

    let tenant_id = Uuid::new_v4();
    let slug = format!("wave2-r5-{}", tenant_id.simple());
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind(&slug)
        .bind(&slug)
        .execute(&pool)
        .await
        .expect("insert tenant");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = crate::worker_daemon::ProcessRole::Worker;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;

    let agent_input: CreateAgent = serde_json::from_value(json!({
        "name": "R5 Agent",
        "provider": "mock",
        "model": "mock-model",
        "system_prompt": "test"
    }))
    .expect("agent input");
    let agent = state.create_agent(agent_input).await.expect("agent");
    let app = build_router(state.clone());

    // 1. Pre-existing terminal execution_jobs (completed, canceled, outcome_unknown, failed at 1/3)
    //    must return [404, 404] concurrently and 404 on repeated sequential calls.
    for terminal_status in ["completed", "canceled", "outcome_unknown", "failed"] {
        let sess = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: format!("r5-pg-exec-{terminal_status}"),
                message: None,
            })
            .await
            .expect("session");
        let tc_id = Uuid::new_v4();
        let ap_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, risk_level, status)
             VALUES ($1, $2, $3, 'file.write', '{\"path\":\"r5.txt\",\"content\":\"ok\"}'::jsonb, 'low', 'approved')",
        )
        .bind(tc_id)
        .bind(tenant_id)
        .bind(sess.id)
        .execute(&pool)
        .await
        .expect("tc");
        sqlx::query(
            "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
             VALUES ($1, $2, $3, $4, 'file.write', 'low', 'r5', 'approved')",
        )
        .bind(ap_id)
        .bind(tenant_id)
        .bind(sess.id)
        .bind(tc_id)
        .execute(&pool)
        .await
        .expect("ap");
        let job_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO execution_jobs (id, tenant_id, session_id, approval_id, tool_call_id, tool_name, status, attempt_count, max_attempts, completed_at)
             VALUES ($1, $2, $3, $4, $5, 'file.write', $6, 1, 3, now())",
        )
        .bind(job_id)
        .bind(tenant_id)
        .bind(sess.id)
        .bind(ap_id)
        .bind(tc_id)
        .bind(terminal_status)
        .execute(&pool)
        .await
        .expect("insert terminal execution_job");

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for idx in 0..2 {
            let app_c = app.clone();
            let b = barrier.clone();
            let uri = format!("/api/execution-jobs/{job_id}/run");
            let wid = format!("r5-exec-{terminal_status}-w-{idx}");
            tasks.push(tokio::spawn(async move {
                b.wait().await;
                app_c
                    .oneshot(
                        Request::builder()
                            .method(Method::POST)
                            .uri(uri)
                            .header("x-mdn-agents-subject", &wid)
                            .header("x-mdn-agents-roles", "admin,worker")
                            .header("x-mdn-agents-worker-id", &wid)
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .expect("resp")
                    .status()
            }));
        }
        let mut statuses = Vec::new();
        for t in tasks {
            statuses.push(t.await.expect("join"));
        }
        assert_eq!(
            statuses,
            vec![StatusCode::NOT_FOUND, StatusCode::NOT_FOUND],
            "PG17 concurrent POST /run on terminal execution_job ({terminal_status}) must return [404, 404]: {statuses:?}"
        );
    }

    // 2. Pre-existing terminal session_loop_jobs (completed, failed at 1/3) must return 404 on
    //    first call, [404, 404] concurrently, and 404 on repeated calls.
    for terminal_status in ["completed", "failed"] {
        let sess = state
            .create_session(CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: format!("r5-pg-loop-{terminal_status}"),
                message: None,
            })
            .await
            .expect("session");
        let loop_job_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO session_loop_jobs (id, tenant_id, session_id, status, reason, attempt_count, max_attempts, completed_at)
             VALUES ($1, $2, $3, $4, 'user.message', 1, 3, now())",
        )
        .bind(loop_job_id)
        .bind(tenant_id)
        .bind(sess.id)
        .bind(terminal_status)
        .execute(&pool)
        .await
        .expect("insert terminal session_loop_job");

        // First call -> 404
        let first = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/session-loop-jobs/{loop_job_id}/run"))
                    .header("x-mdn-agents-subject", "r5-loop-first")
                    .header("x-mdn-agents-roles", "admin,worker")
                    .header("x-mdn-agents-worker-id", "r5-loop-first")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("first resp");
        assert_eq!(
            first.status(),
            StatusCode::NOT_FOUND,
            "PG17 first POST /run on terminal session_loop_job ({terminal_status}) must return 404"
        );

        // Concurrent barrier -> [404, 404]
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for idx in 0..2 {
            let app_c = app.clone();
            let b = barrier.clone();
            let uri = format!("/api/session-loop-jobs/{loop_job_id}/run");
            let wid = format!("r5-loop-{terminal_status}-w-{idx}");
            tasks.push(tokio::spawn(async move {
                b.wait().await;
                app_c
                    .oneshot(
                        Request::builder()
                            .method(Method::POST)
                            .uri(uri)
                            .header("x-mdn-agents-subject", &wid)
                            .header("x-mdn-agents-roles", "admin,worker")
                            .header("x-mdn-agents-worker-id", &wid)
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .expect("resp")
                    .status()
            }));
        }
        let mut statuses = Vec::new();
        for t in tasks {
            statuses.push(t.await.expect("join"));
        }
        assert_eq!(
            statuses,
            vec![StatusCode::NOT_FOUND, StatusCode::NOT_FOUND],
            "PG17 concurrent POST /run on terminal session_loop_job ({terminal_status}) must return [404, 404]: {statuses:?}"
        );
    }
}
