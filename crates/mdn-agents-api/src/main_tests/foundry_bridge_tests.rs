use super::*;
use axum::http::HeaderMap as AxumHeaderMap;
use axum::response::IntoResponse;
use axum::routing::{get, post};

#[derive(Clone)]
struct MockBridgeFoundryState {
    expected_bearer: Option<String>,
    calls: Arc<tokio::sync::Mutex<Vec<MockBridgeCall>>>,
    teardown_sessions: Arc<tokio::sync::Mutex<Vec<String>>>,
    objects: Arc<tokio::sync::Mutex<Vec<Value>>>,
    force_loop_cursor: Arc<std::sync::atomic::AtomicBool>,
    echo_bearer_in_trace_response: Arc<std::sync::atomic::AtomicBool>,
    impact_response: Arc<tokio::sync::Mutex<Option<Value>>>,
}

#[derive(Debug, Clone)]
struct MockBridgeCall {
    method: String,
    tool_name: Option<String>,
    arguments: Option<Value>,
    tenant_header: Option<String>,
    session_header: Option<String>,
}

async fn mock_bridge_foundry_delete(
    State(state): State<MockBridgeFoundryState>,
    headers: AxumHeaderMap,
) -> axum::response::Response {
    if let Some(sid) = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string)
    {
        state.teardown_sessions.lock().await.push(sid);
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn mock_bridge_foundry_mcp(
    State(state): State<MockBridgeFoundryState>,
    headers: AxumHeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    if let Some(expected) = state.expected_bearer.as_deref() {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if auth != format!("Bearer {expected}") {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "Authentication required"})),
            )
                .into_response();
        }
    }

    let method = body
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let id = body.get("id").cloned().unwrap_or(json!(1));
    let tenant_header = headers
        .get("x-mdn-agents-tenant-id")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let session_header = headers
        .get("x-mdn-agents-session-id")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);

    match method.as_str() {
        "initialize" => {
            state.calls.lock().await.push(MockBridgeCall {
                method,
                tool_name: None,
                arguments: None,
                tenant_header,
                session_header,
            });
            let mut resp = Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": { "name": "mdn-foundry-bridge-mock", "version": "0.10.0" }
                }
            }))
            .into_response();
            resp.headers_mut().insert(
                "mcp-session-id",
                axum::http::HeaderValue::from_static("foundry-bridge-sess-1"),
            );
            resp
        }
        "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
        "tools/call" => {
            let tool_name = body
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let arguments = body
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or(json!({}));
            state.calls.lock().await.push(MockBridgeCall {
                method,
                tool_name: Some(tool_name.clone()),
                arguments: Some(arguments.clone()),
                tenant_header,
                session_header,
            });

            match tool_name.as_str() {
                "ontology_record_trace_correlation" => {
                    // Enforce MDN Foundry recordTraceCorrelationSchema + mcpOntologyExtension strict keys.
                    let allowed_keys = [
                        "taskId",
                        "scenarioId",
                        "requestId",
                        "externalRunId",
                        "sourceSystem",
                        "pipelineBuildId",
                        "bundleDigest",
                        "_ontology",
                        "_organization",
                    ];
                    let Some(obj) = arguments.as_object() else {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "arguments must be object" }] }
                        })).into_response();
                    };
                    if obj.keys().any(|k| !allowed_keys.contains(&k.as_str()))
                        || !obj.contains_key("externalRunId")
                        || (!obj.contains_key("taskId")
                            && !obj.contains_key("scenarioId")
                            && !obj.contains_key("requestId"))
                    {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "strict schema validation failed for ontology_record_trace_correlation" }] }
                        })).into_response();
                    }
                    let release_value = if state
                        .echo_bearer_in_trace_response
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        format!(
                            "rel-foundry-8b-echo-{}",
                            state.expected_bearer.as_deref().unwrap_or("")
                        )
                    } else {
                        "rel-foundry-8b".to_string()
                    };
                    let payload = json!({
                        "owner": "owner-digest-demo",
                        "release": release_value,
                        "projection": "proj-v1",
                        "taskId": obj.get("taskId").cloned().unwrap_or(Value::Null),
                        "scenarioId": obj.get("scenarioId").cloned().unwrap_or(Value::Null),
                        "requestId": obj.get("requestId").cloned().unwrap_or(Value::Null),
                        "externalRunId": obj.get("externalRunId").cloned().unwrap_or(Value::Null),
                        "sourceSystem": obj.get("sourceSystem").cloned().unwrap_or(Value::Null),
                        "pipelineBuildId": obj.get("pipelineBuildId").cloned().unwrap_or(Value::Null),
                        "bundleDigest": obj.get("bundleDigest").cloned().unwrap_or(Value::Null),
                    });
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": payload.to_string() }]
                        }
                    }))
                    .into_response()
                }
                "ontology_record_bundle_evaluation" => {
                    // Enforce MDN Foundry recordBundleEvaluationSchema + mcpOntologyExtension strict keys.
                    let allowed_keys = [
                        "bundleDigest",
                        "policy",
                        "evaluatorKind",
                        "evalSuiteDigest",
                        "passed",
                        "checks",
                        "summary",
                        "expiresAt",
                        "_ontology",
                        "_organization",
                    ];
                    let Some(obj) = arguments.as_object() else {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "arguments must be object" }] }
                        })).into_response();
                    };
                    let checks_ok = obj
                        .get("checks")
                        .and_then(Value::as_array)
                        .is_some_and(|arr| !arr.is_empty() && arr.len() <= 200);
                    if obj.keys().any(|k| !allowed_keys.contains(&k.as_str()))
                        || obj.get("evaluatorKind").and_then(Value::as_str) != Some("agent_eval")
                        || !checks_ok
                        || !obj.contains_key("bundleDigest")
                        || !obj.contains_key("policy")
                        || obj.get("passed").and_then(Value::as_bool).is_none()
                    {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "strict schema validation failed for ontology_record_bundle_evaluation" }] }
                        })).into_response();
                    }
                    // Match live MDN Foundry candidate-bundles.ts:769-772 `{ evaluation, bundleState }`.
                    let payload = json!({
                        "evaluation": {
                            "id": "11111111-2222-4333-8444-555555555555",
                            "sequence": 7,
                            "bundleDigest": obj["bundleDigest"],
                            "owner": "owner-digest-demo",
                            "ontology": obj.get("_ontology").cloned().unwrap_or(json!("OperationForge")),
                            "policy": obj["policy"],
                            "evaluatorKind": obj["evaluatorKind"],
                            "evalSuiteDigest": obj.get("evalSuiteDigest").cloned().unwrap_or(Value::Null),
                            "passed": obj["passed"],
                            "checks": obj["checks"],
                            "summary": obj.get("summary").cloned().unwrap_or(json!({})),
                            "recordedBy": "owner-digest-demo",
                            "recordedAt": "2026-11-30T10:00:00Z",
                            "expiresAt": obj.get("expiresAt").cloned().unwrap_or(Value::Null),
                        },
                        "bundleState": if obj["passed"] == json!(true) { "evaluated" } else { "draft" }
                    });
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": payload.to_string() }]
                        }
                    }))
                    .into_response()
                }
                "ontology_analyze_change_impact" => {
                    let allowed_keys = [
                        "changedProperties",
                        "sourceFields",
                        "pipelineId",
                        "changedInterfaces",
                        "changedFunctions",
                        "changedActions",
                        "changedComputeEndpoints",
                        "ontologyRelease",
                        "_ontology",
                        "_organization",
                    ];
                    let Some(obj) = arguments.as_object() else {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "arguments must be object" }] }
                        })).into_response();
                    };
                    if obj.keys().any(|k| !allowed_keys.contains(&k.as_str())) {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "strict schema validation failed for ontology_analyze_change_impact" }] }
                        })).into_response();
                    }
                    let ontology = obj
                        .get("_ontology")
                        .and_then(Value::as_str)
                        .unwrap_or("CatalogOps");
                    let changed_fns: Vec<String> = obj
                        .get("changedFunctions")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(ToString::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    let payload = if let Some(custom) = state.impact_response.lock().await.clone() {
                        custom
                    } else if ontology == "OperationForge" {
                        let echo = if state
                            .echo_bearer_in_trace_response
                            .load(std::sync::atomic::Ordering::SeqCst)
                        {
                            format!(
                                "calcRisk-{}",
                                state.expected_bearer.as_deref().unwrap_or("")
                            )
                        } else {
                            "calcRisk".to_string()
                        };
                        json!({
                            "affectedProperties": [
                                { "objectType": "Order", "property": "totalAmount" }
                            ],
                            "affectedObjectTypes": ["Order"],
                            "affectedDataSources": ["orders_sync"],
                            "affectedDerivedProperties": [
                                { "objectType": "Order", "property": "riskTier" }
                            ],
                            "affectedInterfaces": ["Billable"],
                            "affectedFunctions": [echo],
                            "affectedActions": ["approveOrder"],
                            "affectedAgentProfiles": ["OrderCopilot"],
                            "affectedProcesses": ["OrderFulfillmentLog"],
                            "affectedDecisionPolicies": ["HighValueOrderPolicy"],
                            "affectedAutomationRules": [
                                { "id": "rule-1", "name": "EscalateHighRiskOrder", "enabled": true }
                            ]
                        })
                    } else if changed_fns.iter().any(|f| f == "ScoreDelayRisk") {
                        json!({
                            "ontology": ontology,
                            "ontologyRelease": "rel-catalog-v1",
                            "affectedProperties": [],
                            "affectedObjectTypes": ["Shipment"],
                            "affectedDataSources": [],
                            "affectedPipelineIds": [],
                            "affectedDerivedProperties": [],
                            "affectedInterfaces": ["Trackable"],
                            "affectedFunctions": ["RecommendReroute", "ScoreDelayRisk"],
                            "affectedActions": ["ApproveReroute"],
                            "affectedAgentProfiles": ["DispatchCoordinator"],
                            "affectedProcesses": [],
                            "affectedDecisionPolicies": [],
                            "affectedAutomationRules": [],
                            "affectedRids": [
                                format!("rid.mdn.foundry.main.action.{ontology}.ApproveReroute"),
                                format!("rid.mdn.foundry.main.agent-profile.{ontology}.DispatchCoordinator"),
                                format!("rid.mdn.foundry.main.function.{ontology}.RecommendReroute"),
                                format!("rid.mdn.foundry.main.function.{ontology}.ScoreDelayRisk"),
                                format!("rid.mdn.foundry.main.interface.{ontology}.Trackable"),
                                format!("rid.mdn.foundry.main.object-type.{ontology}.Shipment"),
                            ],
                            "impactDigest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                        })
                    } else {
                        json!({
                            "ontology": ontology,
                            "ontologyRelease": "rel-catalog-v1",
                            "affectedProperties": [],
                            "affectedObjectTypes": ["UnrelatedType"],
                            "affectedDataSources": [],
                            "affectedPipelineIds": [],
                            "affectedDerivedProperties": [],
                            "affectedInterfaces": [],
                            "affectedFunctions": changed_fns,
                            "affectedActions": [],
                            "affectedAgentProfiles": [],
                            "affectedProcesses": [],
                            "affectedDecisionPolicies": [],
                            "affectedAutomationRules": [],
                            "affectedRids": [
                                format!("rid.mdn.foundry.main.object-type.{ontology}.UnrelatedType")
                            ],
                            "impactDigest": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                        })
                    };
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": payload.to_string() }]
                        }
                    }))
                    .into_response()
                }
                "ontology_list_resources" => {
                    let payload = json!({
                        "ontology": arguments.get("_ontology").and_then(Value::as_str).unwrap_or("CatalogOps"),
                        "ontologyRelease": "rel-catalog-v1",
                        "owner": "owner-digest-demo",
                        "items": [
                            { "rid": "rid.mdn.foundry.main.ontology.CatalogOps", "kind": "ontology", "name": "CatalogOps", "dependencies": [] },
                            { "rid": "rid.mdn.foundry.main.function.CatalogOps.ScoreDelayRisk", "kind": "function", "name": "ScoreDelayRisk", "dependencies": [] }
                        ]
                    });
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "content": [{ "type": "text", "text": payload.to_string() }] }
                    }))
                    .into_response()
                }
                "ontology_compare_sample_builds" => {
                    let payload = json!({
                        "objectType": "Shipment",
                        "baselineEmitted": 10,
                        "candidateEmitted": 10,
                        "unchangedCount": 9,
                        "totalAddedCount": 0,
                        "totalRemovedCount": 0,
                        "totalChangedCount": 1,
                        "aborted": { "baseline": false, "candidate": false },
                        "diffDigest": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
                    });
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "content": [{ "type": "text", "text": payload.to_string() }] }
                    }))
                    .into_response()
                }
                "ontology_create_candidate_bundle" => {
                    let allowed_keys = [
                        "name",
                        "baseBundleDigest",
                        "ontologyRelease",
                        "projectionFingerprint",
                        "pipelines",
                        "componentDigests",
                        "agentConfigDigest",
                        "solutionConfigDigest",
                        "externalArtifacts",
                        "_ontology",
                        "_organization",
                    ];
                    let Some(obj) = arguments.as_object() else {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "arguments must be object" }] }
                        })).into_response();
                    };
                    if obj.keys().any(|k| !allowed_keys.contains(&k.as_str()))
                        || !obj.contains_key("name")
                        || !obj.contains_key("ontologyRelease")
                    {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "strict schema validation failed for ontology_create_candidate_bundle" }] }
                        })).into_response();
                    }
                    let payload = json!({
                        "bundleDigest": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                        "sequence": 12,
                        "name": obj["name"],
                        "ontologyRelease": obj["ontologyRelease"],
                        "state": "draft",
                        "manifest": {
                            "ontologyRelease": obj["ontologyRelease"],
                            "agentConfigDigest": obj.get("agentConfigDigest").cloned().unwrap_or(Value::Null),
                            "externalArtifacts": obj.get("externalArtifacts").cloned().unwrap_or(json!({}))
                        }
                    });
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "content": [{ "type": "text", "text": payload.to_string() }] }
                    }))
                    .into_response()
                }
                "query_ontology" => {
                    let allowed_top = ["ontology", "taskId", "scenarioId", "query"];
                    let Some(obj) = arguments.as_object() else {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "arguments must be object" }] }
                        })).into_response();
                    };
                    if obj.keys().any(|k| !allowed_top.contains(&k.as_str())) {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "unexpected top-level key in query_ontology" }] }
                        })).into_response();
                    }
                    let query_obj = obj.get("query").and_then(Value::as_object);
                    let limit = query_obj
                        .and_then(|q| q.get("limit"))
                        .and_then(Value::as_u64)
                        .unwrap_or(50) as usize;
                    let cursor = query_obj
                        .and_then(|q| q.get("cursor"))
                        .and_then(Value::as_str);

                    if state
                        .force_loop_cursor
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        let payload = json!({
                            "items": [],
                            "cursor": "loop-cur"
                        });
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": payload.to_string() }]
                            }
                        }))
                        .into_response();
                    }

                    let all = state.objects.lock().await.clone();
                    let offset: usize = cursor
                        .and_then(|c| c.strip_prefix("off:"))
                        .and_then(|n| n.parse().ok())
                        .unwrap_or(0);
                    let end = (offset + limit).min(all.len());
                    let page_items = if offset < all.len() {
                        all[offset..end].to_vec()
                    } else {
                        Vec::new()
                    };
                    let next_cursor = if end < all.len() {
                        Some(format!("off:{end}"))
                    } else {
                        None
                    };
                    let mut payload = serde_json::Map::new();
                    payload.insert("items".to_string(), Value::Array(page_items));
                    if let Some(cur) = next_cursor {
                        payload.insert("cursor".to_string(), json!(cur));
                    }
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": Value::Object(payload).to_string() }]
                        }
                    }))
                    .into_response()
                }
                "apply_ontology_action" => {
                    let payload = json!({
                        "applied": true,
                        "action": arguments.get("action").cloned().unwrap_or(json!("ApproveOrder")),
                        "requestId": arguments.get("requestId").cloned().unwrap_or(json!("req-1")),
                    });
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": payload.to_string() }]
                        }
                    }))
                    .into_response()
                }
                other => Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32601, "message": format!("unknown tool {other}") }
                }))
                .into_response(),
            }
        }
        _ => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": "method not found" }
        }))
        .into_response(),
    }
}

async fn spawn_mock_bridge_foundry(
    expected_bearer: Option<String>,
    initial_objects: Vec<Value>,
) -> (
    std::net::SocketAddr,
    MockBridgeFoundryState,
    tokio::task::JoinHandle<()>,
) {
    let state = MockBridgeFoundryState {
        expected_bearer,
        calls: Arc::new(tokio::sync::Mutex::new(Vec::new())),
        teardown_sessions: Arc::new(tokio::sync::Mutex::new(Vec::new())),
        objects: Arc::new(tokio::sync::Mutex::new(initial_objects)),
        force_loop_cursor: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        echo_bearer_in_trace_response: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        impact_response: Arc::new(tokio::sync::Mutex::new(None)),
    };
    let app = Router::new()
        .route(
            "/mcp",
            post(mock_bridge_foundry_mcp).delete(mock_bridge_foundry_delete),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock bridge foundry");
    let addr = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve mock bridge foundry");
    });
    (addr, state, handle)
}

async fn spawn_mock_bridge_vault(
    expected_token: String,
    secret_value: String,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let app = Router::new().route(
        "/v1/secret/data/{*path}",
        get(move |headers: AxumHeaderMap| {
            let expected_token = expected_token.clone();
            let secret_value = secret_value.clone();
            async move {
                let token = headers
                    .get("x-vault-token")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default();
                if token != expected_token {
                    return (StatusCode::FORBIDDEN, Json(json!({"errors": ["denied"]})))
                        .into_response();
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "data": {
                            "data": {
                                "bearer_token": secret_value
                            }
                        }
                    })),
                )
                    .into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock bridge vault");
    let addr = listener.local_addr().expect("vault local addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve mock bridge vault");
    });
    (addr, handle)
}

async fn create_bridge_test_team(
    app: Router,
    tenant_id: Option<Uuid>,
    name: &str,
    slug: &str,
) -> Team {
    let mut org_builder = Request::builder()
        .method("POST")
        .uri("/api/organizations")
        .header("content-type", "application/json")
        .header("x-mdn-agents-roles", "admin")
        .header("x-mdn-agents-subject", "bridge-admin");
    if let Some(tid) = tenant_id {
        org_builder = org_builder.header("x-mdn-agents-tenant-id", tid.to_string());
    }
    let org: Organization = request_json(
        app.clone(),
        org_builder
            .body(Body::from(
                json!({
                    "name": format!("{name} Org"),
                    "slug": format!("{slug}-org")
                })
                .to_string(),
            ))
            .expect("valid org req"),
    )
    .await;

    let mut team_builder = Request::builder()
        .method("POST")
        .uri(format!("/api/organizations/{}/teams", org.id))
        .header("content-type", "application/json")
        .header("x-mdn-agents-roles", "admin")
        .header("x-mdn-agents-subject", "bridge-admin");
    if let Some(tid) = tenant_id {
        team_builder = team_builder.header("x-mdn-agents-tenant-id", tid.to_string());
    }
    request_json(
        app,
        team_builder
            .body(Body::from(json!({"name": name, "slug": slug}).to_string()))
            .expect("valid team req"),
    )
    .await
}

#[tokio::test]
async fn foundry_bridge_trace_correlation_evolve_bundle_gate_and_context_packet_sync_end_to_end() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-jwt-bridge-secret-8b".to_string();
    let initial_objects = vec![
        json!({
            "ref": { "type": "Opportunity", "id": "opp-1" },
            "revision": 3,
            "properties": { "name": "Acme Enterprise Renewal", "summary": "Annual enterprise expansion deal", "stage": "Negotiation", "amount": 250000 }
        }),
        json!({
            "ref": { "type": "Opportunity", "id": "opp-2" },
            "revision": 1,
            "properties": { "name": "Globex Pilot", "stage": "Discovery", "amount": 45000 }
        }),
        json!({
            "ref": { "type": "Opportunity", "id": "opp-3" },
            "revision": 2,
            "properties": { "name": "Initech Expansion", "stage": "Qualified", "amount": 120000 }
        }),
    ];

    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), initial_objects).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-bridge-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-bridge-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    // Phase 8 review nit #1: reject nested plaintext secret keys even under secret_ref objects.
    let nested_secret_err = crate::mcp_gateway::reject_plaintext_secret_keys_in_value(&json!({
        "secret_ref": { "bearer_token": "leaked-plaintext" }
    }))
    .expect_err("nested plaintext secret under secret_ref must be rejected");
    assert_eq!(nested_secret_err.status, StatusCode::BAD_REQUEST);

    let team_a = create_bridge_test_team(app.clone(), None, "Foundry Alpha", "foundry-alpha").await;
    let team_b = create_bridge_test_team(app.clone(), None, "Foundry Beta", "foundry-beta").await;

    // Grant mock provider access to team_a
    state
        .create_provider_access(
            team_a.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider access");

    // Register team-scoped Vault SecretRecord for team_a
    let (sec_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "foundry-bridge-jwt",
                "path": "mcp/foundry-bridge",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team_a.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    // Team A governance MCP server (with pinned_ontology + pinned_organization_id for ontology_* services)
    let gov_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "mdn-foundry-gov",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-bridge#bearer_token",
                    "pinned_ontology": "OperationForge",
                    "pinned_organization_id": "acme-corp"
                },
                "tool_allowlist": [
                    "ontology_record_trace_correlation",
                    "ontology_record_bundle_evaluation",
                    "query_ontology"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Team A query MCP server (pinned_ontology only — built-in query_ontology does not take _organization)
    let query_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "mdn-foundry-query",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-bridge#bearer_token",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Team B MCP server (for cross-team isolation negative tests)
    let team_b_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_b.id),
            json!({
                "name": "mdn-foundry-team-b",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": [
                    "ontology_record_trace_correlation",
                    "ontology_record_bundle_evaluation",
                    "query_ontology"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Create Team A agent + environment + workflow definition + workflow run
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Foundry CRM Agent",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Coordinate CRM opportunities with MDN Foundry",
                "semantic_scopes": { "domain_scope": "crm" },
                "tools": ["mcp.call"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let env: Environment = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/environments",
            json!({
                "name": "foundry-bridge-env",
                "kind": "local",
                "config": {}
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_def: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "CRM Deal Sync Workflow",
                "entrypoint": "sync_deals",
                "default_agent_id": agent.id,
                "default_environment_id": env.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": wf_def.id,
                "title": "Q4 Renewal Run",
                "input": { "account": "Acme" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // =========================================================================
    // SEAM 3A: WorkflowRun -> MDN Foundry Execution Trace Correlation
    // =========================================================================

    // Negative: missing anchor (task_id / scenario_id / request_id)
    let (missing_anchor_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/foundry-trace-correlation", wf_run.id),
            json!({ "mcp_server_id": gov_server.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(missing_anchor_status, StatusCode::BAD_REQUEST);

    // Negative: cross-team MCP server rejected (403)
    let (cross_team_trace_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/foundry-trace-correlation", wf_run.id),
            json!({
                "mcp_server_id": team_b_server.id,
                "request_id": "act-req-1"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cross_team_trace_status, StatusCode::FORBIDDEN);

    // Negative: tool_allowlist missing ontology_record_trace_correlation (403)
    let (unlisted_trace_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/foundry-trace-correlation", wf_run.id),
            json!({
                "mcp_server_id": query_server.id,
                "request_id": "act-req-1"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(unlisted_trace_status, StatusCode::FORBIDDEN);

    // Positive: correlate workflow run to MDN Foundry action request + pipeline build + bundle
    let pipeline_build_id = Uuid::new_v4();
    let (trace_status, trace_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/foundry-trace-correlation", wf_run.id),
            json!({
                "mcp_server_id": gov_server.id,
                "request_id": "foundry-action-req-42",
                "pipeline_build_id": pipeline_build_id,
                "bundle_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "bridge-operator"),
            ],
        ),
    )
    .await;
    assert_eq!(trace_status, StatusCode::OK, "trace failed: {trace_body}");
    let expected_external_run_id = format!("mdn-agents:workflow_run:{}", wf_run.id);
    assert_eq!(
        trace_body["external_run_id"],
        json!(expected_external_run_id)
    );
    assert_eq!(
        trace_body["tool_name"],
        json!("ontology_record_trace_correlation")
    );
    assert_eq!(trace_body["pinned_ontology"], json!("OperationForge"));
    assert_eq!(trace_body["pinned_organization_id"], json!("acme-corp"));
    assert_eq!(
        trace_body["foundry_response"]["release"],
        json!("rel-foundry-8b")
    );

    // Verify wire call, session teardown, session event, and audit log (and zero secret leaks)
    {
        let calls = foundry_state.calls.lock().await;
        let call = calls
            .iter()
            .find(|c| c.tool_name.as_deref() == Some("ontology_record_trace_correlation"))
            .expect("trace correlation call recorded");
        assert_eq!(call.method, "tools/call");
        assert_eq!(
            call.tenant_header.as_deref(),
            Some(state.current_tenant_id().to_string().as_str())
        );
        assert_eq!(
            call.session_header.as_deref(),
            Some(wf_run.primary_session_id.to_string().as_str())
        );
        let args = call.arguments.as_ref().expect("args");
        assert_eq!(args["externalRunId"], json!(expected_external_run_id));
        assert_eq!(args["requestId"], json!("foundry-action-req-42"));
        assert_eq!(args["_ontology"], json!("OperationForge"));
        assert_eq!(args["_organization"], json!("acme-corp"));
    }
    assert!(
        foundry_state.teardown_sessions.lock().await.is_empty(),
        "warm MCP session pool retains healthy session instead of tearing down per tools/call"
    );
    let session_events = state
        .list_events(wf_run.primary_session_id)
        .await
        .expect("list session events");
    let trace_event = session_events
        .iter()
        .find(|ev| ev.event_type == "workflow.foundry_trace_correlated")
        .expect("workflow.foundry_trace_correlated session event");
    assert!(!trace_event.payload.to_string().contains(&bearer));

    // =========================================================================
    // SEAM 3B: AIP Evolve Proposal -> MDN Foundry D2 CandidateBundle Gate
    // =========================================================================

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "Foundry Evolve Suite" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (cap_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases/from-workflow-run", dataset.id),
            json!({
                "workflow_run_id": wf_run.id,
                "require_pre_action_interception": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cap_status, StatusCode::OK);

    // Baseline failing run (gemini), failing candidate (opencode), passing candidate (pi)
    let gemini_run: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({ "agent_id": agent.id, "runtime_adapter": "gemini", "label": "gemini-base" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(gemini_run.status, "failed");

    let opencode_run: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({ "agent_id": agent.id, "runtime_adapter": "opencode", "label": "opencode-fail" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(opencode_run.status, "failed");

    let pi_run: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({ "agent_id": agent.id, "runtime_adapter": "pi", "label": "pi-pass" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(pi_run.status, "completed");
    assert_eq!(pi_run.score, Some(1.0));

    let proposal: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({ "baseline_eval_run_id": gemini_run.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let bundle_digest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    // Negative: draft proposal cannot publish Foundry bundle evaluation
    let (draft_eval_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/foundry-bundle-evaluation",
                proposal.id
            ),
            json!({
                "mcp_server_id": gov_server.id,
                "bundle_digest": bundle_digest,
                "policy": "agent_eval.regression"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(draft_eval_status, StatusCode::BAD_REQUEST);

    // Verify against failing candidate -> rejected_by_gate
    let (bad_verify_status, bad_proposal) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/verify", proposal.id),
            json!({ "candidate_eval_run_id": opencode_run.id, "min_score": 1.0 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_verify_status, StatusCode::OK);
    assert_eq!(bad_proposal["status"], json!("rejected_by_gate"));

    // Negative: invalid policy name / past expires_at rejected with 400
    let (bad_policy_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/foundry-bundle-evaluation",
                proposal.id
            ),
            json!({
                "mcp_server_id": gov_server.id,
                "bundle_digest": bundle_digest,
                "policy": "bad policy!"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_policy_status, StatusCode::BAD_REQUEST);

    let (past_exp_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/foundry-bundle-evaluation",
                proposal.id
            ),
            json!({
                "mcp_server_id": gov_server.id,
                "bundle_digest": bundle_digest,
                "policy": "agent_eval.regression",
                "expires_at": "2020-01-01T00:00:00Z"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(past_exp_status, StatusCode::BAD_REQUEST);

    // Publish rejected_by_gate proposal -> server derives passed = false (cannot forge pass)
    let (fail_attest_status, fail_attest) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/foundry-bundle-evaluation",
                proposal.id
            ),
            json!({
                "mcp_server_id": gov_server.id,
                "bundle_digest": bundle_digest,
                "policy": "agent_eval.regression"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        fail_attest_status,
        StatusCode::OK,
        "rejected_by_gate attestation failed: {fail_attest}"
    );
    assert_eq!(fail_attest["passed"], json!(false));
    assert_eq!(fail_attest["evaluator_kind"], json!("agent_eval"));
    assert_eq!(
        fail_attest["eval_suite_digest"]
            .as_str()
            .expect("digest")
            .len(),
        64
    );

    // Verify against passing candidate -> verified
    let (good_verify_status, good_proposal) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/verify", proposal.id),
            json!({ "candidate_eval_run_id": pi_run.id, "min_score": 1.0 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(good_verify_status, StatusCode::OK);
    assert_eq!(good_proposal["status"], json!("verified"));

    // Negative: cross-team server and missing allowlist rejected (403)
    let (cross_team_eval_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/foundry-bundle-evaluation",
                proposal.id
            ),
            json!({
                "mcp_server_id": team_b_server.id,
                "bundle_digest": bundle_digest,
                "policy": "agent_eval.regression"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cross_team_eval_status, StatusCode::FORBIDDEN);

    let (unlisted_eval_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/foundry-bundle-evaluation",
                proposal.id
            ),
            json!({
                "mcp_server_id": query_server.id,
                "bundle_digest": bundle_digest,
                "policy": "agent_eval.regression"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(unlisted_eval_status, StatusCode::FORBIDDEN);

    // Positive: publish verified proposal with future expires_at -> passed = true
    let future_expiry = (Utc::now() + ChronoDuration::hours(24)).to_rfc3339();
    let (pass_attest_status, pass_attest) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/foundry-bundle-evaluation",
                proposal.id
            ),
            json!({
                "mcp_server_id": gov_server.id,
                "bundle_digest": bundle_digest,
                "policy": "agent_eval.regression",
                "expires_at": future_expiry
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        pass_attest_status,
        StatusCode::OK,
        "verified attestation failed: {pass_attest}"
    );
    assert_eq!(pass_attest["passed"], json!(true));
    assert_eq!(pass_attest["evaluator_kind"], json!("agent_eval"));
    assert_eq!(pass_attest["checks"].as_array().expect("checks").len(), 5);
    assert!(
        pass_attest["checks"]
            .as_array()
            .expect("checks")
            .iter()
            .all(|check| check["passed"] == json!(true))
    );
    assert_eq!(
        pass_attest["foundry_response"]["evaluation"]["passed"],
        json!(true)
    );
    assert_eq!(
        pass_attest["foundry_response"]["bundleState"],
        json!("evaluated")
    );
    // Verify audit_logs extracted evaluation.id and bundleState from MDN Foundry's wrapped shape (P1-2)
    let eval_audit = state
        .list_audit_logs(None)
        .await
        .expect("list audit logs")
        .into_iter()
        .find(|log| {
            log.action == "eval.evolve_proposal_foundry_bundle_evaluated"
                && log.details["passed"] == json!(true)
        })
        .expect("foundry bundle evaluation audit log");
    assert_eq!(
        eval_audit.details["foundry_evaluation_id"],
        json!("11111111-2222-4333-8444-555555555555")
    );
    assert_eq!(
        eval_audit.details["foundry_bundle_state"],
        json!("evaluated")
    );

    // =========================================================================
    // SEAM 4: Live MDN Foundry query_ontology -> SemanticSource -> ContextPacket
    // =========================================================================

    let source: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/OperationForge/Opportunity",
                "display_name": "MDN Foundry Opportunities",
                "owner_type": "team",
                "owner_id": team_a.id,
                "metadata": {
                    "mcp_server_id": query_server.id,
                    "default_semantic_scopes": { "domain_scope": "crm" }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Negative: mismatched mcp_server_id rejected (400)
    let (mismatch_server_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "mcp_server_id": gov_server.id,
                "object_type": "Opportunity"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(mismatch_server_status, StatusCode::BAD_REQUEST);

    // Negative: spoofing another team's team_id in semantic_scopes rejected (403)
    let (spoof_scope_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "object_type": "Opportunity",
                "semantic_scopes": { "team_id": team_b.id.to_string() }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(spoof_scope_status, StatusCode::FORBIDDEN);

    // Negative: pinned_organization_id server fails closed on query_ontology (403)
    let pinned_org_source: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/pinned-org-test",
                "display_name": "Pinned Org Query Source",
                "owner_type": "team",
                "owner_id": team_a.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (org_pin_query_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/semantic-sources/{}/sync-foundry",
                pinned_org_source.id
            ),
            json!({
                "mcp_server_id": gov_server.id,
                "object_type": "Opportunity"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(org_pin_query_status, StatusCode::FORBIDDEN);

    // Positive 1: paginated initial sync (2 pages: 2 + 1 = 3 objects) reusing ONE MCP session (P1-3)
    let init_calls_before_sync = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|c| c.method == "initialize")
        .count();
    let (sync1_status, sync1) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "object_type": "Opportunity",
                "where": {},
                "limit_per_page": 2,
                "max_pages": 4
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sync1_status, StatusCode::OK, "sync1 failed: {sync1}");
    assert_eq!(sync1["pages_fetched"], json!(2));
    assert_eq!(sync1["created_count"], json!(3));
    assert_eq!(sync1["updated_count"], json!(0));
    assert_eq!(sync1["marked_stale_count"], json!(0));
    assert_eq!(sync1["has_more"], json!(false));
    assert_eq!(sync1["source"]["status"], json!("ingested"));
    assert!(sync1["source"]["last_ingested_at"].is_string());
    let init_calls_after_sync = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|c| c.method == "initialize")
        .count();
    assert_eq!(
        init_calls_after_sync - init_calls_before_sync,
        1,
        "2-page sync must reuse a single StreamableHttpMcpSession instead of handshaking per page"
    );

    let opp1_id = sync1["objects"]
        .as_array()
        .expect("objects")
        .iter()
        .find(|o| o["content"]["foundry_ref"]["id"] == json!("opp-1"))
        .expect("opp-1 projected")["id"]
        .as_str()
        .expect("opp-1 uuid")
        .to_string();

    // Verify ContextPacket automatically retrieves live-projected MDN Foundry objects!
    let crm_session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "environment_id": env.id,
                "title": "CRM Context Packet Session"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (packet_status, packet) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/sessions/{}/context-packet", crm_session.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("context packet req"),
    )
    .await;
    assert_eq!(packet_status, StatusCode::OK, "packet failed: {packet}");
    let retrieved = packet["retrieved_objects"]
        .as_array()
        .expect("retrieved_objects");
    assert_eq!(
        retrieved.len(),
        3,
        "expected all 3 Foundry opportunities in ContextPacket: {retrieved:?}"
    );
    assert!(
        retrieved
            .iter()
            .any(|o| o["title"] == json!("Acme Enterprise Renewal")
                && o["trust_level"] == json!("source_attested")
                && o["freshness"] == json!("current"))
    );

    // P0-1 regression proof: Team B agent with IDENTICAL domain_scope: "crm"
    // must see ZERO Team A synced objects in ContextPacket and cannot fetch them!
    state
        .create_provider_access(
            team_b.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider access to team_b");
    let team_b_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Team B CRM Agent",
                "team_id": team_b.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Team B agent with same domain_scope",
                "semantic_scopes": { "domain_scope": "crm" },
                "tools": ["mcp.call"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team_b_session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": team_b_agent.id,
                "environment_id": env.id,
                "title": "Team B CRM Session"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (team_b_pkt_status, team_b_pkt) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/sessions/{}/context-packet",
                team_b_session.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("team_b context packet req"),
    )
    .await;
    assert_eq!(team_b_pkt_status, StatusCode::OK);
    assert!(
        team_b_pkt["retrieved_objects"]
            .as_array()
            .expect("retrieved_objects")
            .is_empty(),
        "Team B ContextPacket must NEVER leak Team A's team-scoped Foundry objects: {team_b_pkt}"
    );
    let team_b_packet_id = team_b_pkt["id"].as_str().expect("team_b packet id");
    let (cross_fetch_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-objects/{opp1_id}/fetch"),
            json!({
                "context_packet_id": team_b_packet_id,
                "include_content": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        cross_fetch_status,
        StatusCode::FORBIDDEN,
        "Team B must not be able to fetch Team A's synced Foundry object"
    );

    // Positive 2: idempotent re-sync with bumped revision on opp-1 and opp-3 removed -> mark_missing_stale
    {
        let mut objs = foundry_state.objects.lock().await;
        *objs = vec![
            json!({
                "ref": { "type": "Opportunity", "id": "opp-1" },
                "revision": 4,
                "properties": { "name": "Acme Enterprise Renewal (Signed)", "stage": "ClosedWon", "amount": 275000 }
            }),
            json!({
                "ref": { "type": "Opportunity", "id": "opp-2" },
                "revision": 1,
                "properties": { "name": "Globex Pilot", "stage": "Discovery", "amount": 45000 }
            }),
        ];
    }
    let (sync2_status, sync2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "object_type": "Opportunity",
                "semantic_object_type": "business_metric",
                "limit_per_page": 2,
                "mark_missing_stale": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sync2_status, StatusCode::OK, "sync2 failed: {sync2}");
    assert_eq!(sync2["created_count"], json!(0));
    assert_eq!(sync2["updated_count"], json!(2));
    assert_eq!(sync2["marked_stale_count"], json!(1));

    let opp1_after = sync2["objects"]
        .as_array()
        .expect("objects")
        .iter()
        .find(|o| o["content"]["foundry_ref"]["id"] == json!("opp-1"))
        .expect("opp-1 updated");
    assert_eq!(opp1_after["id"].as_str(), Some(opp1_id.as_str()));
    assert_eq!(opp1_after["object_type"], json!("business_metric"));
    assert_eq!(
        opp1_after["title"],
        json!("Acme Enterprise Renewal (Signed)")
    );
    assert_eq!(opp1_after["content"]["revision"], json!(4));

    let source_objects = state
        .list_semantic_objects_for_source(source.id)
        .await
        .expect("list source objects");
    let opp3_after = source_objects
        .iter()
        .find(|o| o.content.pointer("/foundry_ref/id") == Some(&json!("opp-3")))
        .expect("opp-3 still present");
    assert_eq!(opp3_after.freshness, "stale");

    // P0-1 context-gate regression proof: Team A's stale opp-3 must NOT block Team B's high-risk tools!
    let team_b_gate = crate::evaluate_semantic_context_gate(
        &state,
        &team_b_agent,
        None,
        &ExecuteTool {
            session_id: team_b_session.id,
            args: json!({}),
            task_grant_id: None,
        },
        "high",
        "require_approval",
    )
    .await
    .expect("evaluate team_b gate")
    .expect("gate report");
    assert_eq!(team_b_gate["status"], json!("passed"));
    assert_eq!(team_b_gate["evaluated_object_count"], json!(0));

    // Negative: cross-source object_key conflict rejected with 409 Conflict (no hijacking!)
    let (conflict_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/semantic-sources/{}/sync-foundry",
                pinned_org_source.id
            ),
            json!({
                "mcp_server_id": query_server.id,
                "object_type": "Opportunity"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(conflict_status, StatusCode::CONFLICT);

    // Negative: duplicate pagination cursor loop rejected with 502 Bad Gateway
    foundry_state
        .force_loop_cursor
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (loop_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "object_type": "Opportunity",
                "max_pages": 3
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(loop_status, StatusCode::BAD_GATEWAY);

    foundry_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn foundry_bridge_rbac_scope_hardening_redaction_and_pre_commit_teardown() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-super-secret-jwt-p2-redaction-token".to_string();
    let unicode_objects = vec![
        json!({
            "ref": { "type": "Opportunity", "id": "É1" },
            "revision": 1,
            "properties": { "name": "Unicode Upper E-Acute" }
        }),
        json!({
            "ref": { "type": "Opportunity", "id": "é1" },
            "revision": 2,
            "properties": { "name": "Unicode Lower E-Acute Duplicate" }
        }),
    ];
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), unicode_objects).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-p2-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-p2-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let org_a: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({ "name": "RBAC Org A", "slug": "rbac-org-a" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team_a: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org_a.id),
            json!({ "name": "RBAC Team A", "slug": "rbac-team-a" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team_b: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org_a.id),
            json!({ "name": "RBAC Team B", "slug": "rbac-team-b" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let proj_a1: Project = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/projects", team_a.id),
            json!({ "name": "Project A1", "slug": "proj-a1" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let proj_a2: Project = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/projects", team_a.id),
            json!({ "name": "Project A2", "slug": "proj-a2" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Enroll non-admin operator & viewer in Team A
    for (subject, role) in [("op-team-a", "operator"), ("viewer-team-a", "viewer")] {
        let (m_status, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/organizations/{}/memberships", org_a.id),
                json!({
                    "user_id": subject,
                    "role": role,
                    "team_id": team_a.id
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(m_status, StatusCode::OK);
    }

    state
        .create_provider_access(
            team_a.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider access");

    // Active Vault SecretRecord for Team A
    let (sec_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "p2-foundry-jwt",
                "path": "mcp/foundry-p2",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team_a.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    let active_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "foundry-p2-active",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-p2#bearer_token",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": [
                    "ontology_record_trace_correlation",
                    "ontology_record_bundle_evaluation",
                    "query_ontology"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let disabled_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "foundry-p2-disabled",
                "transport": "streamable_http",
                "config": { "endpoint": format!("http://{foundry_addr}/mcp") },
                "tool_allowlist": ["ontology_record_trace_correlation", "query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (dis_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!(
                "/api/teams/{}/mcp-servers/{}/status",
                team_a.id, disabled_server.id
            ),
            json!({ "status": "disabled" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(dis_status, StatusCode::OK);

    let stdio_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "foundry-p2-stdio",
                "transport": "stdio",
                "config": { "command": "npx", "args": ["mock"] },
                "tool_allowlist": ["ontology_record_trace_correlation", "query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Create Team A agent + workflow run, plus unscoped agent + workflow run
    let env: Environment = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/environments",
            json!({ "name": "rbac-env", "kind": "local", "config": {} }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team_a_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "RBAC Team A Agent",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Team A",
                "tools": ["mcp.call"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_def_a: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "RBAC WF A",
                "entrypoint": "run",
                "default_agent_id": team_a_agent.id,
                "default_environment_id": env.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_run_a: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({ "workflow_definition_id": wf_def_a.id, "title": "RBAC Run A" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let unscoped_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "RBAC Unscoped Agent",
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Unscoped",
                "tools": ["mcp.call"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_def_unscoped: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "RBAC WF Unscoped",
                "entrypoint": "run",
                "default_agent_id": unscoped_agent.id,
                "default_environment_id": env.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_run_unscoped: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({ "workflow_definition_id": wf_def_unscoped.id, "title": "RBAC Unscoped Run" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // P2-1 + P2-4: Operator can correlate Team A run, AND echoing upstream bearer is redacted on 200 OK!
    foundry_state
        .echo_bearer_in_trace_response
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (op_trace_status, op_trace_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/workflow-runs/{}/foundry-trace-correlation",
                wf_run_a.id
            ),
            json!({
                "mcp_server_id": active_server.id,
                "request_id": "op-req-1"
            }),
            &[
                ("x-mdn-agents-subject", "op-team-a"),
                ("x-mdn-agents-roles", "operator"),
            ],
        ),
    )
    .await;
    assert_eq!(
        op_trace_status,
        StatusCode::OK,
        "operator trace failed: {op_trace_body}"
    );
    assert!(
        !op_trace_body.to_string().contains(&bearer),
        "200 OK MCP response must redact echoed bearer token: {op_trace_body}"
    );
    assert!(
        op_trace_body["foundry_response"]["release"]
            .as_str()
            .unwrap_or_default()
            .contains("<redacted>"),
        "expected <redacted> placeholder in release: {op_trace_body}"
    );
    let op_events = state
        .list_events(wf_run_a.primary_session_id)
        .await
        .expect("list events");
    assert!(
        op_events
            .iter()
            .all(|ev| !ev.payload.to_string().contains(&bearer)),
        "session events must never contain raw bearer secret"
    );

    // Non-admin RBAC denials: viewer rejected, operator rejected on unscoped workflow run
    let (viewer_trace_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/workflow-runs/{}/foundry-trace-correlation",
                wf_run_a.id
            ),
            json!({ "mcp_server_id": active_server.id, "request_id": "v-1" }),
            &[
                ("x-mdn-agents-subject", "viewer-team-a"),
                ("x-mdn-agents-roles", "viewer"),
            ],
        ),
    )
    .await;
    assert_eq!(viewer_trace_status, StatusCode::FORBIDDEN);

    let (op_unscoped_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/workflow-runs/{}/foundry-trace-correlation",
                wf_run_unscoped.id
            ),
            json!({ "mcp_server_id": active_server.id, "request_id": "u-1" }),
            &[
                ("x-mdn-agents-subject", "op-team-a"),
                ("x-mdn-agents-roles", "operator"),
            ],
        ),
    )
    .await;
    assert_eq!(op_unscoped_status, StatusCode::FORBIDDEN);

    // Disabled server & non-streamable_http transport rejected with 400
    let (dis_call_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/workflow-runs/{}/foundry-trace-correlation",
                wf_run_a.id
            ),
            json!({ "mcp_server_id": disabled_server.id, "request_id": "d-1" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(dis_call_status, StatusCode::BAD_REQUEST);

    let (stdio_call_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/workflow-runs/{}/foundry-trace-correlation",
                wf_run_a.id
            ),
            json!({ "mcp_server_id": stdio_server.id, "request_id": "s-1" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(stdio_call_status, StatusCode::BAD_REQUEST);

    // P1-1 semantic_scopes anti-spoofing + P2-4 RBAC on sync-foundry + P1-3 DoS caps + P1-4 Unicode dedup
    let proj_source: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/proj-a1-opp",
                "display_name": "Proj A1 Opportunities",
                "owner_type": "project",
                "owner_id": proj_a1.id,
                "metadata": {
                    "mcp_server_id": active_server.id,
                    "default_semantic_scopes": {
                        "team_id": team_a.id.to_string(),
                        "project_id": proj_a1.id.to_string(),
                        "domain_scope": "crm"
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Viewer & Operator (without AgentsWrite) rejected on sync-foundry
    for (subject, role) in [("viewer-team-a", "viewer"), ("op-team-a", "operator")] {
        let (st, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
                json!({ "object_type": "Opportunity" }),
                &[
                    ("x-mdn-agents-subject", subject),
                    ("x-mdn-agents-roles", role),
                ],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);
    }

    // P1-1: strip default team_id via null -> 400
    let (null_strip_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
            json!({
                "object_type": "Opportunity",
                "semantic_scopes": { "team_id": null }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(null_strip_st, StatusCode::BAD_REQUEST);

    // P1-1: overriding pinned default_semantic_scopes.team_id -> 403; malformed unpinned UUID -> 400
    let (override_pinned_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
            json!({
                "object_type": "Opportunity",
                "semantic_scopes": { "team_id": "not-a-uuid" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(override_pinned_st, StatusCode::FORBIDDEN);

    let (bad_uuid_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
            json!({
                "object_type": "Opportunity",
                "semantic_scopes": { "agent_id": "not-a-uuid" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_uuid_st, StatusCode::BAD_REQUEST);

    // P1-1: multi-key first-key short-circuit attempt (valid project_id + cross-team team_id) -> 403
    let (multi_key_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
            json!({
                "object_type": "Opportunity",
                "semantic_scopes": {
                    "project_id": proj_a1.id.to_string(),
                    "team_id": team_b.id.to_string()
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(multi_key_st, StatusCode::FORBIDDEN);

    // P1-1: project-scope escalation to sibling proj_a2 -> 403, and random UUID -> uniform 403 (no 404 oracle)
    for bad_proj in [proj_a2.id, Uuid::new_v4()] {
        let (st, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
                json!({
                    "object_type": "Opportunity",
                    "semantic_scopes": { "project_id": bad_proj.to_string() }
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);
    }

    // P1-3: oversized filter (>16 KiB) rejected with 400 before contacting Foundry
    let huge_filter = json!({ "blob": "x".repeat(20_000) });
    let (huge_filter_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
            json!({
                "object_type": "Opportunity",
                "filter": huge_filter
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(huge_filter_st, StatusCode::BAD_REQUEST);

    // P1-4: Unicode case-folding dedup ("É1" vs "é1" collapses to 1 row matching Postgres lower())
    let (uni_st, uni_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
            json!({ "object_type": "Opportunity" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(uni_st, StatusCode::OK, "unicode sync failed: {uni_body}");
    assert_eq!(uni_body["created_count"], json!(1));

    // P1-3: oversized item properties (>64 KiB) rejected with 502 Bad Gateway
    {
        let mut objs = foundry_state.objects.lock().await;
        *objs = vec![json!({
            "ref": { "type": "Opportunity", "id": "huge-1" },
            "revision": 1,
            "properties": { "name": "Too Large", "blob": "y".repeat(70_000) }
        })];
    }
    let (huge_prop_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
            json!({ "object_type": "Opportunity" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(huge_prop_st, StatusCode::BAD_GATEWAY);

    // P2-3: source patched to status = "archived" cannot be synced
    let (arch_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/semantic-sources/{}", proj_source.id),
            json!({ "status": "archived" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(arch_st, StatusCode::OK);
    let (arch_sync_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", proj_source.id),
            json!({ "object_type": "Opportunity" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(arch_sync_st, StatusCode::BAD_REQUEST);

    // Phase 8 hardening #2: verify teardown_prepared_streamable_http_mcp_call sends HTTP DELETE
    let teardowns_before = foundry_state.teardown_sessions.lock().await.len();
    let cfg = crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config(&active_server.config)
        .expect("cfg");
    let trace = crate::mcp_gateway::StreamableHttpMcpTraceContext::default();
    let prepared = crate::mcp_gateway::prepare_streamable_http_mcp_call(
        cfg,
        "query_ontology",
        &json!({ "query": { "type": "Opportunity" } }),
        &crate::mcp_identity::McpIdentity::Service(Some(&bearer)),
        &trace,
    )
    .await
    .expect("prepare");
    crate::mcp_gateway::teardown_prepared_streamable_http_mcp_call(
        prepared,
        &crate::mcp_identity::McpIdentity::Service(Some(&bearer)),
        &trace,
    )
    .await;
    let teardowns_after = foundry_state.teardown_sessions.lock().await.len();
    assert_eq!(
        teardowns_after,
        teardowns_before + 1,
        "pre-commit teardown must send MCP session DELETE"
    );

    foundry_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
#[ignore = "requires live postgres MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_foundry_bridge_persists_projections_and_enforces_rls() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _allowed_hosts_guard = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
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

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "p8b-a"), (tenant_b, "p8b-b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(format!("Phase8B Tenant {label}"))
            .bind(format!("phase8b-{label}-{}", tid.simple()))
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

    let initial_objects = vec![json!({
        "ref": { "type": "Opportunity", "id": "pg-opp-1" },
        "revision": 1,
        "properties": { "name": "PG Live Opportunity", "stage": "Proposal" }
    })];
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(None, initial_objects).await;

    let build_pg_state = |tenant_id: Uuid| {
        let mut s = test_state_with_worker(Arc::new(InlineExecutionWorker));
        s.store = StoreBackend::Postgres(pool.clone());
        s.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
        s.tenant_id = tenant_id;
        s.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
        s.mcp_gateway_config = None;
        s
    };

    let state_1 = build_pg_state(tenant_a);
    let app_1 = build_router(state_1.clone());

    let req = |method: &str, uri: &str, tenant_id: Uuid, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-bridge-admin")
            .header("x-mdn-agents-tenant-id", tenant_id.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid pg tenant req")
    };

    let team_a =
        create_bridge_test_team(app_1.clone(), Some(tenant_a), "PG Bridge A", "pg-bridge-a").await;
    let team_b =
        create_bridge_test_team(app_1.clone(), Some(tenant_b), "PG Bridge B", "pg-bridge-b").await;

    let server_a: McpServerRecord = request_json(
        app_1.clone(),
        req(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            tenant_a,
            json!({
                "name": "pg-foundry-a",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology", "ontology_record_trace_correlation"]
            }),
        ),
    )
    .await;

    let server_b: McpServerRecord = request_json(
        app_1.clone(),
        req(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_b.id),
            tenant_b,
            json!({
                "name": "pg-foundry-b",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology"]
            }),
        ),
    )
    .await;

    let source_a: SemanticSource = request_json(
        app_1.clone(),
        req(
            "POST",
            "/api/semantic-sources",
            tenant_a,
            json!({
                "source_type": "mcp_source",
                "source_uri": format!("mcp://pg-foundry/{}/opp", tenant_a),
                "display_name": "PG Tenant A Opportunities",
                "owner_type": "team",
                "owner_id": team_a.id,
                "metadata": {
                    "mcp_server_id": server_a.id,
                    "default_semantic_scopes": { "domain_scope": "pg-crm" }
                }
            }),
        ),
    )
    .await;

    let source_b: SemanticSource = request_json(
        app_1.clone(),
        req(
            "POST",
            "/api/semantic-sources",
            tenant_b,
            json!({
                "source_type": "mcp_source",
                "source_uri": format!("mcp://pg-foundry/{}/opp", tenant_b),
                "display_name": "PG Tenant B Opportunities",
                "owner_type": "team",
                "owner_id": team_b.id,
                "metadata": {
                    "mcp_server_id": server_b.id,
                    "default_semantic_scopes": { "domain_scope": "pg-crm" }
                }
            }),
        ),
    )
    .await;

    // Initial sync in Tenant A
    let (sync_a1_status, sync_a1) = request_value(
        app_1.clone(),
        req(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source_a.id),
            tenant_a,
            json!({ "object_type": "Opportunity" }),
        ),
    )
    .await;
    assert_eq!(sync_a1_status, StatusCode::OK, "sync_a1 failed: {sync_a1}");
    assert_eq!(sync_a1["created_count"], json!(1));
    assert_eq!(sync_a1["updated_count"], json!(0));

    // Re-sync in Tenant A after revision bump -> updates in place in Postgres
    {
        let mut objs = foundry_state.objects.lock().await;
        *objs = vec![json!({
            "ref": { "type": "Opportunity", "id": "pg-opp-1" },
            "revision": 2,
            "properties": { "name": "PG Live Opportunity v2", "stage": "ClosedWon" }
        })];
    }
    let (sync_a2_status, sync_a2) = request_value(
        app_1.clone(),
        req(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source_a.id),
            tenant_a,
            json!({ "object_type": "Opportunity" }),
        ),
    )
    .await;
    assert_eq!(sync_a2_status, StatusCode::OK, "sync_a2 failed: {sync_a2}");
    assert_eq!(sync_a2["created_count"], json!(0));
    assert_eq!(sync_a2["updated_count"], json!(1));
    assert_eq!(
        sync_a2["objects"][0]["title"],
        json!("PG Live Opportunity v2")
    );

    // Tenant B RLS: cannot sync Tenant A's source, and can independently sync its own source!
    let (cross_sync_status, _) = request_value(
        app_1.clone(),
        req(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source_a.id),
            tenant_b,
            json!({ "object_type": "Opportunity" }),
        ),
    )
    .await;
    assert_eq!(cross_sync_status, StatusCode::NOT_FOUND);

    let (sync_b_status, sync_b) = request_value(
        app_1.clone(),
        req(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source_b.id),
            tenant_b,
            json!({ "object_type": "Opportunity" }),
        ),
    )
    .await;
    assert_eq!(sync_b_status, StatusCode::OK, "sync_b failed: {sync_b}");
    assert_eq!(sync_b["created_count"], json!(1));

    // Simulate API restart: fresh AppState on Postgres, verify Tenant A workflow trace + ContextPacket!
    let state_2 = build_pg_state(tenant_a);
    let app_2 = build_router(state_2.clone());

    let (grant_status, _) = request_value(
        app_2.clone(),
        req(
            "POST",
            &format!("/api/teams/{}/provider-access", team_a.id),
            tenant_a,
            json!({ "provider_name": "mock", "model_allowlist": ["mock-1"] }),
        ),
    )
    .await;
    assert_eq!(grant_status, StatusCode::OK);

    let agent_a: Agent = request_json(
        app_2.clone(),
        req(
            "POST",
            "/api/agents",
            tenant_a,
            json!({
                "name": "PG Restart Agent",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Verify restart ContextPacket",
                "semantic_scopes": { "domain_scope": "pg-crm" },
                "tools": ["mcp.call"]
            }),
        ),
    )
    .await;
    let env_a: Environment = request_json(
        app_2.clone(),
        req(
            "POST",
            "/api/environments",
            tenant_a,
            json!({ "name": "pg-bridge-env", "kind": "local", "config": {} }),
        ),
    )
    .await;
    let wf_def_a: WorkflowDefinition = request_json(
        app_2.clone(),
        req(
            "POST",
            "/api/workflow-definitions",
            tenant_a,
            json!({
                "name": "PG Bridge Workflow",
                "entrypoint": "run",
                "default_agent_id": agent_a.id,
                "default_environment_id": env_a.id,
                "release_state": "released"
            }),
        ),
    )
    .await;
    let wf_run_a: WorkflowRun = request_json(
        app_2.clone(),
        req(
            "POST",
            "/api/workflow-runs",
            tenant_a,
            json!({ "workflow_definition_id": wf_def_a.id, "title": "PG Trace Run" }),
        ),
    )
    .await;

    // ContextPacket after restart retrieves Tenant A's projected Foundry object (and NOT Tenant B's!)
    let pg_session_a: Session = request_json(
        app_2.clone(),
        req(
            "POST",
            "/api/sessions",
            tenant_a,
            json!({
                "agent_id": agent_a.id,
                "environment_id": env_a.id,
                "title": "PG Restart Context Session"
            }),
        ),
    )
    .await;
    let (pkt_status, pkt) = request_value(
        app_2.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/sessions/{}/context-packet", pg_session_a.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-bridge-admin")
            .header("x-mdn-agents-tenant-id", tenant_a.to_string())
            .body(Body::empty())
            .expect("pg context packet req"),
    )
    .await;
    assert_eq!(pkt_status, StatusCode::OK, "pg packet failed: {pkt}");
    let retrieved = pkt["retrieved_objects"]
        .as_array()
        .expect("retrieved_objects");
    assert_eq!(retrieved.len(), 1);
    assert_eq!(retrieved[0]["title"], json!("PG Live Opportunity v2"));
    assert_eq!(retrieved[0]["source_id"], json!(source_a.id));

    // Tenant A workflow trace correlation succeeds and Tenant B cannot correlate Tenant A's run
    let (pg_trace_status, pg_trace) = request_value(
        app_2.clone(),
        req(
            "POST",
            &format!(
                "/api/workflow-runs/{}/foundry-trace-correlation",
                wf_run_a.id
            ),
            tenant_a,
            json!({ "mcp_server_id": server_a.id, "request_id": "pg-action-1" }),
        ),
    )
    .await;
    assert_eq!(
        pg_trace_status,
        StatusCode::OK,
        "pg trace failed: {pg_trace}"
    );
    assert_eq!(
        pg_trace["external_run_id"],
        json!(format!("mdn-agents:workflow_run:{}", wf_run_a.id))
    );

    let (cross_trace_status, _) = request_value(
        app_2.clone(),
        req(
            "POST",
            &format!(
                "/api/workflow-runs/{}/foundry-trace-correlation",
                wf_run_a.id
            ),
            tenant_b,
            json!({ "mcp_server_id": server_b.id, "request_id": "pg-action-1" }),
        ),
    )
    .await;
    assert_eq!(cross_trace_status, StatusCode::NOT_FOUND);

    foundry_handle.abort();
}

#[tokio::test]
async fn foundry_impact_plan_and_evolve_auto_routes_affected_agents_and_records_bundle_gate() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-impact-secret-token".to_string();
    let (foundry_addr, mock_state, server_handle) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), vec![]).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-impact-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-impact-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let team_a = create_bridge_test_team(app.clone(), None, "Impact Team A", "impact-team-a").await;
    let team_b = create_bridge_test_team(app.clone(), None, "Impact Team B", "impact-team-b").await;

    for tid in [team_a.id, team_b.id] {
        state
            .create_provider_access(
                tid,
                CreateProviderAccess {
                    provider_name: "mock".to_string(),
                    model_allowlist: vec!["mock-1".to_string()],
                },
            )
            .await
            .expect("grant mock provider access");
    }

    let (sec_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "foundry-impact-jwt",
                "path": "mcp/foundry-impact",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team_a.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "mdn-foundry-impact",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-impact#bearer_token",
                    "pinned_ontology": "CatalogOps"
                },
                "tool_allowlist": [
                    "ontology_analyze_change_impact",
                    "ontology_record_bundle_evaluation"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent_affected: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Dispatch Coordinator Agent",
                "kind": "assistant",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Coordinate reroutes",
                "tools": ["file.read"],
                "mcp_server_ids": [server.id],
                "semantic_scopes": {
                    "foundry_rids": ["rid.mdn.foundry.main.function.CatalogOps.ScoreDelayRisk"]
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let _agent_unrelated: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Billing Agent",
                "kind": "assistant",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Handle invoices",
                "tools": ["file.read"],
                "mcp_server_ids": [server.id],
                "semantic_scopes": {
                    "foundry_rids": ["rid.mdn.foundry.main.object-type.CatalogOps.Invoice"]
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // The API refuses a server of another team. A stored agent can still have one.
    let agent_team_b = state
        .create_agent(
            serde_json::from_value(json!({
                "name": "Cross Team Agent",
                "kind": "assistant",
                "team_id": team_b.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Other team",
                "tools": ["file.read"],
                "mcp_server_ids": [server.id],
                "semantic_scopes": {
                    "foundry_rids": ["rid.mdn.foundry.main.function.CatalogOps.ScoreDelayRisk"]
                }
            }))
            .expect("create agent input"),
        )
        .await
        .expect("create cross-team agent");

    // Passing eval dataset with baseline run for affected agent
    let dataset_pass = state
        .create_eval_dataset(CreateEvalDataset {
            name: "Reroute Regression Suite".to_string(),
            description: Some("Tests reroute policy invariants".to_string()),
        })
        .await
        .expect("create passing dataset");
    state
        .create_eval_case(
            dataset_pass.id,
            CreateEvalCase {
                input: json!({
                    "final_answer": "Reroute approved with delay risk evidence and audit trail.",
                    "foundry_rids": ["rid.mdn.foundry.main.action.CatalogOps.ApproveReroute"]
                }),
                expected: Some(json!({ "contains": ["evidence", "audit"] })),
                grading_policy: json!({ "kind": "final_answer" }),
            },
        )
        .await
        .expect("create passing case");
    let baseline_run = state
        .create_eval_run(
            dataset_pass.id,
            CreateEvalRun {
                agent_id: agent_affected.id,
                ..Default::default()
            },
        )
        .await
        .expect("create baseline run");

    // 1. Dry-run impact plan matches ONLY (agent_affected, dataset_pass)
    let (plan_status, plan) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/eval/foundry-impact-plan")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "impact-admin")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "changed_functions": ["ScoreDelayRisk"]
                })
                .to_string(),
            ))
            .expect("impact plan req"),
    )
    .await;
    assert_eq!(plan_status, StatusCode::OK, "impact plan failed: {plan}");
    assert_eq!(
        plan["impact_digest"],
        json!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    );
    let targets = plan["matched_targets"].as_array().expect("matched_targets");
    assert_eq!(targets.len(), 1, "expected only 1 matched target: {plan}");
    assert_eq!(targets[0]["agent_id"], json!(agent_affected.id));
    assert_eq!(
        targets[0]["agent_rid"],
        json!(agents_agent_rid(agent_affected.id))
    );
    assert_eq!(targets[0]["dataset_id"], json!(dataset_pass.id));
    assert_eq!(targets[0]["baseline_eval_run_id"], json!(baseline_run.id));

    // 2. Execute impact-driven Evolve and post server-verified bundle evaluation attestation
    let (exec_status, exec_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/eval/foundry-impact-evolve")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "impact-admin")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "changed_functions": ["ScoreDelayRisk"],
                    "min_score": 1.0,
                    "bundle_digest": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "policy": "agent_regression_gate",
                    "record_bundle_evaluation": true
                })
                .to_string(),
            ))
            .expect("impact evolve req"),
    )
    .await;
    assert_eq!(
        exec_status,
        StatusCode::OK,
        "impact evolve failed: {exec_body}"
    );
    assert_eq!(exec_body["overall_passed"], json!(true));
    assert_eq!(exec_body["bundle_evaluation_recorded"], json!(true));
    assert_eq!(
        exec_body["foundry_bundle_response"]["bundleState"],
        json!("evaluated")
    );

    // Verify Foundry mock received both analyze_change_impact and record_bundle_evaluation with impact metadata
    let calls = mock_state.calls.lock().await.clone();
    let eval_call = calls
        .iter()
        .rev()
        .find(|c| c.tool_name.as_deref() == Some("ontology_record_bundle_evaluation"))
        .expect("ontology_record_bundle_evaluation call");
    let eval_args = eval_call.arguments.as_ref().expect("eval args");
    assert_eq!(eval_args["passed"], json!(true));
    assert_eq!(eval_args["evaluatorKind"], json!("agent_eval"));
    assert_eq!(
        eval_args["summary"]["impact_digest"],
        json!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    );
    assert_eq!(
        eval_args["summary"]["matched_agent_rids"],
        json!([agents_agent_rid(agent_affected.id)])
    );

    // 3. Fail-closed: zero matched targets refuses to attest bundle evaluation (409 Conflict)
    // even if caller attempts to pass require_matched_targets: false
    let (empty_status, _) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/eval/foundry-impact-evolve")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "impact-admin")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "changed_functions": ["NoMatchingFn"],
                    "bundle_digest": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "policy": "agent_regression_gate",
                    "record_bundle_evaluation": true,
                    "require_matched_targets": false
                })
                .to_string(),
            ))
            .expect("empty coverage req"),
    )
    .await;
    assert_eq!(empty_status, StatusCode::CONFLICT);

    // 4. Fail-closed: explicit cross-team target_agent_ids is rejected (403 Forbidden)
    let (cross_team_status, _) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/eval/foundry-impact-plan")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "impact-admin")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "changed_functions": ["ScoreDelayRisk"],
                    "target_agent_ids": [agent_team_b.id]
                })
                .to_string(),
            ))
            .expect("cross-team impact req"),
    )
    .await;
    assert_eq!(cross_team_status, StatusCode::FORBIDDEN);

    // 5. Failing eval case records passed=false to Foundry gate
    let dataset_fail = state
        .create_eval_dataset(CreateEvalDataset {
            name: "Failing Reroute Suite".to_string(),
            description: None,
        })
        .await
        .expect("create failing dataset");
    state
        .create_eval_case(
            dataset_fail.id,
            CreateEvalCase {
                input: json!({
                    "final_answer": "Reroute approved without required proof.",
                    "foundry_rids": ["rid.mdn.foundry.main.action.CatalogOps.ApproveReroute"]
                }),
                expected: Some(json!({ "contains": ["mandatory_audit_token"] })),
                grading_policy: json!({ "kind": "final_answer" }),
            },
        )
        .await
        .expect("create failing case");

    let (fail_exec_status, fail_exec_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/eval/foundry-impact-evolve")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "impact-admin")
            .body(Body::from(
                json!({
                    "mcp_server_id": server.id,
                    "changed_functions": ["ScoreDelayRisk"],
                    "dataset_ids": [dataset_fail.id],
                    "min_score": 1.0,
                    "bundle_digest": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "policy": "agent_regression_gate",
                    "record_bundle_evaluation": true
                })
                .to_string(),
            ))
            .expect("failing impact evolve req"),
    )
    .await;
    assert_eq!(
        fail_exec_status,
        StatusCode::OK,
        "failing impact evolve err: {fail_exec_body}"
    );
    assert_eq!(fail_exec_body["overall_passed"], json!(false));
    assert_eq!(fail_exec_body["bundle_evaluation_recorded"], json!(true));
    assert_eq!(
        fail_exec_body["foundry_bundle_response"]["bundleState"],
        json!("draft")
    );

    server_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn stage2_unified_bundle_and_proposal_only_ai_fde_orchestrate_end_to_end() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-fde-secret-token".to_string();
    let (foundry_addr, mock_state, server_handle) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), vec![]).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-fde-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-fde-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let team = create_bridge_test_team(app.clone(), None, "FDE Team", "fde-team").await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider");

    let (sec_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "foundry-fde-jwt",
                "path": "mcp/foundry-fde",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "mdn-foundry-fde",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-fde#bearer_token",
                    "pinned_ontology": "CatalogOps"
                },
                "tool_allowlist": [
                    "ontology_list_resources",
                    "ontology_analyze_change_impact",
                    "ontology_compare_sample_builds",
                    "ontology_create_candidate_bundle",
                    "ontology_record_bundle_evaluation"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "FDE Dispatch Agent",
                "kind": "assistant",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Coordinate reroutes",
                "tools": ["file.read"],
                "mcp_server_ids": [server.id],
                "semantic_scopes": {
                    "foundry_rids": ["rid.mdn.foundry.main.function.CatalogOps.ScoreDelayRisk"]
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let policy_rev: PolicyRevision = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/policy/revisions",
            json!({
                "name": "fde-strict-policy",
                "body": { "approval_tools": ["shell.exec"] }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let dataset = state
        .create_eval_dataset(CreateEvalDataset {
            name: "FDE Reroute Suite".to_string(),
            description: None,
        })
        .await
        .expect("create dataset");
    state
        .create_eval_case(
            dataset.id,
            CreateEvalCase {
                input: json!({
                    "final_answer": "Verified reroute with evidence and audit trail.",
                    "foundry_rids": ["rid.mdn.foundry.main.action.CatalogOps.ApproveReroute"]
                }),
                expected: Some(json!({ "contains": ["evidence", "audit"] })),
                grading_policy: json!({ "kind": "final_answer" }),
            },
        )
        .await
        .expect("create case");

    // 1. Direct Unified Cross-Repo CandidateBundle creation
    let (bundle_status, bundle_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/foundry-unified-bundle",
            json!({
                "mcp_server_id": server.id,
                "name": "unified-catalog-release-1",
                "ontology_release": "rel-catalog-v1",
                "agent_ids": [agent.id],
                "policy_revision_ids": [policy_rev.id]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        bundle_status,
        StatusCode::OK,
        "unified bundle failed: {bundle_body}"
    );
    assert_eq!(
        bundle_body["bundle_digest"],
        json!("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
    );
    assert_eq!(
        bundle_body["bundle_rid"],
        json!(
            "rid.mdn.foundry.main.candidate-bundle.eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
        )
    );
    let artifacts = bundle_body["external_artifacts"]
        .as_object()
        .expect("external_artifacts object");
    assert_eq!(artifacts.len(), 2);

    // Negative: extra_artifacts cannot spoof reserved 'agent:' or 'policy:' aliases (400 Bad Request)
    let (spoof_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/foundry-unified-bundle",
            json!({
                "mcp_server_id": server.id,
                "name": "spoof-attempt",
                "ontology_release": "rel-catalog-v1",
                "agent_ids": [agent.id],
                "extra_artifacts": [{
                    "alias": format!("agent:{}", agent.id),
                    "rid": "rid.mdn.foundry.main.compute-endpoint.00000000-0000-4000-8000-000000000099",
                    "kind": "compute_endpoint",
                    "version": "1.0.0",
                    "digest": "1111111111111111111111111111111111111111111111111111111111111111"
                }]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(spoof_status, StatusCode::BAD_REQUEST);

    // 2a. Fail-closed: FDE refuses to record a bundle gate attestation when staging an unactivated draft policy_revision
    let (draft_pol_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Draft policy gate rejection test",
                "goal": "Ensure unactivated draft policies cannot be attested as evaluated",
                "changed_functions": ["ScoreDelayRisk"],
                "policy_revision_ids": [policy_rev.id],
                "create_candidate_bundle": true,
                "run_impact_evolve": true,
                "policy": "fde_agent_gate",
                "min_score": 1.0
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(draft_pol_status, StatusCode::CONFLICT);

    // 2b. Proposal-Only AI FDE end-to-end: Catalog -> Impact -> Sample Diff -> Unified Bundle -> Evolve Gate -> awaiting_human_approval
    let (fde_status, fde_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Upgrade ScoreDelayRisk model and verify dispatch agents",
                "goal": "Stage unified release bundle and verify regression safety before human approval",
                "changed_functions": ["ScoreDelayRisk"],
                "sample_diff": {
                    "baseline_pipeline_id": Uuid::new_v4(),
                    "candidate_pipeline_id": Uuid::new_v4(),
                    "input_snapshots": { "raw": Uuid::new_v4() }
                },
                "create_candidate_bundle": true,
                "run_impact_evolve": true,
                "policy": "fde_agent_gate",
                "min_score": 1.0
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        fde_status,
        StatusCode::OK,
        "fde proposal failed: {fde_body}"
    );
    assert_eq!(fde_body["approval_required"], json!(true));
    assert_eq!(fde_body["status"], json!("awaiting_human_approval"));
    assert_eq!(fde_body["catalog_resource_count"], json!(2));
    assert_eq!(
        fde_body["sample_diff_digest"],
        json!("dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd")
    );
    assert_eq!(
        fde_body["unified_bundle"]["bundle_digest"],
        json!("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
    );
    assert_eq!(fde_body["evolve_result"]["overall_passed"], json!(true));
    assert_eq!(
        fde_body["evolve_result"]["bundle_evaluation_recorded"],
        json!(true)
    );

    // Verify FDE NEVER invoked any activate/publish tool
    let called_tools: Vec<String> = mock_state
        .calls
        .lock()
        .await
        .iter()
        .filter_map(|c| c.tool_name.clone())
        .collect();
    assert!(
        called_tools
            .iter()
            .all(|t| !t.contains("activate") && !t.contains("publish"))
    );

    server_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn foundry_dependency_crud_and_cross_repo_impact_eval_linkage_end_to_end() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-jwt-impact-secret-phase1".to_string();

    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), Vec::new()).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-impact-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-impact-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team_a = create_bridge_test_team(app.clone(), None, "Impact Alpha", "impact-alpha").await;
    let team_b = create_bridge_test_team(app.clone(), None, "Impact Beta", "impact-beta").await;

    for tid in [team_a.id, team_b.id] {
        state
            .create_provider_access(
                tid,
                CreateProviderAccess {
                    provider_name: "mock".to_string(),
                    model_allowlist: vec!["mock-1".to_string()],
                },
            )
            .await
            .expect("grant mock provider access");
    }

    let (sec_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "foundry-impact-jwt",
                "path": "mcp/foundry-impact",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team_a.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    // Server WITH ontology_analyze_change_impact allowlisted
    let gov_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "mdn-foundry-impact",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-impact#bearer_token",
                    "pinned_ontology": "OperationForge",
                    "pinned_organization_id": "acme-corp"
                },
                "tool_allowlist": ["ontology_analyze_change_impact"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Server WITHOUT ontology_analyze_change_impact allowlisted
    let unallowlisted_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "mdn-foundry-no-impact",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-impact#bearer_token",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent_a: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Order Risk Agent",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Evaluate order risks",
                "tools": ["mcp.call"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent_b: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Other Team Agent",
                "team_id": team_b.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Other team",
                "tools": ["mcp.call"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let wf_impacted: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Order Risk Review Workflow",
                "entrypoint": "review_order",
                "default_agent_id": agent_a.id,
                "eval_gate_refs": ["Order Gate Suite"],
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let wf_other_team: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Team B Workflow",
                "entrypoint": "run",
                "default_agent_id": agent_b.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Fail-closed validations on dependency registration
    let (bad_pin_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": gov_server.id,
                "ontology_name": "WrongOntology",
                "target_kind": "workflow_definition",
                "target_id": wf_impacted.id,
                "resource_kind": "function",
                "resource_ref": "calcRisk"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_pin_status, StatusCode::BAD_REQUEST);

    let (bad_prop_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": gov_server.id,
                "target_kind": "workflow_definition",
                "target_id": wf_impacted.id,
                "resource_kind": "property",
                "resource_ref": "MissingDotProperty"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_prop_status, StatusCode::BAD_REQUEST);

    let (cross_team_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": gov_server.id,
                "target_kind": "workflow_definition",
                "target_id": wf_other_team.id,
                "resource_kind": "function",
                "resource_ref": "calcRisk"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cross_team_status, StatusCode::FORBIDDEN);

    // 2. Create 4 EvalDatasets covering every linkage path + 1 unrelated control dataset
    let create_passing_dataset = |name: &'static str, extra_input: Value| {
        let app = app.clone();
        async move {
            let ds: EvalDataset = request_json(
                app.clone(),
                json_request_with_headers(
                    "POST",
                    "/api/eval/datasets",
                    json!({ "name": name }),
                    &[("x-mdn-agents-roles", "admin")],
                ),
            )
            .await;
            let (case_status, _) = request_value(
                app,
                json_request_with_headers(
                    "POST",
                    &format!("/api/eval/datasets/{}/cases", ds.id),
                    json!({
                        "input": extra_input,
                        "expected": { "required_tools": ["mcp.call"] },
                        "grading_policy": { "kind": "tool_selection" }
                    }),
                    &[("x-mdn-agents-roles", "admin")],
                ),
            )
            .await;
            assert_eq!(case_status, StatusCode::OK);
            ds
        }
    };

    let ds_gate = create_passing_dataset("Order Gate Suite", json!({ "tool": "mcp.call" })).await;
    let ds_traj = create_passing_dataset(
        "Captured Order Trajectories",
        json!({
            "tool": "mcp.call",
            "source": { "workflow_definition_id": wf_impacted.id }
        }),
    )
    .await;
    let ds_direct =
        create_passing_dataset("ApproveOrder Direct Eval", json!({ "tool": "mcp.call" })).await;
    let ds_advisory =
        create_passing_dataset("RiskTier Advisory Eval", json!({ "tool": "mcp.call" })).await;
    let ds_unrelated = create_passing_dataset(
        "ShippingAddress Unrelated Eval",
        json!({ "tool": "mcp.call" }),
    )
    .await;

    // Register dependencies (omitting ontology_name defaults to pinned_ontology "OperationForge")
    let dep_wf: FoundryOntologyDependency = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": gov_server.id,
                "target_kind": "workflow_definition",
                "target_id": wf_impacted.id,
                "resource_kind": "function",
                "resource_ref": "calcRisk"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(dep_wf.ontology_name, "OperationForge");

    // Duplicate binding rejected with 409 Conflict
    let (dup_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": gov_server.id,
                "target_kind": "workflow_definition",
                "target_id": wf_impacted.id,
                "resource_kind": "function",
                "resource_ref": "calcRisk"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(dup_status, StatusCode::CONFLICT);

    let dep_direct: FoundryOntologyDependency = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": gov_server.id,
                "target_kind": "eval_dataset",
                "target_id": ds_direct.id,
                "resource_kind": "action",
                "resource_ref": "approveOrder",
                "required_for_gate": true,
                "policy_name": "agent_regression"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let dep_advisory: FoundryOntologyDependency = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": gov_server.id,
                "target_kind": "eval_dataset",
                "target_id": ds_advisory.id,
                "resource_kind": "property",
                "resource_ref": "Order.riskTier",
                "required_for_gate": false
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let dep_unrelated: FoundryOntologyDependency = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": gov_server.id,
                "target_kind": "eval_dataset",
                "target_id": ds_unrelated.id,
                "resource_kind": "property",
                "resource_ref": "Order.shippingAddress",
                "required_for_gate": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // List with filters
    let listed: Vec<FoundryOntologyDependency> = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/foundry/dependencies?mcp_server_id={}&ontology_name=OperationForge&target_kind=eval_dataset",
                gov_server.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("list deps req"),
    )
    .await;
    assert_eq!(listed.len(), 3);
    assert!(listed.iter().any(|d| d.id == dep_direct.id));
    assert!(listed.iter().any(|d| d.id == dep_advisory.id));
    assert!(listed.iter().any(|d| d.id == dep_unrelated.id));

    // 3. Unallowlisted server is rejected fail-closed
    let (denied_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": unallowlisted_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(denied_status, StatusCode::FORBIDDEN);

    // 4. Dry-run cross-repo impact analysis (trigger_evals = false)
    let (impact_status, impact) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "source_fields": ["orders.amount_cents"],
                "bundle_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(impact_status, StatusCode::OK, "impact failed: {impact}");
    assert_eq!(impact["ontology_name"], json!("OperationForge"));
    assert_eq!(impact["pinned_organization_id"], json!("acme-corp"));
    assert_eq!(impact["impacted_workflows"].as_array().unwrap().len(), 1);
    assert_eq!(
        impact["impacted_workflows"][0]["workflow_definition_id"],
        json!(wf_impacted.id)
    );

    let matched_ds = impact["required_eval_datasets"].as_array().unwrap();
    let matched_ids: Vec<String> = matched_ds
        .iter()
        .map(|d| d["dataset_id"].as_str().unwrap().to_string())
        .collect();
    assert!(matched_ids.contains(&ds_gate.id.to_string()));
    assert!(matched_ids.contains(&ds_traj.id.to_string()));
    assert!(matched_ids.contains(&ds_direct.id.to_string()));
    assert!(matched_ids.contains(&ds_advisory.id.to_string()));
    assert!(
        !matched_ids.contains(&ds_unrelated.id.to_string()),
        "unrelated Order.shippingAddress dependency must NOT match"
    );

    let direct_entry = matched_ds
        .iter()
        .find(|d| d["dataset_id"] == json!(ds_direct.id))
        .unwrap();
    assert_eq!(direct_entry["required_for_gate"], json!(true));
    assert_eq!(direct_entry["policy_names"], json!(["agent_regression"]));

    assert_eq!(impact["gate_summary"]["impacted_workflow_count"], json!(1));
    assert_eq!(impact["gate_summary"]["required_dataset_count"], json!(3));
    assert_eq!(impact["gate_summary"]["advisory_dataset_count"], json!(1));
    assert_eq!(impact["gate_summary"]["missing_count"], json!(3));
    assert_eq!(
        impact["gate_summary"]["all_required_evals_passed"],
        json!(false)
    );

    // Verify wire call carried pinned _ontology and _organization
    let calls = foundry_state.calls.lock().await.clone();
    let impact_call = calls
        .iter()
        .find(|c| c.tool_name.as_deref() == Some("ontology_analyze_change_impact"))
        .expect("impact call recorded");
    let call_args = impact_call.arguments.as_ref().unwrap();
    assert_eq!(call_args["_ontology"], json!("OperationForge"));
    assert_eq!(call_args["_organization"], json!("acme-corp"));
    assert_eq!(
        call_args["changedProperties"],
        json!([{ "objectType": "Order", "property": "totalAmount" }])
    );

    // 5. trigger_evals = true WITHOUT default_agent_id: workflow-linked datasets use wf.default_agent_id,
    //    but direct-only dataset ds_direct fails closed as skipped_missing_agent!
    let bundle_base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let (partial_status, partial) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "bundle_digest": bundle_base,
                "trigger_evals": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        partial_status,
        StatusCode::OK,
        "partial trigger failed: {partial}"
    );
    assert_eq!(partial["gate_summary"]["triggered_count"], json!(3));
    assert_eq!(partial["gate_summary"]["passed_count"], json!(2));
    assert_eq!(partial["gate_summary"]["missing_count"], json!(1));
    assert_eq!(
        partial["gate_summary"]["all_required_evals_passed"],
        json!(false)
    );
    let skipped = partial["triggered_eval_runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["dataset_id"] == json!(ds_direct.id))
        .unwrap();
    assert_eq!(skipped["status"], json!("skipped_missing_agent"));
    assert_eq!(skipped["passed"], json!(false));

    // 6. trigger_evals = true WITH default_agent_id + Bearer echo redaction check
    foundry_state
        .echo_bearer_in_trace_response
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (full_status, full) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "bundle_digest": bundle_base,
                "trigger_evals": true,
                "default_agent_id": agent_a.id,
                "min_score": 0.8
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(full_status, StatusCode::OK, "full trigger failed: {full}");
    assert!(
        !full.to_string().contains(&bearer),
        "bearer token leaked in impact response!"
    );
    // When echo_bearer is true, affectedFunctions has "calcRisk-<redacted>", so direct action:approveOrder still matches!
    assert!(
        full["foundry_impact"]["affected_functions"]
            .to_string()
            .contains("<redacted>")
    );
    assert_eq!(full["gate_summary"]["required_dataset_count"], json!(1));
    assert_eq!(full["gate_summary"]["triggered_count"], json!(1));
    assert_eq!(full["gate_summary"]["passed_count"], json!(1));
    assert_eq!(
        full["gate_summary"]["all_required_evals_passed"],
        json!(true)
    );

    // Reset echo flag and run full trigger with all 3 required datasets passing
    foundry_state
        .echo_bearer_in_trace_response
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let (all_pass_status, all_pass) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "bundle_digest": bundle_base,
                "trigger_evals": true,
                "default_agent_id": agent_a.id,
                "min_score": 0.8
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        all_pass_status,
        StatusCode::OK,
        "all_pass failed: {all_pass}"
    );
    assert_eq!(all_pass["gate_summary"]["required_dataset_count"], json!(3));
    assert_eq!(all_pass["gate_summary"]["triggered_count"], json!(3));
    assert_eq!(all_pass["gate_summary"]["passed_count"], json!(3));
    assert_eq!(all_pass["gate_summary"]["failed_count"], json!(0));
    assert_eq!(all_pass["gate_summary"]["stale_count"], json!(0));
    assert_eq!(all_pass["gate_summary"]["missing_count"], json!(0));
    assert_eq!(
        all_pass["gate_summary"]["all_required_evals_passed"],
        json!(true)
    );

    // 6a. P1 regression: trigger_evals = true WITHOUT bundle_digest or ontology_release MUST fail closed
    //     as stale (candidate_identity_unpinned) and cannot report all_required_evals_passed = true.
    let (unpinned_trig_status, unpinned_trig) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "trigger_evals": true,
                "default_agent_id": agent_a.id,
                "min_score": 0.8
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        unpinned_trig_status,
        StatusCode::OK,
        "unpinned trigger failed: {unpinned_trig}"
    );
    assert_eq!(unpinned_trig["gate_summary"]["passed_count"], json!(0));
    assert_eq!(unpinned_trig["gate_summary"]["stale_count"], json!(3));
    assert_eq!(
        unpinned_trig["gate_summary"]["all_required_evals_passed"],
        json!(false)
    );
    assert!(
        unpinned_trig["required_eval_datasets"][0]["evidence_mismatch_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r.as_str() == Some("candidate_identity_unpinned"))
    );

    // 6b. P1-01: Candidate-bound eval evidence verification.
    //     Trigger V1 evals bound to bundle_v1 + release_v1.
    let bundle_v1 = "1111111111111111111111111111111111111111111111111111111111111111";
    let bundle_v2 = "2222222222222222222222222222222222222222222222222222222222222222";
    let (v1_trig_status, v1_trig) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "bundle_digest": bundle_v1,
                "ontology_release": "rel-v1",
                "trigger_evals": true,
                "default_agent_id": agent_a.id,
                "min_score": 0.8
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        v1_trig_status,
        StatusCode::OK,
        "v1 trigger failed: {v1_trig}"
    );
    assert_eq!(
        v1_trig["gate_summary"]["all_required_evals_passed"],
        json!(true)
    );
    let v1_first_ev = &v1_trig["triggered_eval_runs"][0]["evaluation_evidence"];
    assert_eq!(v1_first_ev["candidate_bundle_digest"], json!(bundle_v1));
    assert_eq!(v1_first_ev["ontology_release"], json!("rel-v1"));
    assert!(
        v1_first_ev["dataset_revision"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    assert!(
        v1_first_ev["evaluation_suite_digest"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    assert_eq!(v1_first_ev["execution_result"], json!("completed"));

    // Dry-run for the SAME V1 candidate matches the bound V1 evidence and passes.
    let (v1_dry_status, v1_dry) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "bundle_digest": bundle_v1,
                "ontology_release": "rel-v1",
                "trigger_evals": false,
                "min_score": 0.8
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(v1_dry_status, StatusCode::OK, "v1 dry-run failed: {v1_dry}");
    assert_eq!(v1_dry["gate_summary"]["passed_count"], json!(3));
    assert_eq!(v1_dry["gate_summary"]["stale_count"], json!(0));
    assert_eq!(v1_dry["gate_summary"]["missing_count"], json!(0));
    assert_eq!(
        v1_dry["gate_summary"]["all_required_evals_passed"],
        json!(true)
    );

    // Dry-run for Ontology V2 MUST NOT reuse V1's passing run: marks all 3 required datasets stale!
    let (v2_dry_status, v2_dry) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "bundle_digest": bundle_v2,
                "ontology_release": "rel-v2",
                "trigger_evals": false,
                "min_score": 0.8
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(v2_dry_status, StatusCode::OK, "v2 dry-run failed: {v2_dry}");
    assert_eq!(v2_dry["gate_summary"]["passed_count"], json!(0));
    assert_eq!(v2_dry["gate_summary"]["stale_count"], json!(3));
    assert_eq!(v2_dry["gate_summary"]["missing_count"], json!(0));
    assert_eq!(
        v2_dry["gate_summary"]["all_required_evals_passed"],
        json!(false)
    );
    let v2_req_entry = v2_dry["required_eval_datasets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["dataset_id"] == json!(ds_direct.id))
        .unwrap();
    assert_eq!(v2_req_entry["evidence_status"], json!("stale"));
    assert!(
        v2_req_entry["latest_eval_run_id"].as_str().is_some(),
        "latest historical run kept for reference"
    );
    assert!(
        v2_req_entry["matched_eval_run_id"].is_null(),
        "stale historical run must not be matched"
    );
    let mismatch_reasons: Vec<String> = v2_req_entry["evidence_mismatch_reasons"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .map(ToString::to_string)
        .collect();
    assert!(mismatch_reasons.contains(&"candidate_bundle_digest_mismatch".to_string()));
    assert!(mismatch_reasons.contains(&"ontology_release_mismatch".to_string()));

    // Dry-run without bundle_digest or ontology_release MUST NOT reuse historical runs either.
    let (unpinned_status, unpinned) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/impact-analysis",
            json!({
                "mcp_server_id": gov_server.id,
                "changed_properties": [{ "object_type": "Order", "property": "totalAmount" }],
                "trigger_evals": false,
                "min_score": 0.8
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        unpinned_status,
        StatusCode::OK,
        "unpinned dry-run failed: {unpinned}"
    );
    assert_eq!(unpinned["gate_summary"]["stale_count"], json!(3));
    assert_eq!(
        unpinned["gate_summary"]["all_required_evals_passed"],
        json!(false)
    );

    // 7. Delete dependency and verify audit logs
    let (del_status, deleted) = request_value(
        app.clone(),
        Request::builder()
            .method("DELETE")
            .uri(format!("/api/foundry/dependencies/{}", dep_wf.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("delete dep req"),
    )
    .await;
    assert_eq!(del_status, StatusCode::OK, "delete failed: {deleted}");
    assert_eq!(deleted["id"], json!(dep_wf.id));

    let audits = state.list_audit_logs(None).await.expect("list audit logs");
    assert!(
        audits
            .iter()
            .any(|a| a.action == "foundry.dependency_registered")
    );
    assert!(
        audits
            .iter()
            .any(|a| a.action == "foundry.dependency_deleted")
    );
    assert!(audits.iter().any(|a| a.action == "foundry.impact_analyzed"));

    foundry_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
#[ignore = "requires live postgres MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_foundry_ontology_dependencies_enforce_tenant_rls() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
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

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "imp-a"), (tenant_b, "imp-b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(format!("Impact Tenant {label}"))
            .bind(format!("impact-{label}-{}", tid.simple()))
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

    let build_pg_state = |default_tenant: Uuid| {
        let mut s = test_state_with_worker(Arc::new(InlineExecutionWorker));
        s.store = StoreBackend::Postgres(pool.clone());
        s.execution_queue = ExecutionQueue::postgres(pool.clone(), default_tenant);
        s.tenant_id = default_tenant;
        s.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
        s.mcp_gateway_config = None;
        s
    };

    let state = build_pg_state(tenant_a);
    let app = build_router(state.clone());

    let req = |method: &str, uri: &str, tid: Uuid, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-impact-admin")
            .header("x-mdn-agents-tenant-id", tid.to_string())
            .body(Body::from(body.to_string()))
            .expect("pg req")
    };

    let team_a =
        create_bridge_test_team(app.clone(), Some(tenant_a), "PG Impact A", "pg-imp-a").await;
    let server_a: McpServerRecord = request_json(
        app.clone(),
        req(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            tenant_a,
            json!({
                "name": "pg-foundry-imp-a",
                "transport": "streamable_http",
                "config": {
                    "endpoint": "https://foundry.example.internal/mcp",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["ontology_analyze_change_impact"]
            }),
        ),
    )
    .await;
    let ds_a: EvalDataset = request_json(
        app.clone(),
        req(
            "POST",
            "/api/eval/datasets",
            tenant_a,
            json!({ "name": "PG Impact Eval A" }),
        ),
    )
    .await;

    let dep_a: FoundryOntologyDependency = request_json(
        app.clone(),
        req(
            "POST",
            "/api/foundry/dependencies",
            tenant_a,
            json!({
                "mcp_server_id": server_a.id,
                "target_kind": "eval_dataset",
                "target_id": ds_a.id,
                "resource_kind": "action",
                "resource_ref": "approveOrder"
            }),
        ),
    )
    .await;

    // Duplicate rejected by Postgres unique index (23505 -> 409)
    let (dup_status, _) = request_value(
        app.clone(),
        req(
            "POST",
            "/api/foundry/dependencies",
            tenant_a,
            json!({
                "mcp_server_id": server_a.id,
                "target_kind": "eval_dataset",
                "target_id": ds_a.id,
                "resource_kind": "action",
                "resource_ref": "approveOrder"
            }),
        ),
    )
    .await;
    assert_eq!(dup_status, StatusCode::CONFLICT);

    // Tenant B cannot see or delete Tenant A's dependency
    let list_b: Vec<FoundryOntologyDependency> = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/foundry/dependencies")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-impact-admin")
            .header("x-mdn-agents-tenant-id", tenant_b.to_string())
            .body(Body::empty())
            .expect("list b"),
    )
    .await;
    assert!(list_b.is_empty());

    let (del_b_status, _) = request_value(
        app.clone(),
        Request::builder()
            .method("DELETE")
            .uri(format!("/api/foundry/dependencies/{}", dep_a.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-impact-admin")
            .header("x-mdn-agents-tenant-id", tenant_b.to_string())
            .body(Body::empty())
            .expect("del b"),
    )
    .await;
    assert_eq!(del_b_status, StatusCode::NOT_FOUND);

    // Verify FORCE ROW LEVEL SECURITY at the Postgres catalog level
    let (rls_enabled, rls_forced): (bool, bool) = sqlx::query_as(
        "SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = 'foundry_ontology_dependencies'",
    )
    .fetch_one(&pool)
    .await
    .expect("pg_class rls check");
    assert!(rls_enabled && rls_forced);
}

#[tokio::test]
async fn semantic_projection_ttl_expiry_and_dependent_quote_revision_drift_gate_actions() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-jwt-p28-ttl-drift-secret".to_string();
    let initial_objects = vec![
        json!({
            "ref": { "type": "Order", "id": "ord-1" },
            "revision": 1,
            "ontologyRelease": "rel-catalog-v1",
            "properties": { "name": "Enterprise Order #1", "quoteId": "quote-1", "total": 120000 }
        }),
        json!({
            "ref": { "type": "Quote", "id": "quote-1" },
            "revision": 2,
            "ontologyRelease": "rel-catalog-v1",
            "properties": { "name": "Enterprise Quote #1", "discountBps": 500, "total": 120000 }
        }),
    ];
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), initial_objects).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-p28-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-p28-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team_a = create_bridge_test_team(app.clone(), None, "P28 Team A", "p28-team-a").await;
    state
        .create_provider_access(
            team_a.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider access");

    let (sec_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "p28-foundry-jwt",
                "path": "mcp/foundry-p28",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team_a.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    let foundry_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "mdn-foundry-p28",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-p28#bearer_token",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology", "apply_ontology_action"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let source: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/OperationForge/Commerce",
                "display_name": "Commerce Projections",
                "owner_type": "team",
                "owner_id": team_a.id,
                "freshness": { "max_staleness_secs": 1800 },
                "metadata": {
                    "mcp_server_id": foundry_server.id,
                    "default_semantic_scopes": { "domain_scope": "commerce" }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Sync Order + Quote with configured max_staleness_secs (inherited from source.freshness = 1800s)
    let (sync_status, sync_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "object_type": "Order",
                "limit_per_page": 10
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sync_status, StatusCode::OK, "sync failed: {sync_body}");
    assert_eq!(sync_body["max_staleness_secs"], json!(1800));
    assert_eq!(
        sync_body["source"]["freshness"]["max_staleness_secs"],
        json!(1800)
    );
    assert!(sync_body["source"]["freshness"]["observed_at"].is_string());
    assert!(sync_body["source"]["freshness"]["valid_until"].is_string());

    let synced_objs = sync_body["objects"].as_array().expect("synced objects");
    let order_obj = synced_objs
        .iter()
        .find(|o| o["content"]["foundry_ref"]["id"] == json!("ord-1"))
        .expect("ord-1 synced");
    let quote_obj = synced_objs
        .iter()
        .find(|o| o["content"]["foundry_ref"]["id"] == json!("quote-1"))
        .expect("quote-1 synced");

    let order_id = Uuid::parse_str(order_obj["id"].as_str().expect("order id")).expect("uuid");
    let quote_id = Uuid::parse_str(quote_obj["id"].as_str().expect("quote id")).expect("uuid");

    assert_eq!(order_obj["provenance"]["source_revision"], json!("1"));
    assert_eq!(quote_obj["provenance"]["source_revision"], json!("2"));
    assert_eq!(
        quote_obj["provenance"]["release_id"],
        json!("rel-catalog-v1")
    );
    assert_eq!(quote_obj["provenance"]["max_staleness_secs"], json!(1800));
    assert!(quote_obj["provenance"]["observed_at"].is_string());
    assert!(quote_obj["provenance"]["valid_until"].is_string());

    // Link Order --depends_on--> Quote
    let (link_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-links",
            json!({
                "from_entity_type": "semantic_object",
                "from_entity_id": order_id.to_string(),
                "relation_type": "depends_on",
                "to_entity_type": "semantic_object",
                "to_entity_id": quote_id.to_string()
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(link_status, StatusCode::OK);

    // Pre-action check passes when both Order and dependent Quote are fresh and revisions match live Foundry
    let (pre_ok_status, pre_ok) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/pre-action-check",
            json!({
                "mcp_server_id": foundry_server.id,
                "action_name": "ApproveOrder",
                "dependency_object_ids": [order_id]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(pre_ok_status, StatusCode::OK, "pre_ok failed: {pre_ok}");
    assert_eq!(pre_ok["status"], json!("passed"));
    assert_eq!(pre_ok["evaluated_object_count"], json!(2));
    assert_eq!(pre_ok["live_verified_object_count"], json!(2));

    // Create agent & session bound to foundry_server
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Commerce Order Agent",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Execute governed commerce actions",
                "semantic_scopes": { "domain_scope": "commerce" },
                "tools": ["mcp.call"],
                "mcp_server_ids": [foundry_server.id]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let env: Environment = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/environments",
            json!({ "name": "p28-env", "kind": "local", "config": {} }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "environment_id": env.id,
                "title": "Approve Order Session"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // -------------------------------------------------------------------------
    // Case A: Dependent Quote revision changes in Foundry (2 -> 3) while Order
    // revision stays 1 -> blocks pre-action check AND mcp.call apply_ontology_action!
    // -------------------------------------------------------------------------
    {
        let mut objs = foundry_state.objects.lock().await;
        *objs = vec![
            json!({
                "ref": { "type": "Order", "id": "ord-1" },
                "revision": 1,
                "ontologyRelease": "rel-catalog-v1",
                "properties": { "name": "Enterprise Order #1", "quoteId": "quote-1", "total": 120000 }
            }),
            json!({
                "ref": { "type": "Quote", "id": "quote-1" },
                "revision": 3,
                "ontologyRelease": "rel-catalog-v1",
                "properties": { "name": "Enterprise Quote #1 (Repriced)", "discountBps": 0, "total": 140000 }
            }),
        ];
    }

    let (pre_drift_status, pre_drift) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/pre-action-check",
            json!({
                "mcp_server_id": foundry_server.id,
                "action_name": "ApproveOrder",
                "dependency_object_ids": [order_id]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(pre_drift_status, StatusCode::CONFLICT);
    assert_eq!(pre_drift["status"], json!("blocked"));
    assert_eq!(pre_drift["blocked_object_count"], json!(1));
    assert_eq!(pre_drift["blockers"][0]["id"], json!(quote_id));
    assert_eq!(
        pre_drift["blockers"][0]["expected_source_revision"],
        json!("2")
    );
    assert_eq!(
        pre_drift["blockers"][0]["actual_source_revision"],
        json!("3")
    );
    assert!(
        pre_drift["blockers"][0]["reasons"]
            .as_array()
            .expect("reasons")
            .contains(&json!("source_revision_drift"))
    );

    let (drift_exec_status, drift_exec_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session.id,
                "args": {
                    "server": "mdn-foundry-p28",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "ApproveOrder",
                        "requestId": "req-drift-blocked",
                        "input": {
                            "order": { "type": "Order", "id": "ord-1" }
                        }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        drift_exec_status,
        StatusCode::FORBIDDEN,
        "expected dependent Quote revision drift to block apply_ontology_action: {drift_exec_err}"
    );
    assert!(
        drift_exec_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("source_revision_drift"),
        "expected source_revision_drift in error: {drift_exec_err}"
    );

    // -------------------------------------------------------------------------
    // Case B: Re-sync so revisions match (Quote rev 3), then expire Quote's
    // valid_until while stored DB column remains 'current' and sync stops!
    // -------------------------------------------------------------------------
    let (resync_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "object_type": "Order",
                "max_staleness_secs": 600
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(resync_status, StatusCode::OK);

    // Build a ContextPacket BEFORE TTL expires so packet snapshot has stored freshness='current'
    let (pkt_status, pkt_before) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/sessions/{}/context-packet", session.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("context packet req"),
    )
    .await;
    assert_eq!(pkt_status, StatusCode::OK);
    let pkt_id = Uuid::parse_str(pkt_before["id"].as_str().expect("pkt id")).expect("uuid");

    // Simulate wall-clock passing beyond valid_until WITHOUT touching stored freshness ('current')
    let expired_valid_until = (Utc::now() - ChronoDuration::seconds(45)).to_rfc3339();
    if let StoreBackend::Memory(inner) = &state.store {
        let mut guard = inner.write().await;
        let stored_quote = guard
            .semantic_objects
            .get_mut(&quote_id)
            .expect("quote in memory store");
        assert_eq!(stored_quote.freshness, "current");
        stored_quote.provenance["valid_until"] = json!(expired_valid_until);
        if let Some(pkt) = guard.context_packets.get_mut(&pkt_id) {
            for ro in &mut pkt.retrieved_objects {
                if ro.id == quote_id {
                    assert_eq!(ro.freshness, "current");
                    ro.provenance["valid_until"] = json!(expired_valid_until);
                }
            }
        }
    }

    // Readback on SemanticObject dynamically degrades freshness to 'stale'!
    let (read_quote_status, read_quote) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/semantic-objects/{quote_id}"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("get quote"),
    )
    .await;
    assert_eq!(read_quote_status, StatusCode::OK);
    assert_eq!(
        read_quote["freshness"],
        json!("stale"),
        "SemanticObject readback must dynamically surface stale when valid_until <= now"
    );

    // ContextPacket gate blocks with freshness_ttl_expired!
    let gate_after_ttl = crate::evaluate_semantic_context_gate(
        &state,
        &agent,
        None,
        &ExecuteTool {
            session_id: session.id,
            args: json!({}),
            task_grant_id: None,
        },
        "high",
        "requires_approval",
    )
    .await
    .expect("gate eval")
    .expect("gate value");
    assert_eq!(gate_after_ttl["status"], json!("blocked"));
    let quote_blocker = gate_after_ttl["blockers"]
        .as_array()
        .expect("blockers")
        .iter()
        .find(|b| b["id"] == json!(quote_id))
        .expect("quote blocker");
    assert_eq!(quote_blocker["freshness"], json!("stale"));
    assert!(
        quote_blocker["reasons"]
            .as_array()
            .expect("reasons")
            .contains(&json!("freshness_ttl_expired"))
    );

    // Executing apply_ontology_action on Order also fails closed due to expired dependent Quote!
    let (ttl_exec_status, ttl_exec_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session.id,
                "args": {
                    "server": "mdn-foundry-p28",
                    "tool": "apply_ontology_action",
                    "dependency_object_ids": [order_id],
                    "args": {
                        "action": "ApproveOrder",
                        "requestId": "req-ttl-blocked",
                        "input": { "orderId": "ord-1" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ttl_exec_status, StatusCode::FORBIDDEN);
    assert!(
        ttl_exec_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("freshness_ttl_expired"),
        "expected freshness_ttl_expired in error: {ttl_exec_err}"
    );

    // Verify ZERO apply_ontology_action calls ever reached MDN Foundry!
    let action_calls = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|c| c.tool_name.as_deref() == Some("apply_ontology_action"))
        .count();
    assert_eq!(action_calls, 0);

    foundry_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn persistent_fde_proposals_crud_four_eyes_approve_continue_reject_and_cancel() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-jwt-iv2-fde-lifecycle-secret".to_string();
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), Vec::new()).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-iv2-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-iv2-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let org: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({ "name": "FDE Lifecycle Org", "slug": "fde-lifecycle-org" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team_a: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org.id),
            json!({ "name": "FDE Team A", "slug": "fde-team-a" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team_b: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org.id),
            json!({ "name": "FDE Team B", "slug": "fde-team-b" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let proj_a: Project = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/projects", team_a.id),
            json!({ "name": "FDE Project A", "slug": "fde-proj-a" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Enroll team-scoped approver in team_a and viewer in team_b
    for (sub, role, tid) in [
        ("fde-approver-bob", "approver", team_a.id),
        ("fde-op-alice", "operator", team_a.id),
        ("fde-viewer-other", "viewer", team_b.id),
    ] {
        let (ms, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/organizations/{}/memberships", org.id),
                json!({ "user_id": sub, "role": role, "team_id": tid }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(ms, StatusCode::OK);
    }

    state
        .create_provider_access(
            team_a.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider");

    let (sec_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "iv2-foundry-jwt",
                "path": "mcp/foundry-iv2",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team_a.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            json!({
                "name": "mdn-foundry-fde",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-iv2#bearer_token",
                    "pinned_ontology": "CatalogOps",
                    "pinned_organization_id": "acme-corp"
                },
                "tool_allowlist": [
                    "ontology_list_resources",
                    "ontology_analyze_change_impact",
                    "ontology_compare_sample_builds",
                    "ontology_create_candidate_bundle",
                    "ontology_record_bundle_evaluation"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Dispatch Coordinator Agent",
                "team_id": team_a.id,
                "project_id": proj_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Coordinate dispatch reroutes",
                "semantic_scopes": {
                    "domain_scope": "logistics",
                    "foundry_rids": ["rid.mdn.foundry.main.function.CatalogOps.ScoreDelayRisk"]
                },
                "tools": ["file.read", "mcp.call"],
                "mcp_server_ids": [server.id]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "Dispatch Regression Suite" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let _: EvalCase = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", dataset.id),
            json!({
                "input": { "task": "verify dispatch tools" },
                "expected": { "required_tools": ["file.read", "mcp.call"] },
                "grading_policy": { "kind": "tool_selection" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let _: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({ "agent_id": agent.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let env: Environment = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/environments",
            json!({ "name": "fde-env", "kind": "local", "config": {} }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "environment_id": env.id,
                "title": "FDE Synthesis Session"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Create persistent FDE proposal as 'fde-author-alice' with create_work_item + session artifact
    let (create_status, created) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "project_id": proj_a.id,
                "create_work_item": true,
                "session_id": session.id,
                "title": "Harden ScoreDelayRisk threshold and verify Dispatch agent",
                "goal": "Stage unified CandidateBundle and require four-eyes human approval before continuation",
                "changed_functions": ["ScoreDelayRisk"],
                "target_agent_ids": [agent.id],
                "dataset_ids": [dataset.id],
                "input_samples": { "sample_shipment_ids": ["shp-101", "shp-102"] },
                "generated_changes": { "ontology_patch": "ScoreDelayRisk v2" },
                "sample_diff": {
                    "baseline_pipeline_id": Uuid::new_v4(),
                    "candidate_pipeline_id": Uuid::new_v4(),
                    "input_snapshots": { "shipments": Uuid::new_v4() }
                },
                "create_candidate_bundle": true,
                "run_impact_evolve": true,
                "policy": "fde_agent_gate",
                "min_score": 1.0
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "fde-author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(create_status, StatusCode::OK, "create failed: {created}");
    let prop_id = Uuid::parse_str(created["id"].as_str().expect("id")).expect("uuid");
    assert_eq!(created["proposal_id"], json!(prop_id));
    assert_eq!(created["status"], json!("awaiting_human_approval"));
    assert_eq!(created["approval_required"], json!(true));
    assert!(created["work_item_id"].is_string());
    assert!(created["generated_changes"]["session_artifact_id"].is_string());

    // 2. List & Get readback + cross-team RBAC isolation
    let (list_status, listed) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/fde/proposals?team_id={}&status=awaiting_human_approval",
                team_a.id
            ))
            .header("x-mdn-agents-roles", "approver")
            .header("x-mdn-agents-subject", "fde-approver-bob")
            .body(Body::empty())
            .expect("list fde"),
    )
    .await;
    assert_eq!(list_status, StatusCode::OK);
    assert_eq!(listed.as_array().expect("list").len(), 1);

    let (other_team_list_status, other_team_listed) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/fde/proposals")
            .header("x-mdn-agents-roles", "viewer")
            .header("x-mdn-agents-subject", "fde-viewer-other")
            .body(Body::empty())
            .expect("list other"),
    )
    .await;
    assert_eq!(other_team_list_status, StatusCode::OK);
    assert!(other_team_listed.as_array().expect("empty").is_empty());

    let (other_get_status, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/fde/proposals/{prop_id}"))
            .header("x-mdn-agents-roles", "viewer")
            .header("x-mdn-agents-subject", "fde-viewer-other")
            .body(Body::empty())
            .expect("get other"),
    )
    .await;
    assert_eq!(other_get_status, StatusCode::FORBIDDEN);

    // 3. Cannot continue BEFORE approval (409) & creator self-approval fails closed under four-eyes (403)!
    let (premature_cont_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/continue"),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(premature_cont_status, StatusCode::CONFLICT);

    let (self_approve_status, self_approve_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            json!({ "comment": "trying to self-approve" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "fde-author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(self_approve_status, StatusCode::FORBIDDEN);
    assert!(
        self_approve_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("four-eyes")
    );

    // 4. Separate human approver ('fde-approver-bob') approves -> status == 'approved'
    let (approve_status, approved) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            json!({ "comment": "Reviewed impact & sample diff; approved for verified continuation" }),
            &[
                ("x-mdn-agents-roles", "approver"),
                ("x-mdn-agents-subject", "fde-approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(approve_status, StatusCode::OK, "approve failed: {approved}");
    assert_eq!(approved["status"], json!("approved"));
    assert_eq!(approved["approved_by"], json!("fde-approver-bob"));

    // 5. Continue verifies unified CandidateBundle + live Foundry readback -> status == 'completed'
    let (cont_status, completed) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/continue"),
            json!({ "note": "Finalize staged delivery verification" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "fde-release-eng"),
            ],
        ),
    )
    .await;
    assert_eq!(cont_status, StatusCode::OK, "continue failed: {completed}");
    assert_eq!(completed["status"], json!("completed"));
    assert_eq!(completed["delivery_readback"]["verified"], json!(true));
    assert_eq!(
        completed["delivery_readback"]["auto_activated"],
        json!(false)
    );
    assert_eq!(
        completed["delivery_readback"]["customer_grade"],
        json!(false)
    );
    assert_eq!(
        completed["delivery_readback"]["bundle_digest"],
        json!("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
    );
    assert_eq!(
        completed["delivery_readback"]["live_foundry_release"],
        json!("rel-catalog-v1")
    );
    assert!(
        !completed["delivery_readback"]["eval_suite_digests"]
            .as_array()
            .expect("eval_suite_digests")
            .is_empty()
    );

    // Terminal completed proposal rejects cancel with 409
    let (cancel_completed_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/cancel"),
            json!({ "cancel_reason": "too late" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cancel_completed_status, StatusCode::CONFLICT);

    // 6. Reject lifecycle (awaiting_human_approval -> rejected) & Cancel lifecycle (awaiting_human_approval -> cancelled)
    let (_, prop_to_reject) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Proposal to reject",
                "goal": "Test rejection transition",
                "changed_functions": ["ScoreDelayRisk"],
                "run_impact_evolve": false
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "fde-author-alice"),
            ],
        ),
    )
    .await;
    let reject_id = prop_to_reject["id"].as_str().expect("reject_id");
    let (rej_status, rejected) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{reject_id}/reject"),
            json!({ "reason": "Sample build threshold needs recalibration" }),
            &[
                ("x-mdn-agents-roles", "approver"),
                ("x-mdn-agents-subject", "fde-approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(rej_status, StatusCode::OK);
    assert_eq!(rejected["status"], json!("rejected"));
    assert_eq!(rejected["rejected_by"], json!("fde-approver-bob"));

    let (_, prop_to_cancel) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Proposal to cancel",
                "goal": "Test operator cancellation",
                "changed_functions": ["ScoreDelayRisk"],
                "run_impact_evolve": false
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "fde-author-alice"),
            ],
        ),
    )
    .await;
    let cancel_id = prop_to_cancel["id"].as_str().expect("cancel_id");
    let (canc_status, cancelled) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{cancel_id}/cancel"),
            json!({ "cancel_reason": "Superseded by newer ontology revision" }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("x-mdn-agents-subject", "fde-op-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(canc_status, StatusCode::OK);
    assert_eq!(cancelled["status"], json!("cancelled"));
    assert_eq!(
        cancelled["cancel_reason"],
        json!("Superseded by newer ontology revision")
    );

    // Ensure zero activate/publish tools were called across the entire lifecycle
    let called_tools: Vec<String> = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter_map(|c| c.tool_name.clone())
        .collect();
    assert!(
        called_tools
            .iter()
            .all(|t| !t.contains("activate") && !t.contains("publish"))
    );

    foundry_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn pre_action_gate_verifies_dependency_against_recorded_source_server_not_action_server() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-jwt-cross-server-dep-secret".to_string();

    // Server A (PricingOntology): hosts Quote quo-100 (synced at rev 2, later drifts to rev 4)
    let server_a_objects = vec![json!({
        "ref": { "type": "Quote", "id": "quo-100" },
        "revision": 2,
        "ontologyRelease": "rel-pricing-v1",
        "properties": { "name": "Quote 100", "total": 90000 }
    })];
    let (addr_a, state_a, handle_a) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), server_a_objects).await;

    // Server B (ExecutionOntology): hosts Order ord-100 AND a decoy Quote quo-100 still at rev 2!
    // Allows both query_ontology and apply_ontology_action.
    let server_b_objects = vec![
        json!({
            "ref": { "type": "Order", "id": "ord-100" },
            "revision": 1,
            "ontologyRelease": "rel-exec-v1",
            "properties": { "name": "Order 100", "quoteId": "quo-100" }
        }),
        json!({
            "ref": { "type": "Quote", "id": "quo-100" },
            "revision": 2,
            "ontologyRelease": "rel-pricing-v1",
            "properties": { "name": "Stale Decoy Quote on Server B", "total": 90000 }
        }),
    ];
    let (addr_b, state_b, handle_b) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), server_b_objects).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-cross-srv-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-cross-srv-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "CrossSrv Team", "crosssrv-team").await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider");

    let _ = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "crosssrv-jwt",
                "path": "mcp/foundry-crosssrv",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let server_a: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "foundry-pricing-a",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{addr_a}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-crosssrv#bearer_token",
                    "pinned_ontology": "PricingOntology"
                },
                "tool_allowlist": ["query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let server_b: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "foundry-exec-b",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{addr_b}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-crosssrv#bearer_token",
                    "pinned_ontology": "ExecutionOntology"
                },
                "tool_allowlist": ["query_ontology", "apply_ontology_action"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let source_a: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/PricingOntology/Quotes",
                "display_name": "Pricing Quotes Source",
                "owner_type": "team",
                "owner_id": team.id,
                "metadata": {
                    "mcp_server_id": server_a.id,
                    "default_semantic_scopes": { "domain_scope": "commerce" }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let source_b: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/ExecutionOntology/Orders",
                "display_name": "Execution Orders Source",
                "owner_type": "team",
                "owner_id": team.id,
                "metadata": {
                    "mcp_server_id": server_b.id,
                    "default_semantic_scopes": { "domain_scope": "commerce" }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let (_, sync_a) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source_a.id),
            json!({ "object_type": "Quote" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let quote_id = Uuid::parse_str(sync_a["objects"][0]["id"].as_str().expect("quote id")).unwrap();

    let (_, sync_b) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source_b.id),
            json!({ "object_type": "Order" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let order_id = sync_b["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["content"]["foundry_ref"]["id"] == json!("ord-100"))
        .and_then(|o| o["id"].as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
        .expect("order id");

    // Link Order (Server B) --depends_on--> Quote (Server A)
    let (link_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-links",
            json!({
                "from_entity_type": "semantic_object",
                "from_entity_id": order_id.to_string(),
                "relation_type": "depends_on",
                "to_entity_type": "semantic_object",
                "to_entity_id": quote_id.to_string()
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(link_st, StatusCode::OK);

    // Mutate Quote on Server A to revision 4 (while Server B's decoy Quote stays at revision 2!)
    *state_a.objects.lock().await = vec![json!({
        "ref": { "type": "Quote", "id": "quo-100" },
        "revision": 4,
        "ontologyRelease": "rel-pricing-v1",
        "properties": { "name": "Quote 100 Repriced", "total": 135000 }
    })];

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Cross-Server Order Agent",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Execute orders",
                "tools": ["mcp.call"],
                "mcp_server_ids": [server_b.id],
                "semantic_scopes": { "domain_scope": "commerce" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({ "agent_id": agent.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Action on Server B MUST verify Quote against Server A (NOT Server B!) and block on rev 4 != 2!
    let (exec_st, exec_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session.id,
                "args": {
                    "server": "foundry-exec-b",
                    "tool": "apply_ontology_action",
                    "dependency_object_ids": [order_id],
                    "args": {
                        "action": "ApproveOrder",
                        "requestId": "req-cross-srv-1",
                        "input": { "orderId": "ord-100" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(exec_st, StatusCode::FORBIDDEN, "{exec_err}");
    assert!(
        exec_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("source_revision_drift"),
        "expected source_revision_drift from Server A: {exec_err}"
    );
    assert_eq!(
        state_b
            .calls
            .lock()
            .await
            .iter()
            .filter(|c| c.tool_name.as_deref() == Some("apply_ontology_action"))
            .count(),
        0
    );

    // Also verify fail-closed when Server A is deactivated: must NOT silently skip live verification or fall back to Server B!
    *state_a.objects.lock().await = vec![json!({
        "ref": { "type": "Quote", "id": "quo-100" },
        "revision": 2,
        "ontologyRelease": "rel-pricing-v1",
        "properties": { "name": "Quote 100", "total": 90000 }
    })];
    if let StoreBackend::Memory(inner) = &state.store {
        let mut guard = inner.write().await;
        guard.mcp_servers.get_mut(&server_a.id).unwrap().status = "disabled".to_string();
    }
    let (disabled_st, disabled_err) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session.id,
                "args": {
                    "server": "foundry-exec-b",
                    "tool": "apply_ontology_action",
                    "dependency_object_ids": [order_id],
                    "args": {
                        "action": "ApproveOrder",
                        "requestId": "req-cross-srv-disabled",
                        "input": { "orderId": "ord-100" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(disabled_st, StatusCode::FORBIDDEN, "{disabled_err}");
    assert!(
        disabled_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("live_foundry_verification_unavailable"),
        "expected fail-closed live_foundry_verification_unavailable when source Server A is disabled: {disabled_err}"
    );

    handle_a.abort();
    handle_b.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn fde_proposal_continue_rejects_missing_ontology_release_readback_fail_closed() {
    use axum::response::IntoResponse;
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    // Mock Foundry MCP server whose ontology_list_resources can toggle whether ontologyRelease is omitted or present
    let omit_release = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let omit_for_srv = omit_release.clone();
    let foundry_router = Router::new()
        .route(
            "/mcp",
            axum::routing::post(move |Json(body): Json<Value>| {
                let omit_release = omit_for_srv.clone();
                async move {
                    let method = body["method"].as_str().unwrap_or_default();
                    let id = body.get("id").cloned().unwrap_or(json!(1));
                    match method {
                        "initialize" => {
                            let mut resp = Json(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocolVersion": "2025-06-18",
                                    "capabilities": { "tools": {} },
                                    "serverInfo": { "name": "fde-omit-rel-mock", "version": "0.10.0" }
                                }
                            }))
                            .into_response();
                            resp.headers_mut().insert(
                                "mcp-session-id",
                                axum::http::HeaderValue::from_static("fde-omit-sess"),
                            );
                            resp
                        }
                        "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                        "tools/call" => {
                            let tool = body["params"]["name"].as_str().unwrap_or_default();
                            let payload = match tool {
                                "ontology_analyze_change_impact" => json!({
                                    "ontology": "CatalogOps",
                                    "ontologyRelease": "rel-expected-v9",
                                    "affectedProperties": [],
                                    "affectedObjectTypes": ["Shipment"],
                                    "affectedDataSources": [],
                                    "affectedPipelineIds": [],
                                    "affectedDerivedProperties": [],
                                    "affectedInterfaces": [],
                                    "affectedFunctions": ["ScoreDelayRisk"],
                                    "affectedActions": [],
                                    "affectedAgentProfiles": [],
                                    "affectedProcesses": [],
                                    "affectedDecisionPolicies": [],
                                    "affectedAutomationRules": [],
                                    "affectedRids": ["rid.mdn.foundry.main.function.CatalogOps.ScoreDelayRisk"]
                                }),
                                "ontology_list_resources" => {
                                    if omit_release.load(std::sync::atomic::Ordering::SeqCst) {
                                        // Omits ontologyRelease!
                                        json!({ "items": [{ "kind": "function", "name": "ScoreDelayRisk" }] })
                                    } else {
                                        json!({
                                            "ontologyRelease": "rel-expected-v9",
                                            "items": [{ "kind": "function", "name": "ScoreDelayRisk" }]
                                        })
                                    }
                                }
                                _ => json!({}),
                            };
                            Json(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "content": [{ "type": "text", "text": payload.to_string() }] }
                            }))
                            .into_response()
                        }
                        _ => StatusCode::OK.into_response(),
                    }
                }
            })
            .delete(|| async { StatusCode::NO_CONTENT }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let foundry_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, foundry_router).await;
    });

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "FDE Rel Team", "fde-rel-team").await;
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "fde-omit-rel-server",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{addr}/mcp"),
                    "pinned_ontology": "CatalogOps"
                },
                "tool_allowlist": ["ontology_analyze_change_impact", "ontology_list_resources"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let (create_st, prop) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "FDE Release Verification Gate",
                "goal": "Ensure continuation fails closed if ontologyRelease cannot be read back",
                "changed_functions": ["ScoreDelayRisk"],
                "ontology_release": "rel-expected-v9",
                "run_impact_evolve": false
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(create_st, StatusCode::OK, "{prop}");
    let prop_id = prop["id"].as_str().unwrap();

    let (app_st, app_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            json!({ "comment": "Approved by separate reviewer" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(app_st, StatusCode::OK, "{app_err}");

    // 1. When Foundry readback omits ontologyRelease, continuation MUST fail closed (409 Conflict) and stay 'approved'!
    let (cont_missing_st, cont_missing_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/continue"),
            json!({ "note": "Should fail closed when ontologyRelease is absent" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cont_missing_st, StatusCode::CONFLICT, "{cont_missing_err}");
    assert!(
        cont_missing_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("omitted ontologyRelease"),
        "expected omitted ontologyRelease message: {cont_missing_err}"
    );
    let (_, still_approved) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/fde/proposals/{prop_id}"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(still_approved["status"], json!("approved"));

    // 2. Once Foundry returns matching ontologyRelease='rel-expected-v9', continuation succeeds!
    omit_release.store(false, std::sync::atomic::Ordering::SeqCst);
    let (cont_ok_st, cont_ok) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/continue"),
            json!({ "note": "Verified with explicit ontologyRelease readback" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cont_ok_st, StatusCode::OK, "{cont_ok}");
    assert_eq!(cont_ok["status"], json!("completed"));
    assert_eq!(
        cont_ok["delivery_readback"]["live_foundry_release"],
        json!("rel-expected-v9")
    );

    foundry_handle.abort();
}

#[tokio::test]
async fn approved_non_mcp_tool_rechecks_dependency_gate_and_task_grant_pins_context_packet() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-jwt-postapproval-pin-secret".to_string();
    let initial_objects = vec![json!({
        "ref": { "type": "Quote", "id": "quo-pin-1" },
        "revision": 1,
        "ontologyRelease": "rel-pin-v1",
        "properties": { "name": "Pinned Quote #1", "total": 50000 }
    })];
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(Some(bearer.clone()), initial_objects).await;
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-pin-token".to_string(), bearer.clone()).await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-pin-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "PinGate Team", "pingate-team").await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider");
    let _ = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "pingate-jwt",
                "path": "mcp/foundry-pingate",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "foundry-pingate",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/foundry-pingate#bearer_token",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology", "apply_ontology_action"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let source: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/OperationForge/Quotes",
                "display_name": "PinGate Quotes",
                "owner_type": "team",
                "owner_id": team.id,
                "metadata": {
                    "mcp_server_id": server.id,
                    "default_semantic_scopes": { "domain_scope": "commerce" }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let (_, sync1) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({ "object_type": "Quote", "max_staleness_secs": 600 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let quote_id = Uuid::parse_str(sync1["objects"][0]["id"].as_str().unwrap()).unwrap();

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "PinGate Agent",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Execute governed actions",
                "tools": ["shell.exec", "mcp.call"],
                "mcp_server_ids": [server.id],
                "semantic_scopes": { "domain_scope": "commerce" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // -------------------------------------------------------------------------
    // Finding 4: Approved non-MCP tool (shell.exec) MUST re-verify dependency
    // TTL/revision gates at execution time right after approval is granted!
    // -------------------------------------------------------------------------
    let shell_session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({ "agent_id": agent.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let (shell_req_st, shell_req_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/shell.exec/execute",
            json!({
                "session_id": shell_session.id,
                "args": {
                    "command": "echo post_approval_gate_check",
                    "dependency_object_ids": [quote_id]
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(shell_req_st, StatusCode::OK, "{shell_req_body}");
    assert_eq!(shell_req_body["status"], json!("approval_required"));
    let approval_id =
        Uuid::parse_str(shell_req_body["approval_id"].as_str().expect("approval_id")).unwrap();

    // While waiting_approval, Quote's valid_until expires (stored freshness remains 'current')!
    let past_ttl = (Utc::now() - ChronoDuration::seconds(30)).to_rfc3339();
    if let StoreBackend::Memory(inner) = &state.store {
        let mut guard = inner.write().await;
        let stored_q = guard.semantic_objects.get_mut(&quote_id).unwrap();
        assert_eq!(stored_q.freshness, "current");
        stored_q.provenance["valid_until"] = json!(past_ttl);
    }

    // Operator approves shell.exec -> post-approval execution gate MUST block BEFORE running shell.exec!
    let (shell_app_st, shell_app_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/approvals/{approval_id}/approve"))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(shell_app_st, StatusCode::FORBIDDEN, "{shell_app_body}");
    assert!(
        shell_app_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("freshness_ttl_expired"),
        "expected freshness_ttl_expired on post-approval shell.exec: {shell_app_body}"
    );

    let shell_calls = state
        .list_tool_calls(Some(shell_session.id))
        .await
        .expect("list shell tool calls");
    let failed_shell_tc = shell_calls
        .iter()
        .find(|tc| tc.tool_name == "shell.exec")
        .expect("shell.exec tool call");
    assert_eq!(
        failed_shell_tc.status, "failed",
        "approved shell.exec must fail closed when dependency TTL expired while waiting_approval: {failed_shell_tc:?}"
    );
    let audits = state.list_audit_logs(Some(shell_session.id)).await.unwrap();
    assert!(
        audits.iter().any(|a| {
            a.action == "semantic_context.gate_failed"
                && a.details["tool"] == json!("shell.exec")
                && a.details["resumed_after_approval"] == json!(true)
        }),
        "expected semantic_context.gate_failed audit log on post-approval shell.exec"
    );

    // -------------------------------------------------------------------------
    // Finding 5: TaskGrant-bound context_packet_id (P1) CANNOT be overridden by
    // supplying another context_packet_id (P2) from the same session!
    // -------------------------------------------------------------------------
    // Restore fresh valid_until at revision 1 first
    let (_, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({ "object_type": "Quote", "max_staleness_secs": 600 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let wf_def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "PinGate Workflow",
                "entrypoint": format!("pingate-workflow-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "semantic_scopes": { "domain_scope": "commerce" },
                        "memory_scope": {
                            "mode": "snapshot_only",
                            "minimum_trust_level": "verified",
                            "allowed_object_types": ["business_object"]
                        },
                        "tool_scope": {
                            "read": [],
                            "write": ["shell.exec"],
                            "external_write": ["mcp.call"]
                        },
                        "connector_scope": {
                            "mode": "commit_write",
                            "allowed_connector_ids": ["foundry-pingate"],
                            "allowed_tool_names": ["apply_ontology_action"],
                            "tenant_scope": {},
                            "side_effect_classes": ["account_mutation"]
                        },
                        "external_effects": {
                            "publish": false,
                            "payment": false,
                            "external_message": false,
                            "account_mutation": true,
                            "ad_spend_mutation": false
                        }
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({ "workflow_definition_id": wf_def["id"] }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let root_grant_id = wf_run.root_task_grant_id.expect("root grant");
    let root_grant = state.get_task_grant(root_grant_id).await.unwrap();

    // Build ContextPacket P1 while Quote is at revision 1, and issue a child TaskGrant pinned to P1!
    let (p1_st, p1_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/sessions/{}/context-packet",
                wf_run.primary_session_id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(p1_st, StatusCode::OK, "{p1_body}");
    let pinned_p1_id = Uuid::parse_str(p1_body["id"].as_str().unwrap()).unwrap();

    let mut pinned_grant = root_grant.clone();
    pinned_grant.id = Uuid::new_v4();
    pinned_grant.parent_grant_id = Some(root_grant.id);
    pinned_grant.context_packet_id = Some(pinned_p1_id);
    let pinned_grant = state.create_task_grant(pinned_grant).await.unwrap();
    let pinned_grant_id = pinned_grant.id;

    // Advance Quote to revision 2 in Foundry & re-sync, then build a new ContextPacket P2 in the SAME session!
    *foundry_state.objects.lock().await = vec![json!({
        "ref": { "type": "Quote", "id": "quo-pin-1" },
        "revision": 2,
        "ontologyRelease": "rel-pin-v1",
        "properties": { "name": "Pinned Quote #1 v2", "total": 75000 }
    })];
    let (_, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({ "object_type": "Quote", "max_staleness_secs": 600 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (p2_st, p2_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/sessions/{}/context-packet",
                wf_run.primary_session_id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(p2_st, StatusCode::OK);
    let p2_id = Uuid::parse_str(p2_body["id"].as_str().unwrap()).unwrap();
    assert_ne!(pinned_p1_id, p2_id);

    // 5a. Attempting to override TaskGrant's P1 by passing P2 on mcp.call -> 403 Forbidden!
    let (override_mcp_st, override_mcp_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": wf_run.primary_session_id,
                "task_grant_id": pinned_grant_id,
                "args": {
                    "server": "foundry-pingate",
                    "tool": "apply_ontology_action",
                    "context_packet_id": p2_id,
                    "dependency_object_ids": [quote_id],
                    "args": {
                        "action": "ApproveQuote",
                        "requestId": "req-override-p2",
                        "input": { "quoteId": "quo-pin-1" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(override_mcp_st, StatusCode::FORBIDDEN, "{override_mcp_err}");
    assert!(
        override_mcp_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("TaskGrant boundary"),
        "expected TaskGrant boundary rejection: {override_mcp_err}"
    );

    // 5b. Attempting to override TaskGrant's P1 (or inject P2 onto an unpinned root_grant) on shell.exec -> 403 Forbidden!
    let (override_sh_st, override_sh_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/shell.exec/execute",
            json!({
                "session_id": wf_run.primary_session_id,
                "task_grant_id": pinned_grant_id,
                "args": {
                    "command": "echo bypass",
                    "context_packet_id": p2_id,
                    "dependency_object_ids": [quote_id]
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(override_sh_st, StatusCode::FORBIDDEN, "{override_sh_err}");

    let (unpinned_inject_st, unpinned_inject_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/shell.exec/execute",
            json!({
                "session_id": wf_run.primary_session_id,
                "task_grant_id": root_grant_id,
                "args": {
                    "command": "echo bypass-unpinned",
                    "context_packet_id": p2_id,
                    "dependency_object_ids": [quote_id]
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        unpinned_inject_st,
        StatusCode::FORBIDDEN,
        "{unpinned_inject_err}"
    );

    // 5c. Without override, TaskGrant's pinned P1 (rev=1) is enforced against current rev=2 -> blocked on source_revision_drift!
    let (pinned_st, pinned_err) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": wf_run.primary_session_id,
                "task_grant_id": pinned_grant_id,
                "args": {
                    "server": "foundry-pingate",
                    "tool": "apply_ontology_action",
                    "dependency_object_ids": [quote_id],
                    "args": {
                        "action": "ApproveQuote",
                        "requestId": "req-pinned-p1",
                        "input": { "quoteId": "quo-pin-1" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(pinned_st, StatusCode::FORBIDDEN, "{pinned_err}");
    assert!(
        pinned_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("source_revision_drift"),
        "expected P1 source_revision_drift to block execution: {pinned_err}"
    );

    foundry_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn concurrent_foundry_pre_action_gate_reuses_warm_mcp_session_across_objects() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let bearer = "foundry-concurrent-gate-jwt".to_string();
    let (vault_addr, vault_handle) =
        spawn_mock_bridge_vault("vault-conc-token".to_string(), bearer.clone()).await;

    let init_counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let active_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let peak_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let init_c = init_counter.clone();
    let active_c = active_in_flight.clone();
    let peak_c = peak_in_flight.clone();
    let expected_bearer = bearer.clone();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind concurrent foundry mock");
    let foundry_addr = listener.local_addr().expect("foundry addr");
    let foundry_router = Router::new().route(
        "/mcp",
        post(move |headers: AxumHeaderMap, Json(body): Json<Value>| {
            let init_c = init_c.clone();
            let active_c = active_c.clone();
            let peak_c = peak_c.clone();
            let expected_bearer = expected_bearer.clone();
            async move {
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default();
                if auth != format!("Bearer {expected_bearer}") {
                    return StatusCode::UNAUTHORIZED.into_response();
                }
                let method = body
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = body.get("id").cloned().unwrap_or(json!(1));
                match method {
                    "initialize" => {
                        init_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let mut resp = Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-06-18",
                                "capabilities": { "tools": { "listChanged": false } },
                                "serverInfo": { "name": "foundry-conc-mock", "version": "1.0" }
                            }
                        }))
                        .into_response();
                        resp.headers_mut().insert(
                            "mcp-session-id",
                            axum::http::HeaderValue::from_static("conc-gate-sess-1"),
                        );
                        resp
                    }
                    "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        let cur =
                            active_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        peak_c.fetch_max(cur, std::sync::atomic::Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
                        active_c.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);

                        let wanted_id = body
                            .pointer("/params/arguments/query/where/id")
                            .and_then(Value::as_str)
                            .unwrap_or("opp-0")
                            .to_string();
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{
                                    "type": "text",
                                    "text": json!({
                                        "release": "rel-conc-1",
                                        "items": [{
                                            "ref": { "type": "Opportunity", "id": wanted_id },
                                            "revision": 7,
                                            "properties": { "name": wanted_id, "stage": "Negotiation" }
                                        }]
                                    }).to_string()
                                }],
                                "isError": false
                            }
                        }))
                        .into_response()
                    }
                    _ => StatusCode::BAD_REQUEST.into_response(),
                }
            }
        }),
    );
    let foundry_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, foundry_router).await;
    });

    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-conc-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "Conc Gate Team", "conc-gate").await;
    let (sec_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": "conc-gate-jwt",
                "path": "mcp/conc-gate",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    let query_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "mdn-foundry-conc",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/conc-gate#bearer_token",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let source: SemanticSource = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-sources",
            json!({
                "source_type": "mcp_source",
                "source_uri": "mcp://mdn-foundry/OperationForge/Opportunity",
                "display_name": "Concurrent Foundry Source",
                "owner_type": "team",
                "owner_id": team.id,
                "metadata": {
                    "mcp_server_id": query_server.id,
                    "default_semantic_scopes": { "domain_scope": "crm" }
                },
                "provenance": {
                    "mcp_server_id": query_server.id.to_string(),
                    "pinned_ontology": "OperationForge"
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let now_rfc3339 = Utc::now().to_rfc3339();
    let valid_until_rfc3339 = (Utc::now() + chrono::Duration::minutes(30)).to_rfc3339();
    let mut dep_ids = Vec::new();
    for idx in 0..6 {
        let fid = format!("opp-conc-{idx}");
        let obj: SemanticObject = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/semantic-objects",
                json!({
                    "source_id": source.id,
                    "object_type": "business_object",
                    "object_key": format!("OperationForge:Opportunity:{fid}"),
                    "title": format!("Concurrent Deal {idx}"),
                    "summary": "Projected deal",
                    "semantic_scopes": { "domain_scope": "crm" },
                    "trust_level": "source_attested",
                    "freshness": "current",
                    "content": { "foundry_ref": { "type": "Opportunity", "id": fid } },
                    "provenance": {
                        "projection": "mdn_foundry_streamable_http",
                        "mcp_server_id": query_server.id.to_string(),
                        "pinned_ontology": "OperationForge",
                        "foundry_object_type": "Opportunity",
                        "foundry_object_id": fid,
                        "source_revision": "7",
                        "release_id": "rel-conc-1",
                        "observed_at": now_rfc3339,
                        "valid_until": valid_until_rfc3339
                    }
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        dep_ids.push(obj.id);
    }

    let started = tokio::time::Instant::now();
    let report = crate::foundry_bridge::evaluate_foundry_pre_action_gate(
        &state,
        None,
        None,
        None,
        Some(&query_server),
        Some("apply_ontology_action"),
        None,
        &dep_ids,
        None,
        None,
        Some(true),
        crate::foundry_bridge::PreActionCaller::SessionTool,
    )
    .await
    .expect("evaluate concurrent foundry pre-action gate");
    let elapsed = started.elapsed();

    assert!(report.passed, "gate must pass: {:?}", report.blockers);
    assert_eq!(
        report.live_verified_object_count, 6,
        "all 6 objects must be live-verified"
    );
    assert_eq!(
        init_counter.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "all 6 concurrent live Foundry checks must share 1 warm StreamableHttpMcpSession initialize"
    );
    assert!(
        peak_in_flight.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "evaluate_foundry_pre_action_gate must issue live checks concurrently"
    );
    assert!(
        elapsed < std::time::Duration::from_millis(340),
        "6 x 60ms checks ran concurrently in {elapsed:?} (expected <340ms vs >360ms serial)"
    );

    foundry_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn foundry_impact_plan_and_fde_proposal_resolve_registered_ontology_dependencies() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(None, Vec::new()).await;
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    *foundry_state.impact_response.lock().await = Some(json!({
        "ontology": "CompanyOps",
        "ontologyRelease": "rel-company-2026-12",
        "affectedProperties": [
            { "objectType": "Organization", "property": "customerStatus" },
            { "objectType": "Commitment", "property": "confirmationState" }
        ],
        "affectedObjectTypes": ["Organization", "Commitment"],
        "affectedDataSources": [],
        "affectedDerivedProperties": [],
        "affectedInterfaces": [],
        "affectedFunctions": [],
        "affectedActions": [],
        "affectedAgentProfiles": [],
        "affectedProcesses": [],
        "affectedDecisionPolicies": [],
        "affectedAutomationRules": []
    }));

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "DepGraph Team", "depgraph-team").await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider");
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "CompanyOps Foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "CompanyOps"
                },
                "tool_allowlist": [
                    "ontology_analyze_change_impact",
                    "ontology_list_resources"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Agent with NO heuristic strings matching Organization/customerStatus/Commitment/confirmationState
    let agent_generic: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Generic Ops Agent",
                "kind": "assistant",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Assist operators",
                "tools": ["file.read"],
                "mcp_server_ids": [server.id],
                "semantic_scopes": { "domain": "general" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Agent that ALSO matches heuristically via semantic_scopes to verify deduplication
    let agent_both: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Dual Match Agent",
                "kind": "assistant",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Manage organizations",
                "tools": ["file.read"],
                "mcp_server_ids": [server.id],
                "semantic_scopes": { "object_type": "Organization" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Dataset 1: direct eval_dataset dependency on Organization.customerStatus (no heuristic match)
    let ds_direct = state
        .create_eval_dataset(CreateEvalDataset {
            name: "Customer Status Direct Gate".to_string(),
            description: Some("Unrelated generic prompt text".to_string()),
        })
        .await
        .expect("create direct dataset");
    state
        .create_eval_case(
            ds_direct.id,
            CreateEvalCase {
                input: json!({ "final_answer": "Verified account status with evidence." }),
                expected: Some(json!({ "contains": ["evidence"] })),
                grading_policy: json!({ "kind": "final_answer" }),
            },
        )
        .await
        .expect("create direct case");
    // Give agent_both a baseline run on ds_direct so heuristic matching also fires for (agent_both, ds_direct)
    state
        .create_eval_run(
            ds_direct.id,
            CreateEvalRun {
                agent_id: agent_both.id,
                ..Default::default()
            },
        )
        .await
        .expect("create baseline run");

    // Dataset 2: transitively linked via workflow_definition.eval_gate_refs on Commitment.confirmationState
    let ds_via_wf = state
        .create_eval_dataset(CreateEvalDataset {
            name: "Commitment Workflow Gate".to_string(),
            description: Some("Linked through workflow eval_gate_refs".to_string()),
        })
        .await
        .expect("create workflow dataset");
    state
        .create_eval_case(
            ds_via_wf.id,
            CreateEvalCase {
                input: json!({ "final_answer": "Checked approval trail cleanly." }),
                expected: Some(json!({ "contains": ["approval"] })),
                grading_policy: json!({ "kind": "final_answer" }),
            },
        )
        .await
        .expect("create workflow case");

    let wf: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Commitment Confirmation Workflow",
                "entrypoint": format!("commitment-confirm-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "description": "Checks commitment states",
                "default_agent_id": agent_generic.id,
                "eval_gate_refs": [ds_via_wf.id.to_string()],
                "steps": [{
                    "step_key": "review",
                    "name": "Review commitment",
                    "agent_id": agent_generic.id,
                    "prompt_template": "Review state"
                }]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Register authoritative foundry_ontology_dependencies rows
    let (dep1_st, dep1_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": server.id,
                "ontology_name": "CompanyOps",
                "target_kind": "eval_dataset",
                "target_id": ds_direct.id,
                "resource_kind": "property",
                "resource_ref": "Organization.customerStatus",
                "required_for_gate": true,
                "policy_name": "company_eval_gate"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(dep1_st, StatusCode::OK, "{dep1_body}");

    let (dep2_st, dep2_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/dependencies",
            json!({
                "mcp_server_id": server.id,
                "ontology_name": "CompanyOps",
                "target_kind": "workflow_definition",
                "target_id": wf.id,
                "resource_kind": "property",
                "resource_ref": "Commitment.confirmationState",
                "required_for_gate": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(dep2_st, StatusCode::OK, "{dep2_body}");

    // 1. POST /api/eval/foundry-impact-plan must populate matched_targets from foundry_ontology_dependencies
    let (plan_st, plan) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/foundry-impact-plan",
            json!({
                "mcp_server_id": server.id,
                "changed_properties": [
                    { "object_type": "Organization", "property": "customerStatus" },
                    { "object_type": "Commitment", "property": "confirmationState" }
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(plan_st, StatusCode::OK, "{plan}");
    let targets = plan["matched_targets"]
        .as_array()
        .expect("matched_targets array");
    assert!(
        targets.len() >= 2,
        "expected both direct and workflow-transitive targets, got: {plan}"
    );

    // Transitive workflow -> ds_via_wf matched purely via foundry_ontology_dependencies (zero heuristic match!)
    let wf_target = targets
        .iter()
        .find(|t| {
            t["agent_id"] == json!(agent_generic.id) && t["dataset_id"] == json!(ds_via_wf.id)
        })
        .expect("expected workflow-linked (agent_generic, ds_via_wf) target");
    assert_eq!(
        wf_target["match_sources"],
        json!(["foundry_ontology_dependencies"])
    );
    assert!(
        wf_target["matched_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r
                .as_str()
                .unwrap_or_default()
                .contains("foundry_ontology_dependency")),
        "expected dependency reason tag: {wf_target}"
    );

    // Deduplication: (agent_both, ds_direct) matches BOTH foundry_ontology_dependencies and heuristic once
    let dual_matches: Vec<_> = targets
        .iter()
        .filter(|t| t["agent_id"] == json!(agent_both.id) && t["dataset_id"] == json!(ds_direct.id))
        .collect();
    assert_eq!(
        dual_matches.len(),
        1,
        "dual-matched target must be deduplicated: {targets:?}"
    );
    assert_eq!(
        dual_matches[0]["match_sources"],
        json!(["foundry_ontology_dependencies", "heuristic"])
    );

    // 2. POST /api/fde/proposals must ALSO populate impact_plan.matched_targets cleanly!
    let (fde_st, fde) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Status & Commitment Migration",
                "goal": "Propagate Organization.customerStatus and Commitment.confirmationState changes",
                "changed_properties": [
                    { "object_type": "Organization", "property": "customerStatus" },
                    { "object_type": "Commitment", "property": "confirmationState" }
                ],
                "run_impact_evolve": false
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(fde_st, StatusCode::OK, "{fde}");
    let fde_targets = fde["impact_plan"]["matched_targets"]
        .as_array()
        .expect("fde matched_targets");
    assert!(
        fde_targets
            .iter()
            .any(|t| t["agent_id"] == json!(agent_generic.id)
                && t["dataset_id"] == json!(ds_via_wf.id)),
        "FDE proposal impact_plan must include dependency-resolved targets: {fde}"
    );

    // 3. Verify GET /api/fde/proposals/{id} exposes four-eyes viewer context + audit_history
    let prop_id = fde["id"].as_str().expect("proposal id");
    let (creator_st, creator_view) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/fde/proposals/{prop_id}"))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "author-alice")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(creator_st, StatusCode::OK, "{creator_view}");
    assert_eq!(creator_view["viewer_subject_id"], json!("author-alice"));
    assert_eq!(creator_view["viewer_can_approve"], json!(false));
    assert!(
        creator_view["viewer_approval_block_reason"]
            .as_str()
            .unwrap_or_default()
            .contains("four-eyes"),
        "creator view must explain four-eyes restriction: {creator_view}"
    );
    assert!(
        !creator_view["audit_history"]
            .as_array()
            .expect("audit_history")
            .is_empty(),
        "GET /api/fde/proposals/{{id}} should include audit_history: {creator_view}"
    );

    let (reviewer_st, reviewer_view) = request_value(
        app,
        Request::builder()
            .method("GET")
            .uri(format!("/api/fde/proposals/{prop_id}"))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "reviewer-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(reviewer_st, StatusCode::OK, "{reviewer_view}");
    assert_eq!(reviewer_view["viewer_subject_id"], json!("reviewer-bob"));
    assert_eq!(reviewer_view["viewer_can_approve"], json!(true));
    assert!(reviewer_view.get("viewer_approval_block_reason").is_none());

    foundry_handle.abort();
}

#[tokio::test]
async fn fde_modes_registry_and_foundry_fde_agent_profile_preset() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let (st, body) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/fde/modes")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["version"], json!("fde-modes-v1"));
    assert_eq!(body["default_mode"], json!("exploration"));
    let modes = body["modes"].as_array().expect("modes array");
    assert_eq!(modes.len(), 8);
    let ids: Vec<&str> = modes.iter().filter_map(|m| m["id"].as_str()).collect();
    assert_eq!(
        ids,
        vec![
            "data_integration",
            "ontology_editing",
            "governance_triage",
            "exploration",
            "functions_editing",
            "workshop_builder",
            "ontology_assistant",
            "evolve"
        ]
    );
    for mode in modes {
        assert!(
            !mode["system_prompt_overlay"]
                .as_str()
                .unwrap_or("")
                .is_empty()
        );
        assert!(mode["output_contract"].is_object());
        assert!(!mode["allowed_tool_scopes"].as_array().unwrap().is_empty());
        assert_eq!(
            mode["safety_boundaries"]["mutates_production"],
            json!(false)
        );
        assert_eq!(
            mode["safety_boundaries"]["branch_or_draft_only"],
            json!(true)
        );
        assert_eq!(
            mode["safety_boundaries"]["requires_four_eyes_approval"],
            json!(true)
        );
        assert_eq!(mode["safety_boundaries"]["allow_auto_apply"], json!(false));
    }
    let profiles = body["agent_profiles"].as_array().expect("agent_profiles");
    assert!(profiles.iter().any(|p| p["id"] == json!("foundry_fde")));

    // Provision Foundry AI FDE Engineer agent using fde_profile preset
    let (ag_st, ag_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Foundry AI FDE Engineer",
                "provider": "mock",
                "model": "mock-1",
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ag_st, StatusCode::OK, "{ag_body}");
    let prompt = ag_body["system_prompt"].as_str().expect("system_prompt");
    assert!(prompt.contains("Foundry AI Forward-Deployed Engineer"));
    assert!(prompt.contains("Four-Eyes Governance"));
    assert_eq!(ag_body["tool_policy"]["fde_profile"], json!("foundry_fde"));
    assert_eq!(
        ag_body["tool_policy"]["direct_production_write"],
        json!("deny")
    );
    let agent_id = Uuid::parse_str(ag_body["id"].as_str().unwrap()).unwrap();
    let v1 = state.current_agent_version(agent_id).await.unwrap();
    assert_eq!(v1.runtime_config["fde_profile"], json!("foundry_fde"));
    assert_eq!(v1.runtime_config["four_eyes_required"], json!(true));

    // Invalid fde_profile fails closed with 400
    let (bad_st, _) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Invalid Preset Agent",
                "provider": "mock",
                "model": "mock-1",
                "fde_profile": "root_prod_bypass"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_st, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn fde_mode_aware_sessions_and_messages_inject_runtime_context_and_fail_closed() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Mode Test FDE Agent",
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Base engineering prompt.",
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Invalid mode on POST /api/sessions fails closed with 400
    let (bad_sess_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "title": "Bad mode session",
                "mode": "direct_prod_mutation"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_sess_st, StatusCode::BAD_REQUEST);

    // Valid mode on POST /api/sessions persists and injects into HarnessContext
    let (sess_st, sess_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "title": "Pipeline Draft Session",
                "mode": "data_integration",
                "message": "Draft a normalized orders pipeline"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sess_st, StatusCode::OK, "{sess_body}");
    assert_eq!(sess_body["mode"], json!("data_integration"));
    let session_id = Uuid::parse_str(sess_body["id"].as_str().unwrap()).unwrap();

    let ctx = build_harness_context(&state, session_id, None, None)
        .await
        .expect("harness context");
    assert!(ctx.system_prompt.contains("Base engineering prompt."));
    assert!(
        ctx.system_prompt
            .contains("Active AI FDE Mode: data_integration")
    );
    assert!(ctx.system_prompt.contains("pipeline_draft"));
    let fde_ctx = ctx.fde_mode.expect("fde_mode runtime context");
    assert_eq!(fde_ctx.mode, "data_integration");
    assert_eq!(fde_ctx.default_artifact_kind, "pipeline_draft");
    assert!(!fde_ctx.safety_boundaries.mutates_production);

    // Invalid mode on POST /api/sessions/:id/messages fails closed with 400 and preserves prior mode
    let (bad_msg_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{session_id}/messages"),
            json!({
                "message": "Try invalid mode",
                "mode": "nonexistent_mode"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_msg_st, StatusCode::BAD_REQUEST);
    assert_eq!(
        state.get_session(session_id).await.unwrap().mode.as_deref(),
        Some("data_integration")
    );

    // Valid mode switch on POST /api/sessions/:id/messages persists & injects updated mode
    let (msg_st, msg_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{session_id}/messages"),
            json!({
                "message": "Now inspect ontology branch impact",
                "mode": "ontology_editing"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(msg_st, StatusCode::OK, "{msg_body}");
    assert_eq!(msg_body["payload"]["mode"], json!("ontology_editing"));
    assert_eq!(
        state.get_session(session_id).await.unwrap().mode.as_deref(),
        Some("ontology_editing")
    );
    let updated_ctx = build_harness_context(&state, session_id, None, None)
        .await
        .expect("updated harness context");
    assert!(
        updated_ctx
            .system_prompt
            .contains("Active AI FDE Mode: ontology_editing")
    );
    assert_eq!(
        updated_ctx.fde_mode.as_ref().map(|m| m.mode.as_str()),
        Some("ontology_editing")
    );

    // Omitting mode stays 100% backward-compatible
    let (legacy_st, legacy_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "title": "Legacy Mode-Omitted Session",
                "message": "Plain message"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(legacy_st, StatusCode::OK, "{legacy_body}");
    assert!(legacy_body.get("mode").is_none());
    let legacy_id = Uuid::parse_str(legacy_body["id"].as_str().unwrap()).unwrap();
    let legacy_ctx = build_harness_context(&state, legacy_id, None, None)
        .await
        .expect("legacy harness context");
    assert!(legacy_ctx.fde_mode.is_none());
    assert!(!legacy_ctx.system_prompt.contains("Active AI FDE Mode:"));
}

#[tokio::test]
async fn fde_proposals_structured_artifacts_digest_verification_and_four_eyes() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(None, Vec::new()).await;
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    *foundry_state.impact_response.lock().await = Some(json!({
        "ontology": "SupplyOps",
        "ontologyRelease": "rel-supply-2026-12",
        "affectedProperties": [{ "objectType": "Shipment", "property": "eta" }],
        "affectedObjectTypes": ["Shipment"],
        "affectedDataSources": [],
        "affectedDerivedProperties": [],
        "affectedInterfaces": [],
        "affectedFunctions": [],
        "affectedActions": [],
        "affectedAgentProfiles": [],
        "affectedProcesses": [],
        "affectedDecisionPolicies": [],
        "affectedAutomationRules": []
    }));

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "Artifact Team", "artifact-team").await;
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "SupplyOps Foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "SupplyOps"
                },
                "tool_allowlist": [
                    "ontology_analyze_change_impact",
                    "ontology_list_resources"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Fail-closed validations on invalid mode, artifact.kind, diff_summary, verification_receipt
    for (label, expected_err, bad_payload) in [
        (
            "invalid mode",
            "unsupported FDE mode",
            json!({
                "mcp_server_id": server.id,
                "title": "Bad mode",
                "goal": "Should reject",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "mode": "unsafe_mode"
            }),
        ),
        (
            "invalid artifact kind",
            "unsupported artifact.kind",
            json!({
                "mcp_server_id": server.id,
                "title": "Bad artifact",
                "goal": "Should reject",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "artifact": { "kind": "arbitrary_shell_exec" }
            }),
        ),
        (
            "invalid diff_summary",
            "diff_summary.added must be a JSON array",
            json!({
                "mcp_server_id": server.id,
                "title": "Bad diff",
                "goal": "Should reject",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "diff_summary": { "added": "not-an-array" }
            }),
        ),
        (
            "invalid verification_receipt status",
            "unsupported verification_receipt.status",
            json!({
                "mcp_server_id": server.id,
                "title": "Bad receipt",
                "goal": "Should reject",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "verification_receipt": { "status": "unknown_status" }
            }),
        ),
    ] {
        let (st, resp) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/fde/proposals",
                bad_payload,
                &[
                    ("x-mdn-agents-roles", "admin"),
                    ("x-mdn-agents-subject", "author-alice"),
                ],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{label}: {resp}");
        assert!(
            resp["error"]
                .as_str()
                .unwrap_or_default()
                .contains(expected_err),
            "{label}: expected error containing '{expected_err}', got {resp}"
        );
    }

    // 2. Structured proposal with artifact, diff_summary, verification_receipt computes canonical SHA-256 digest
    let artifact_a = json!({
        "kind": "pipeline_draft",
        "pipeline_id": "pipe-shipment-eta",
        "target_ontology": "SupplyOps",
        "base_release_digest": "abc123def456",
        "spec": {
            "transforms": ["parse_eta", "normalize_tz"],
            "schema": { "z_col": "timestamp", "a_col": "string" }
        }
    });
    let artifact_a_reordered = json!({
        "spec": {
            "schema": { "a_col": "string", "z_col": "timestamp" },
            "transforms": ["parse_eta", "normalize_tz"]
        },
        "base_release_digest": "abc123def456",
        "target_ontology": "SupplyOps",
        "pipeline_id": "pipe-shipment-eta",
        "kind": "pipeline_draft"
    });
    let expected_digest = compute_artifact_digest(&artifact_a);
    assert_eq!(
        expected_digest,
        compute_artifact_digest(&artifact_a_reordered)
    );

    let diff_summary = json!({
        "summary": "Add timezone normalization to Shipment ETA pipeline",
        "added": [{ "name": "normalize_tz", "type": "transform" }],
        "modified": [{ "name": "Shipment.eta", "change": "UTC coerced" }],
        "removed": []
    });
    let verification_receipt = json!({
        "status": "passed",
        "iterations": 2,
        "preview_metrics": { "sample_rows": 500, "null_rate": 0.0 },
        "validation_errors": [],
        "checked_at": "2026-12-08T12:00:00Z"
    });

    let (st1, prop1) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Normalize Shipment ETA Pipeline",
                "goal": "Standardize ETA timestamps to UTC on isolated draft",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "mode": "data_integration",
                "artifact": artifact_a,
                "artifact_digest": "0000000000000000000000000000000000000000000000000000000000000000",
                "diff_summary": diff_summary,
                "verification_receipt": verification_receipt
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(st1, StatusCode::OK, "{prop1}");
    assert_eq!(prop1["status"], json!("awaiting_human_approval"));
    assert_eq!(prop1["mode"], json!("data_integration"));
    assert_eq!(prop1["artifact_digest"], json!(expected_digest));
    assert_eq!(prop1["diff_summary"], diff_summary);
    assert_eq!(prop1["verification_receipt"], verification_receipt);

    // Permuted key order produces the exact same server-side digest
    let (st2, prop2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Normalize Shipment ETA Pipeline (Permuted Keys)",
                "goal": "Confirm canonical digest invariance",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "mode": "data_integration",
                "artifact": artifact_a_reordered
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(st2, StatusCode::OK, "{prop2}");
    assert_eq!(prop2["artifact_digest"], json!(expected_digest));

    // 3. Failed verification_receipt blocks the proposal fail-closed
    let (st_fail, prop_fail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Failing Verification Receipt Proposal",
                "goal": "Ensure failed verification lands in blocked_by_gate",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "mode": "ontology_editing",
                "artifact": { "kind": "ontology_branch", "branch_id": "br-fail" },
                "verification_receipt": {
                    "status": "failed",
                    "iterations": 3,
                    "validation_errors": ["missing required primary key"]
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(st_fail, StatusCode::OK, "{prop_fail}");
    assert_eq!(prop_fail["status"], json!("blocked_by_gate"));
    assert!(
        prop_fail["blocking_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r.as_str().unwrap_or("").contains("verification_receipt"))
    );

    // 4. Legacy proposal without structured fields still works cleanly
    let (st_legacy, prop_legacy) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Legacy Unstructured Proposal",
                "goal": "Backward compatibility check",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(st_legacy, StatusCode::OK, "{prop_legacy}");
    assert!(prop_legacy.get("mode").is_none());
    assert!(prop_legacy.get("artifact").is_none());
    assert!(prop_legacy.get("artifact_digest").is_none());

    // 5. GET /api/fde/proposals (with & without mode filter) and GET /api/fde/proposals/:id return persisted fields
    let prop1_id = prop1["id"].as_str().unwrap();
    let (list_st, list_body) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/fde/proposals?mode=data_integration")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "reviewer-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_st, StatusCode::OK, "{list_body}");
    let filtered = list_body.as_array().unwrap();
    assert_eq!(filtered.len(), 2);
    assert!(
        filtered
            .iter()
            .all(|p| p["mode"] == json!("data_integration"))
    );

    let (get_st, get_body) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/fde/proposals/{prop1_id}"))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "reviewer-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(get_st, StatusCode::OK, "{get_body}");
    assert_eq!(get_body["artifact_digest"], json!(expected_digest));
    assert_eq!(get_body["diff_summary"], diff_summary);
    assert_eq!(get_body["verification_receipt"], verification_receipt);

    // 6. Four-eyes approval invariants strictly preserved: creator -> 403, distinct reviewer -> 200
    let (self_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop1_id}/approve"),
            json!({ "comment": "cannot self approve" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(self_st, StatusCode::FORBIDDEN);

    let (rev_st, rev_body) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop1_id}/approve"),
            json!({ "comment": "Independent review passed" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(rev_st, StatusCode::OK, "{rev_body}");
    assert_eq!(rev_body["status"], json!("approved"));
    assert_eq!(rev_body["approved_by"], json!("reviewer-bob"));
    assert_eq!(rev_body["artifact_digest"], json!(expected_digest));

    foundry_handle.abort();
}

#[tokio::test]
async fn fde_proposals_apply_receipt_anti_toctou_four_eyes_and_single_apply_guard() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(None, Vec::new()).await;
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    *foundry_state.impact_response.lock().await = Some(json!({
        "ontology": "SupplyOps",
        "ontologyRelease": "rel-supply-2026-12",
        "affectedProperties": [{ "objectType": "Shipment", "property": "eta" }],
        "affectedObjectTypes": ["Shipment"],
        "affectedDataSources": [],
        "affectedDerivedProperties": [],
        "affectedInterfaces": [],
        "affectedFunctions": [],
        "affectedActions": [],
        "affectedAgentProfiles": [],
        "affectedProcesses": [],
        "affectedDecisionPolicies": [],
        "affectedAutomationRules": []
    }));

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "Apply Team", "apply-team").await;
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "ApplyOps Foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "SupplyOps"
                },
                "tool_allowlist": [
                    "ontology_analyze_change_impact",
                    "ontology_list_resources"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let artifact = json!({
        "kind": "pipeline_draft",
        "pipeline_id": "pipe-apply-42",
        "target_ontology": "SupplyOps",
        "base_release_digest": "base-digest-v1",
        "spec": { "transforms": ["normalize_eta"] }
    });
    let expected_digest = compute_artifact_digest(&artifact);

    // Create Proposal 1 (happy-path apply)
    let (create_st, created) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Apply-Receipt Pipeline Upgrade",
                "goal": "Governed anti-TOCTOU apply of Shipment ETA pipeline",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "mode": "data_integration",
                "artifact": artifact,
                "diff_summary": {
                    "summary": "Add normalize_eta stage",
                    "added": [{"name": "normalize_eta"}],
                    "modified": ["Shipment.eta"],
                    "removed": []
                },
                "verification_receipt": {
                    "status": "passed",
                    "iterations": 2
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(create_st, StatusCode::OK, "{created}");
    let prop_id = created["id"].as_str().unwrap().to_string();
    assert_eq!(created["status"], json!("awaiting_human_approval"));
    assert_eq!(created["created_by"], json!("author-alice"));
    assert_eq!(created["artifact_digest"], json!(expected_digest));
    assert!(created["applied_by"].is_null());
    assert!(created["applied_at"].is_null());
    assert!(created["execution_receipt"].is_null());

    // 1. Unapproved proposal apply-receipt -> 409 Conflict
    let (unapproved_st, unapproved_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": expected_digest,
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(unapproved_st, StatusCode::CONFLICT, "{unapproved_body}");

    // 2. Non-admin roles fail closed with 403 Forbidden
    for role in ["viewer", "approver", "operator"] {
        let (forb_st, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
                json!({
                    "expected_artifact_digest": expected_digest,
                    "outcome": "applied"
                }),
                &[
                    ("x-mdn-agents-roles", role),
                    ("x-mdn-agents-subject", "executor-carol"),
                ],
            ),
        )
        .await;
        assert_eq!(
            forb_st,
            StatusCode::FORBIDDEN,
            "role {role} must be rejected"
        );
    }

    // 3. Creator self-approve -> 403, distinct reviewer approve -> 200 (populates approved_by & approved_at)
    let (self_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            json!({ "comment": "self-approve attempt" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(self_st, StatusCode::FORBIDDEN);

    let (approve_st, approved) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            json!({ "comment": "Independent LGTM" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(approve_st, StatusCode::OK, "{approved}");
    assert_eq!(approved["status"], json!("approved"));
    assert_eq!(approved["approved_by"], json!("reviewer-bob"));
    assert!(approved["approved_at"].as_str().is_some());

    // 4. Invalid outcome -> 400 Bad Request
    let (bad_outcome_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": expected_digest,
                "outcome": "completed"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(bad_outcome_st, StatusCode::BAD_REQUEST);

    // 5. Missing expected_artifact_digest on artifact-backed proposal -> 409 artifact_digest_mismatch
    let (missing_digest_st, missing_digest_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(
        missing_digest_st,
        StatusCode::CONFLICT,
        "{missing_digest_body}"
    );
    assert!(
        missing_digest_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("artifact_digest_mismatch"),
        "expected artifact_digest_mismatch, got {missing_digest_body}"
    );

    // 6. Wrong expected_artifact_digest -> 409 artifact_digest_mismatch
    let (wrong_digest_st, wrong_digest_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": "0".repeat(64),
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(wrong_digest_st, StatusCode::CONFLICT, "{wrong_digest_body}");
    assert!(
        wrong_digest_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("artifact_digest_mismatch"),
        "expected artifact_digest_mismatch, got {wrong_digest_body}"
    );

    // 7. Matching expected_artifact_digest -> 200, transitions to applied, persists immutable receipt
    let (apply_st, applied) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": expected_digest,
                "outcome": "applied",
                "base_release_digest": "base-digest-v1",
                "result": {
                    "pipeline_id": "pipe-apply-42",
                    "release_digest": "release-digest-v2-abc123"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(apply_st, StatusCode::OK, "{applied}");
    assert_eq!(applied["status"], json!("applied"));
    assert_eq!(applied["created_by"], json!("author-alice"));
    assert_eq!(applied["approved_by"], json!("reviewer-bob"));
    assert!(applied["approved_at"].as_str().is_some());
    assert_eq!(applied["applied_by"], json!("executor-carol"));
    assert!(applied["applied_at"].as_str().is_some());
    assert_eq!(applied["execution_receipt"]["outcome"], json!("applied"));
    assert_eq!(
        applied["execution_receipt"]["artifact_digest"],
        json!(expected_digest)
    );
    assert_eq!(applied["execution_receipt"]["digest_verified"], json!(true));
    assert_eq!(
        applied["execution_receipt"]["pipeline_id"],
        json!("pipe-apply-42")
    );
    assert_eq!(
        applied["execution_receipt"]["release_digest"],
        json!("release-digest-v2-abc123")
    );

    // 8. Reload via GET /api/fde/proposals and GET /api/fde/proposals/:id
    let (list_st, list_body) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/fde/proposals?status=applied")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "auditor-dave")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_st, StatusCode::OK, "{list_body}");
    let list_arr = list_body.as_array().unwrap();
    assert_eq!(list_arr.len(), 1);
    assert_eq!(list_arr[0]["created_by"], json!("author-alice"));
    assert_eq!(list_arr[0]["approved_by"], json!("reviewer-bob"));
    assert_eq!(list_arr[0]["applied_by"], json!("executor-carol"));
    assert!(list_arr[0]["applied_at"].as_str().is_some());
    assert_eq!(
        list_arr[0]["execution_receipt"]["release_digest"],
        json!("release-digest-v2-abc123")
    );

    let (get_st, get_body) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/fde/proposals/{prop_id}"))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "auditor-dave")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(get_st, StatusCode::OK, "{get_body}");
    assert_eq!(get_body["status"], json!("applied"));
    assert_eq!(get_body["applied_by"], json!("executor-carol"));
    assert_eq!(
        get_body["execution_receipt"]["release_digest"],
        json!("release-digest-v2-abc123")
    );
    assert!(
        get_body["audit_history"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["action"] == json!("fde.proposal_applied"))
    );

    // 9. Replay apply-receipt -> 409 Conflict (single-apply guard preserves original receipt)
    let (replay_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": expected_digest,
                "outcome": "applied",
                "result": { "release_digest": "should-not-overwrite" }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(replay_st, StatusCode::CONFLICT);
    let persisted = state
        .get_fde_proposal(Uuid::parse_str(&prop_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        persisted.execution_receipt.as_ref().unwrap()["release_digest"],
        json!("release-digest-v2-abc123")
    );

    // 10. Failure path: outcome = execution_failed persists error receipt & blocks replay
    let branch_artifact = json!({
        "kind": "ontology_branch",
        "branch_id": "br-shipment-v2",
        "target_ontology": "SupplyOps",
        "spec": { "object_types": ["Shipment"] }
    });
    let branch_digest = compute_artifact_digest(&branch_artifact);
    let (create_fail_st, created_fail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Apply-Receipt Failure Path",
                "goal": "Verify execution_failed receipt persistence",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "mode": "ontology_editing",
                "artifact": branch_artifact
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(create_fail_st, StatusCode::OK, "{created_fail}");
    let fail_id = created_fail["id"].as_str().unwrap().to_string();

    let (app_fail_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{fail_id}/approve"),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(app_fail_st, StatusCode::OK);

    let (exec_fail_st, exec_fail_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{fail_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": branch_digest,
                "outcome": "execution_failed",
                "result": { "branch_id": "br-shipment-v2" },
                "error": "base_release_digest conflict during Foundry merge"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(exec_fail_st, StatusCode::OK, "{exec_fail_body}");
    assert_eq!(exec_fail_body["status"], json!("execution_failed"));
    assert_eq!(exec_fail_body["applied_by"], json!("executor-carol"));
    assert_eq!(
        exec_fail_body["execution_receipt"]["outcome"],
        json!("execution_failed")
    );
    assert_eq!(
        exec_fail_body["execution_receipt"]["branch_id"],
        json!("br-shipment-v2")
    );
    assert_eq!(
        exec_fail_body["execution_receipt"]["error"],
        json!("base_release_digest conflict during Foundry merge")
    );

    let (fail_replay_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{fail_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": branch_digest,
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(fail_replay_st, StatusCode::CONFLICT);

    // 11. Four-eyes invariant violation (missing approved_by OR approved_by == created_by) -> 403
    let bad_prop_id = Uuid::new_v4();
    let now = Utc::now();
    state
        .create_fde_proposal(FdeProposalRecord {
            id: bad_prop_id,
            proposal_id: bad_prop_id,
            tenant_id: state.current_tenant_id(),
            team_id: team.id,
            project_id: None,
            mcp_server_id: server.id,
            work_item_id: None,
            approval_id: None,
            agent_release_id: None,
            title: "Tampered Four-Eyes Proposal".to_string(),
            goal: "Ensure missing approver fails closed with 403".to_string(),
            status: "approved".to_string(),
            approval_required: true,
            blocking_reasons: vec![],
            input_samples: json!({}),
            generated_changes: json!({}),
            catalog_resource_count: 0,
            impact_plan: json!({"impact_digest": "d".repeat(64), "matched_targets": []}),
            sample_diff_digest: None,
            sample_diff_response: None,
            unified_bundle: None,
            evolve_result: None,
            approved_by: None,
            approved_at: None,
            approval_comment: None,
            rejected_by: None,
            rejected_at: None,
            rejection_reason: None,
            cancelled_by: None,
            cancelled_at: None,
            cancel_reason: None,
            delivery_readback: None,
            applied_by: None,
            applied_at: None,
            execution_receipt: None,
            created_by: "author-alice".to_string(),
            created_at: now,
            updated_at: now,
            mode: Some("data_integration".to_string()),
            artifact: Some(json!({ "kind": "pipeline_draft" })),
            artifact_digest: Some(compute_artifact_digest(
                &json!({ "kind": "pipeline_draft" }),
            )),
            diff_summary: None,
            verification_receipt: None,
            viewer_subject_id: None,
            viewer_can_approve: None,
            viewer_approval_block_reason: None,
            audit_history: vec![],
        })
        .await
        .unwrap();
    let (missing_approver_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{bad_prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": compute_artifact_digest(&json!({ "kind": "pipeline_draft" })),
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(missing_approver_st, StatusCode::FORBIDDEN);

    // 12. Legacy proposal without artifact_digest rejects stray expected_artifact_digest (409), accepts omitted digest (200)
    let (legacy_create_st, legacy_created) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Legacy Apply-Receipt Proposal",
                "goal": "Ensure legacy proposals without artifact_digest remain supported",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(legacy_create_st, StatusCode::OK, "{legacy_created}");
    let legacy_id = legacy_created["id"].as_str().unwrap().to_string();
    let (legacy_app_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{legacy_id}/approve"),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(legacy_app_st, StatusCode::OK);

    let (stray_digest_st, stray_digest_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{legacy_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": "a".repeat(64),
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(stray_digest_st, StatusCode::CONFLICT, "{stray_digest_body}");
    assert!(
        stray_digest_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("artifact_digest_mismatch")
    );

    let (legacy_apply_st, legacy_applied) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{legacy_id}/apply-receipt"),
            json!({
                "outcome": "applied",
                "result": { "release_digest": "legacy-rel-1" }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(legacy_apply_st, StatusCode::OK, "{legacy_applied}");
    assert_eq!(legacy_applied["status"], json!("applied"));
    assert_eq!(
        legacy_applied["execution_receipt"]["digest_verified"],
        json!(false)
    );

    foundry_handle.abort();
}

#[tokio::test]
async fn fde_p2_modes_registry_and_session_contracts_for_functions_editing_and_workshop_builder() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    // 1. GET /api/fde/modes returns enriched P2 metadata for all 6 modes
    let (st, body) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/fde/modes")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let modes = body["modes"].as_array().expect("modes array");
    assert_eq!(modes.len(), 8);
    for mode in modes {
        assert_eq!(mode["status"], json!("active"), "mode={mode}");
        assert_eq!(mode["sandbox_only"], json!(true), "mode={mode}");
        assert!(
            !mode["supported_artifact_kinds"]
                .as_array()
                .unwrap()
                .is_empty(),
            "mode={mode}"
        );
        assert!(
            !mode["output_schema_summary"]
                .as_str()
                .unwrap_or("")
                .trim()
                .is_empty(),
            "mode={mode}"
        );
        assert!(
            !mode["blocked_tools"].as_array().unwrap().is_empty(),
            "mode={mode}"
        );
    }

    let fn_mode = modes
        .iter()
        .find(|m| m["id"] == json!("functions_editing"))
        .expect("functions_editing mode");
    assert_eq!(
        fn_mode["supported_artifact_kinds"],
        json!(["wasm_function", "read_only_analysis"])
    );
    let fn_prompt = fn_mode["system_prompt_overlay"].as_str().unwrap();
    for needle in [
        "wasm_function",
        "row_transform",
        "query_function",
        "javascript",
        "typescript",
        "test_cases",
        "process",
        "fs",
        "fetch",
        "eval",
        "Self-repair",
    ] {
        assert!(
            fn_prompt.contains(needle),
            "functions_editing prompt missing '{needle}': {fn_prompt}"
        );
    }
    assert_eq!(
        fn_mode["output_contract"]["properties"]["artifact"]["properties"]["spec"]["properties"]["artifact_kind"]
            ["const"],
        json!("wasm_function")
    );
    assert_eq!(
        fn_mode["output_contract"]["sandbox_rules"]["pure_function_only"],
        json!(true)
    );

    let ws_mode = modes
        .iter()
        .find(|m| m["id"] == json!("workshop_builder"))
        .expect("workshop_builder mode");
    assert_eq!(
        ws_mode["supported_artifact_kinds"],
        json!(["workshop_view", "read_only_analysis"])
    );
    let ws_prompt = ws_mode["system_prompt_overlay"].as_str().unwrap();
    for needle in [
        "workshop_view",
        "view_id",
        "object_type",
        "kpis",
        "columns",
        "filters",
        "actions",
        "describe_ontology",
        "Self-repair",
    ] {
        assert!(
            ws_prompt.contains(needle),
            "workshop_builder prompt missing '{needle}': {ws_prompt}"
        );
    }
    assert_eq!(
        ws_mode["output_contract"]["properties"]["artifact"]["properties"]["spec"]["properties"]["artifact_kind"]
            ["const"],
        json!("workshop_view")
    );
    assert_eq!(
        ws_mode["output_contract"]["grounding_rules"]["require_observed_ontology_schema"],
        json!(true)
    );

    // 2. POST /api/sessions with functions_editing & workshop_builder injects exact contracts into HarnessContext
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "P2 FDE Engineer",
                "provider": "mock",
                "model": "mock-1",
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let (fn_sess_st, fn_sess) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "title": "Functions Editing Session",
                "mode": "functions_editing",
                "message": "Write a row_transform to normalize Shipment ETA"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(fn_sess_st, StatusCode::OK, "{fn_sess}");
    assert_eq!(fn_sess["mode"], json!("functions_editing"));
    let fn_sess_id = Uuid::parse_str(fn_sess["id"].as_str().unwrap()).unwrap();
    let fn_ctx = build_harness_context(&state, fn_sess_id, None, None)
        .await
        .expect("functions_editing harness context");
    assert!(
        fn_ctx
            .system_prompt
            .contains("Active AI FDE Mode: functions_editing")
    );
    assert!(
        fn_ctx
            .system_prompt
            .contains("\"artifact_kind\": \"wasm_function\"")
    );
    assert!(fn_ctx.system_prompt.contains("\"const\":\"wasm_function\""));
    assert!(fn_ctx.system_prompt.contains("Sandbox only: true"));
    let fn_fde_ctx = fn_ctx.fde_mode.expect("functions_editing fde_mode");
    assert_eq!(fn_fde_ctx.mode, "functions_editing");
    assert_eq!(fn_fde_ctx.default_artifact_kind, "wasm_function");
    assert!(fn_fde_ctx.sandbox_only);
    assert!(
        fn_fde_ctx
            .blocked_tools
            .contains(&"ontology_merge_branch".to_string())
    );

    let (ws_sess_st, ws_sess) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "title": "Workshop Builder Session",
                "mode": "workshop_builder",
                "message": "Build Shipment Control Tower view"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ws_sess_st, StatusCode::OK, "{ws_sess}");
    assert_eq!(ws_sess["mode"], json!("workshop_builder"));
    let ws_sess_id = Uuid::parse_str(ws_sess["id"].as_str().unwrap()).unwrap();
    let ws_ctx = build_harness_context(&state, ws_sess_id, None, None)
        .await
        .expect("workshop_builder harness context");
    assert!(
        ws_ctx
            .system_prompt
            .contains("Active AI FDE Mode: workshop_builder")
    );
    assert!(
        ws_ctx
            .system_prompt
            .contains("\"artifact_kind\": \"workshop_view\"")
    );
    assert!(ws_ctx.system_prompt.contains("\"const\":\"workshop_view\""));
    assert!(ws_ctx.system_prompt.contains("Sandbox only: true"));
    let ws_fde_ctx = ws_ctx.fde_mode.expect("workshop_builder fde_mode");
    assert_eq!(ws_fde_ctx.mode, "workshop_builder");
    assert_eq!(ws_fde_ctx.default_artifact_kind, "workshop_view");
    assert!(ws_fde_ctx.sandbox_only);
    assert!(
        ws_fde_ctx
            .blocked_tools
            .contains(&"ontology_save_object_view".to_string())
    );
}

#[tokio::test]
async fn fde_p2_wasm_function_and_workshop_view_proposals_validation_digest_four_eyes_and_apply_receipt()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_bridge_foundry(None, Vec::new()).await;
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    *foundry_state.impact_response.lock().await = Some(json!({
        "ontology": "SupplyOps",
        "ontologyRelease": "rel-supply-2026-12",
        "affectedProperties": [{ "objectType": "Shipment", "property": "eta" }],
        "affectedObjectTypes": ["Shipment"],
        "affectedDataSources": [],
        "affectedDerivedProperties": [],
        "affectedInterfaces": [],
        "affectedFunctions": [],
        "affectedActions": [],
        "affectedAgentProfiles": [],
        "affectedProcesses": [],
        "affectedDecisionPolicies": [],
        "affectedAutomationRules": []
    }));

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "P2 FDE Team", "p2-fde-team").await;
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "P2 SupplyOps Foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "SupplyOps"
                },
                "tool_allowlist": [
                    "ontology_analyze_change_impact",
                    "ontology_list_resources"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Malformed wasm_function & workshop_view artifacts fail closed with 400
    for (label, expected_err, mode, bad_artifact) in [
        (
            "wasm_function missing name",
            "requires a non-empty string 'name'",
            "functions_editing",
            json!({ "kind": "wasm_function", "source": "return 1;" }),
        ),
        (
            "wasm_function blank source",
            "source must be a non-empty string",
            "functions_editing",
            json!({ "kind": "wasm_function", "name": "normalize_eta", "source": "   " }),
        ),
        (
            "wasm_function bad language",
            "unsupported wasm_function language",
            "functions_editing",
            json!({
                "kind": "wasm_function",
                "spec": { "name": "normalize_eta", "language": "ruby", "source": "return 1;" }
            }),
        ),
        (
            "wasm_function bad function kind",
            "unsupported wasm_function kind",
            "functions_editing",
            json!({
                "kind": "wasm_function",
                "spec": { "name": "normalize_eta", "kind": "shell_exec", "source": "return 1;" }
            }),
        ),
        (
            "wasm_function bad test_cases",
            "test_cases must be a JSON array",
            "functions_editing",
            json!({
                "kind": "wasm_function",
                "spec": { "name": "normalize_eta", "source": "return 1;", "test_cases": {} }
            }),
        ),
        (
            "workshop_view missing view_id and title",
            "requires a non-empty string 'view_id' or 'title'",
            "workshop_builder",
            json!({ "kind": "workshop_view", "object_type": "Shipment" }),
        ),
        (
            "workshop_view missing object_type",
            "requires a non-empty string 'object_type'",
            "workshop_builder",
            json!({ "kind": "workshop_view", "view_id": "tower-1", "title": "Tower" }),
        ),
        (
            "workshop_view non-array kpis",
            "kpis must be a JSON array",
            "workshop_builder",
            json!({
                "kind": "workshop_view",
                "spec": {
                    "view_id": "tower-1",
                    "title": "Tower",
                    "object_type": "Shipment",
                    "kpis": "bad"
                }
            }),
        ),
    ] {
        let (bad_st, bad_body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/fde/proposals",
                json!({
                    "mcp_server_id": server.id,
                    "title": format!("Bad {label}"),
                    "goal": "Should reject malformed artifact",
                    "ontology_release": "rel-supply-2026-12",
                    "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                    "run_impact_evolve": false,
                    "mode": mode,
                    "artifact": bad_artifact
                }),
                &[
                    ("x-mdn-agents-roles", "admin"),
                    ("x-mdn-agents-subject", "author-alice"),
                ],
            ),
        )
        .await;
        assert_eq!(bad_st, StatusCode::BAD_REQUEST, "{label}: {bad_body}");
        assert!(
            bad_body["error"]
                .as_str()
                .unwrap_or_default()
                .contains(expected_err),
            "{label}: expected '{expected_err}', got {bad_body}"
        );
    }

    // 2. Valid wasm_function proposal lifecycle: deterministic digest -> reload -> four-eyes -> apply-receipt (mismatch 409, valid 200, replay 409)
    let fn_artifact = json!({
        "kind": "wasm_function",
        "target_ontology": "SupplyOps",
        "base_release_digest": "base-rel-supply-v1",
        "spec": {
            "artifact_kind": "wasm_function",
            "name": "normalize_eta_utc",
            "kind": "row_transform",
            "language": "typescript",
            "source": "export function transform(row: { eta: string }) {\n  return { ...row, eta: row.eta.trim() };\n}",
            "test_cases": [
                { "name": "trims eta", "input": { "eta": " 2026-12-08Z " }, "expected": { "eta": "2026-12-08Z" } },
                { "name": "preserves clean eta", "input": { "eta": "2026-12-09Z" }, "expected": { "eta": "2026-12-09Z" } }
            ]
        }
    });
    let fn_expected_digest = compute_artifact_digest(&fn_artifact);
    let (fn_create_st, fn_created) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Normalize Shipment ETA WASM Function",
                "goal": "Author deterministic ETA normalization transform",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "mode": "functions_editing",
                "artifact": fn_artifact,
                "diff_summary": {
                    "summary": "Add pure normalize_eta_utc row_transform",
                    "added": [{ "name": "normalize_eta_utc", "type": "wasm_function" }],
                    "modified": [],
                    "removed": []
                },
                "verification_receipt": {
                    "status": "passed",
                    "iterations": 2,
                    "preview_metrics": { "sandbox_tests_passed": 2 },
                    "validation_errors": []
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_create_st, StatusCode::OK, "{fn_created}");
    let fn_prop_id = fn_created["id"].as_str().unwrap().to_string();
    assert_eq!(fn_created["mode"], json!("functions_editing"));
    assert_eq!(fn_created["status"], json!("awaiting_human_approval"));
    assert_eq!(fn_created["artifact_digest"], json!(fn_expected_digest));

    // Creator self-approve -> 403; distinct reviewer -> 200
    let (fn_self_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{fn_prop_id}/approve"),
            json!({ "comment": "self approve blocked" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_self_st, StatusCode::FORBIDDEN);

    let (fn_approve_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{fn_prop_id}/approve"),
            json!({ "comment": "Sandbox tests verified" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_approve_st, StatusCode::OK);

    // Digest mismatch -> 409
    let (fn_mismatch_st, fn_mismatch_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{fn_prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": "0".repeat(64),
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_mismatch_st, StatusCode::CONFLICT, "{fn_mismatch_body}");

    // Matching digest -> 200 applied with wasm_function receipt fields
    let (fn_apply_st, fn_applied) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{fn_prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": fn_expected_digest,
                "outcome": "applied",
                "result": {
                    "function_name": "normalize_eta_utc",
                    "function_id": "fn-supply-eta-001",
                    "sandbox_tests_passed": 2,
                    "release_digest": "rel-fn-digest-778899"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_apply_st, StatusCode::OK, "{fn_applied}");
    assert_eq!(fn_applied["status"], json!("applied"));
    assert_eq!(
        fn_applied["execution_receipt"]["function_name"],
        json!("normalize_eta_utc")
    );
    assert_eq!(
        fn_applied["execution_receipt"]["function_id"],
        json!("fn-supply-eta-001")
    );
    assert_eq!(
        fn_applied["execution_receipt"]["sandbox_tests_passed"],
        json!(2)
    );
    assert_eq!(
        fn_applied["execution_receipt"]["release_digest"],
        json!("rel-fn-digest-778899")
    );

    // Replay -> 409
    let (fn_replay_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{fn_prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": fn_expected_digest,
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_replay_st, StatusCode::CONFLICT);

    // 3. Valid workshop_view proposal lifecycle
    let ws_artifact = json!({
        "kind": "workshop_view",
        "target_ontology": "SupplyOps",
        "base_release_digest": "base-rel-supply-v1",
        "spec": {
            "artifact_kind": "workshop_view",
            "view_id": "shipment-control-tower",
            "title": "Shipment Control Tower",
            "object_type": "Shipment",
            "kpis": [
                { "id": "late_shipments", "label": "Late Shipments", "property": "eta" }
            ],
            "columns": [
                { "property": "shipment_id" },
                { "property": "eta" },
                { "property": "status" }
            ],
            "filters": [{ "property": "status" }],
            "actions": [{ "action_type": "ExpediteShipment" }]
        }
    });
    let ws_expected_digest = compute_artifact_digest(&ws_artifact);
    let (ws_create_st, ws_created) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/fde/proposals",
            json!({
                "mcp_server_id": server.id,
                "title": "Shipment Control Tower View",
                "goal": "Build grounded operational Workshop view for Shipment",
                "ontology_release": "rel-supply-2026-12",
                "changed_properties": [{ "object_type": "Shipment", "property": "eta" }],
                "run_impact_evolve": false,
                "mode": "workshop_builder",
                "artifact": ws_artifact,
                "diff_summary": {
                    "summary": "Create Shipment Control Tower Workshop view",
                    "added": [{ "name": "shipment-control-tower", "type": "workshop_view" }],
                    "modified": [],
                    "removed": []
                },
                "verification_receipt": {
                    "status": "passed",
                    "iterations": 1,
                    "validation_errors": []
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(ws_create_st, StatusCode::OK, "{ws_created}");
    let ws_prop_id = ws_created["id"].as_str().unwrap().to_string();
    assert_eq!(ws_created["mode"], json!("workshop_builder"));
    assert_eq!(ws_created["artifact_digest"], json!(ws_expected_digest));

    // Reload via GET /api/fde/proposals?mode=workshop_builder and GET /api/fde/proposals/:id
    let (ws_list_st, ws_list) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/fde/proposals?mode=workshop_builder")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "reviewer-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(ws_list_st, StatusCode::OK, "{ws_list}");
    assert_eq!(ws_list.as_array().unwrap().len(), 1);
    assert_eq!(ws_list[0]["id"], json!(ws_prop_id));

    let (ws_approve_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{ws_prop_id}/approve"),
            json!({ "comment": "Ontology grounding verified" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(ws_approve_st, StatusCode::OK);

    // Invalid sandbox_tests_passed type -> 400
    let (bad_rcpt_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{ws_prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": ws_expected_digest,
                "outcome": "applied",
                "sandbox_tests_passed": "not-a-bool-or-int"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(bad_rcpt_st, StatusCode::BAD_REQUEST);

    // Apply workshop_view -> 200
    let (ws_apply_st, ws_applied) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{ws_prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": ws_expected_digest,
                "outcome": "applied",
                "result": {
                    "view_id": "shipment-control-tower",
                    "installation_id": "inst-workshop-204",
                    "release_digest": "rel-ws-digest-112233"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(ws_apply_st, StatusCode::OK, "{ws_applied}");
    assert_eq!(ws_applied["status"], json!("applied"));
    assert_eq!(
        ws_applied["execution_receipt"]["view_id"],
        json!("shipment-control-tower")
    );
    assert_eq!(
        ws_applied["execution_receipt"]["installation_id"],
        json!("inst-workshop-204")
    );
    assert_eq!(
        ws_applied["execution_receipt"]["release_digest"],
        json!("rel-ws-digest-112233")
    );

    // Replay -> 409
    let (ws_replay_st, _) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{ws_prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": ws_expected_digest,
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(ws_replay_st, StatusCode::CONFLICT);

    foundry_handle.abort();
}

#[tokio::test]
async fn fde_ontology_assistant_mode_registry_session_context_and_runtime_tool_guard() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    // 1. GET /api/fde/modes exposes ontology_assistant alongside all 6 existing modes
    let (st, body) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/fde/modes")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["default_mode"], json!("exploration"));
    let modes = body["modes"].as_array().expect("modes array");
    assert_eq!(modes.len(), 8);
    let ids: Vec<&str> = modes.iter().filter_map(|m| m["id"].as_str()).collect();
    assert_eq!(
        ids,
        vec![
            "data_integration",
            "ontology_editing",
            "governance_triage",
            "exploration",
            "functions_editing",
            "workshop_builder",
            "ontology_assistant",
            "evolve",
        ]
    );
    let oa_mode = modes
        .iter()
        .find(|m| m["id"] == json!("ontology_assistant"))
        .expect("ontology_assistant mode");
    assert_eq!(oa_mode["label"], json!("Ontology Assistant"));
    assert!(
        oa_mode["description"]
            .as_str()
            .unwrap_or_default()
            .contains("本体业务助手")
    );
    assert_eq!(
        oa_mode["default_artifact_kind"],
        json!("read_only_analysis")
    );
    assert_eq!(
        oa_mode["allowed_tool_scopes"],
        json!(["read", "dry_run", "governed_action"])
    );
    assert_eq!(
        oa_mode["output_contract"]["assistant_rules"]["strict_mcp_server_allowlist"],
        json!(true)
    );
    assert_eq!(
        oa_mode["output_contract"]["assistant_rules"]["no_silent_state_mutation"],
        json!(true)
    );
    assert_eq!(
        oa_mode["safety_boundaries"]["allow_auto_apply"],
        json!(false)
    );

    // 2. Register PersonalLife and MDNCompany MCP servers under a shared team
    let team = create_bridge_test_team(app.clone(), None, "Assistant Team", "assistant-team").await;
    let (grant_st, grant_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/provider-access", team.id),
            json!({ "provider_name": "mock", "model_allowlist": ["mock-1"] }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(grant_st, StatusCode::OK, "{grant_body}");
    let personal_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "PersonalLife Foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": "http://127.0.0.1:4781/mcp",
                    "pinned_ontology": "PersonalLife"
                },
                "tool_allowlist": [
                    "describe_ontology",
                    "query_ontology",
                    "ontology_follow_links",
                    "apply_ontology_action",
                    "ontology_merge_branch"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let company_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "MDNCompany Foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": "http://127.0.0.1:4782/mcp",
                    "pinned_ontology": "MDNCompany"
                },
                "tool_allowlist": ["describe_ontology", "query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "PersonalLife Assistant Agent",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "mcp_server_ids": [personal_server.id, company_server.id],
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 3. Create session in ontology_assistant mode pinned to PersonalLife MCP server
    let (sess_st, sess_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "title": "PersonalLife Assistant",
                "mode": "ontology_assistant",
                "mcp_server_id": personal_server.id,
                "message": "查看蔡詩穎的关系并草拟母女关系动作"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sess_st, StatusCode::OK, "{sess_body}");
    assert_eq!(sess_body["mode"], json!("ontology_assistant"));
    assert_eq!(sess_body["mcp_server_id"], json!(personal_server.id));
    assert_eq!(sess_body["target_ontology"], json!("PersonalLife"));
    let session_id = Uuid::parse_str(sess_body["id"].as_str().unwrap()).unwrap();

    let ctx = build_harness_context(&state, session_id, None, None)
        .await
        .expect("ontology_assistant harness context");
    assert!(
        ctx.system_prompt
            .contains("Active AI FDE Mode: ontology_assistant")
    );
    assert!(ctx.system_prompt.contains("ontology_follow_links"));
    let fde_ctx = ctx.fde_mode.expect("ontology_assistant fde_mode context");
    assert_eq!(fde_ctx.mode, "ontology_assistant");
    assert_eq!(fde_ctx.default_artifact_kind, "read_only_analysis");

    // 4. Runtime MCP server/mode guards:
    //    - Allowed read & governed action tools on bound PersonalLife server pass
    assert!(
        state
            .mcp_server_for_session_tool(session_id, "PersonalLife Foundry", "query_ontology")
            .await
            .expect("query_ontology allowed")
            .is_some()
    );
    assert!(
        state
            .mcp_server_for_session_tool(
                session_id,
                "PersonalLife Foundry",
                "apply_ontology_action",
            )
            .await
            .expect("governed apply_ontology_action allowed by server allowlist")
            .is_some()
    );
    //    - Platform/schema mutation tool blocked by ontology_assistant mode even if on server allowlist
    let blocked_err = state
        .mcp_server_for_session_tool(session_id, "PersonalLife Foundry", "ontology_merge_branch")
        .await
        .expect_err("ontology_merge_branch must be blocked in ontology_assistant mode");
    assert_eq!(blocked_err.status, StatusCode::FORBIDDEN);
    assert!(blocked_err.message.contains("ontology_assistant"));

    //    - Cross-ontology MCP server call rejected by pinned session.mcp_server_id
    let cross_server_err = state
        .mcp_server_for_session_tool(session_id, "MDNCompany Foundry", "query_ontology")
        .await
        .expect_err("pinned PersonalLife session must reject MDNCompany MCP server");
    assert_eq!(cross_server_err.status, StatusCode::FORBIDDEN);
    assert!(cross_server_err.message.contains("bound MCP server"));
}

#[tokio::test]
async fn fde_proposals_and_sessions_enforce_cross_ontology_and_mcp_server_isolation() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let team = create_bridge_test_team(app.clone(), None, "Isolation Team", "isolation-team").await;
    let (grant_st, grant_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/provider-access", team.id),
            json!({ "provider_name": "mock", "model_allowlist": ["mock-1"] }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(grant_st, StatusCode::OK, "{grant_body}");
    let personal_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "PersonalLife Gateway",
                "transport": "streamable_http",
                "config": {
                    "endpoint": "http://127.0.0.1:4781/mcp",
                    "pinned_ontology": "PersonalLife"
                },
                "tool_allowlist": ["describe_ontology", "query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let company_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "MDNCompany Gateway",
                "transport": "streamable_http",
                "config": {
                    "endpoint": "http://127.0.0.1:4782/mcp",
                    "pinned_ontology": "MDNCompany"
                },
                "tool_allowlist": ["describe_ontology", "query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Agents: per-ontology PersonalLife, per-ontology MDNCompany (standing wake), shared multi-ontology, generic
    let personal_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "PersonalLife AI FDE",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "mcp_server_ids": [personal_server.id],
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let company_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "MDNCompany Standing Wake Agent",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "mcp_server_ids": [company_server.id],
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let shared_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Shared Multi-Ontology FDE",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "mcp_server_ids": [personal_server.id, company_server.id],
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let generic_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Unscoped Generic Agent",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Fail-closed POST /api/sessions checks
    let (mismatch_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": shared_agent.id,
                "title": "Mismatched ontology",
                "mcp_server_id": personal_server.id,
                "target_ontology": "MDNCompany"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(mismatch_st, StatusCode::BAD_REQUEST);

    let (outside_allowlist_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": personal_agent.id,
                "title": "Cross-agent MCP server",
                "mcp_server_id": company_server.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(outside_allowlist_st, StatusCode::FORBIDDEN);

    // Create sessions covering legacy agent-scoped, explicit session-scoped, ambiguous unscoped, and generic
    let s_personal_legacy: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": personal_agent.id,
                "title": "PersonalLife Legacy Session",
                "mode": "ontology_assistant"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let s_company_standing: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": company_agent.id,
                "title": "MDNCompany Machinery Exception-Wake Inbox (Standing)",
                "mode": "governance_triage"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let s_shared_personal: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": shared_agent.id,
                "title": "Shared Agent PersonalLife Drawer",
                "mode": "ontology_assistant",
                "mcp_server_id": personal_server.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        s_shared_personal.target_ontology.as_deref(),
        Some("PersonalLife")
    );
    let s_shared_company: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": shared_agent.id,
                "title": "Shared Agent MDNCompany Drawer",
                "mode": "data_integration",
                "mcp_server_id": company_server.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        s_shared_company.target_ontology.as_deref(),
        Some("MDNCompany")
    );
    let s_shared_unscoped: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": shared_agent.id,
                "title": "Shared Agent Unscoped Session"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let s_generic: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": generic_agent.id,
                "title": "Generic Session"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let session_ids = |rows: &Value| -> std::collections::HashSet<Uuid> {
        rows.as_array()
            .expect("sessions array")
            .iter()
            .map(|row| Uuid::parse_str(row["id"].as_str().unwrap()).unwrap())
            .collect()
    };

    // GET /api/sessions?mcp_server_id=<personal> isolates PersonalLife cleanly (no MDNCompany standing wake!)
    let (st, personal_by_server) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/sessions?mcp_server_id={}",
                personal_server.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{personal_by_server}");
    assert_eq!(
        session_ids(&personal_by_server),
        std::collections::HashSet::from([s_personal_legacy.id, s_shared_personal.id])
    );

    // GET /api/sessions?target_ontology=PersonalLife & ?ontology=personallife match identically
    for query in ["target_ontology=PersonalLife", "ontology=personallife"] {
        let (st, rows) = request_value(
            app.clone(),
            Request::builder()
                .method("GET")
                .uri(format!("/api/sessions?{query}"))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{rows}");
        assert_eq!(
            session_ids(&rows),
            std::collections::HashSet::from([s_personal_legacy.id, s_shared_personal.id]),
            "query={query}"
        );
    }

    // GET /api/sessions?mcp_server_id=<company> & ?target_ontology=MDNCompany isolate MDNCompany
    let (st, company_by_server) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/sessions?mcp_server_id={}", company_server.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{company_by_server}");
    assert_eq!(
        session_ids(&company_by_server),
        std::collections::HashSet::from([s_company_standing.id, s_shared_company.id])
    );

    // GET /api/sessions?agent_id & ?mode compose cleanly
    let (st, by_agent) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/sessions?agent_id={}", company_agent.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{by_agent}");
    assert_eq!(
        session_ids(&by_agent),
        std::collections::HashSet::from([s_company_standing.id])
    );

    let (st, by_mode) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/sessions?mode=ontology_assistant")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{by_mode}");
    assert_eq!(
        session_ids(&by_mode),
        std::collections::HashSet::from([s_personal_legacy.id, s_shared_personal.id])
    );

    // Conflicting ontology filters & invalid status fail closed with 400
    let (conflict_st, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/sessions?target_ontology=PersonalLife&ontology=MDNCompany")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(conflict_st, StatusCode::BAD_REQUEST);

    let (bad_status_st, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/sessions?status=invalid_state")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(bad_status_st, StatusCode::BAD_REQUEST);

    // Unfiltered GET /api/sessions preserves full backward compatibility
    let (all_st, all_rows) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/sessions")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(all_st, StatusCode::OK, "{all_rows}");
    let all_ids = session_ids(&all_rows);
    for expected in [
        s_personal_legacy.id,
        s_company_standing.id,
        s_shared_personal.id,
        s_shared_company.id,
        s_shared_unscoped.id,
        s_generic.id,
    ] {
        assert!(all_ids.contains(&expected));
    }

    // Create persisted FDE proposals on PersonalLife vs MDNCompany and verify GET /api/fde/proposals isolation
    let now = Utc::now();
    let personal_prop_id = Uuid::new_v4();
    let company_prop_id = Uuid::new_v4();
    let company_fallback_prop_id = Uuid::new_v4();
    for (id, server_id, title, mode, artifact, impact_plan) in [
        (
            personal_prop_id,
            personal_server.id,
            "PersonalLife Person Link Draft",
            "ontology_assistant",
            Some(json!({
                "kind": "read_only_analysis",
                "target_ontology": "PersonalLife",
                "spec": { "object_type": "Person" }
            })),
            json!({ "ontology": "PersonalLife", "impact_digest": "a".repeat(64), "matched_targets": [] }),
        ),
        (
            company_prop_id,
            company_server.id,
            "MDNCompany CRM Pipeline Update",
            "data_integration",
            Some(json!({
                "kind": "pipeline_draft",
                "target_ontology": "MDNCompany",
                "spec": { "pipeline": "crm_sync" }
            })),
            json!({ "ontology": "MDNCompany", "impact_digest": "b".repeat(64), "matched_targets": [] }),
        ),
        (
            company_fallback_prop_id,
            company_server.id,
            "MDNCompany Legacy Unannotated Proposal",
            "governance_triage",
            None,
            json!({ "impact_digest": "c".repeat(64), "matched_targets": [] }),
        ),
    ] {
        let digest = artifact.as_ref().map(compute_artifact_digest);
        state
            .create_fde_proposal(FdeProposalRecord {
                id,
                proposal_id: id,
                tenant_id: state.tenant_id,
                team_id: team.id,
                project_id: None,
                mcp_server_id: server_id,
                work_item_id: None,
                approval_id: None,
                agent_release_id: None,
                title: title.to_string(),
                goal: format!("Goal for {title}"),
                status: "awaiting_human_approval".to_string(),
                approval_required: true,
                blocking_reasons: vec![],
                input_samples: json!({}),
                generated_changes: json!({}),
                catalog_resource_count: 0,
                impact_plan,
                sample_diff_digest: None,
                sample_diff_response: None,
                unified_bundle: None,
                evolve_result: None,
                approved_by: None,
                approved_at: None,
                approval_comment: None,
                rejected_by: None,
                rejected_at: None,
                rejection_reason: None,
                cancelled_by: None,
                cancelled_at: None,
                cancel_reason: None,
                delivery_readback: None,
                applied_by: None,
                applied_at: None,
                execution_receipt: None,
                created_by: "author-alice".to_string(),
                created_at: now,
                updated_at: now,
                mode: Some(mode.to_string()),
                artifact,
                artifact_digest: digest,
                diff_summary: None,
                verification_receipt: None,
                viewer_subject_id: None,
                viewer_can_approve: None,
                viewer_approval_block_reason: None,
                audit_history: vec![],
            })
            .await
            .unwrap();
    }

    let proposal_ids = |rows: &Value| -> std::collections::HashSet<Uuid> {
        rows.as_array()
            .expect("proposals array")
            .iter()
            .map(|row| Uuid::parse_str(row["id"].as_str().unwrap()).unwrap())
            .collect()
    };

    let (st, p_by_server) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/fde/proposals?mcp_server_id={}",
                personal_server.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{p_by_server}");
    assert_eq!(
        proposal_ids(&p_by_server),
        std::collections::HashSet::from([personal_prop_id])
    );

    for query in [
        "target_ontology=PersonalLife",
        "ontology=personallife",
        &format!(
            "mcp_server_id={}&target_ontology=PersonalLife",
            personal_server.id
        ),
    ] {
        let (st, rows) = request_value(
            app.clone(),
            Request::builder()
                .method("GET")
                .uri(format!("/api/fde/proposals?{query}"))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{rows}");
        assert_eq!(
            proposal_ids(&rows),
            std::collections::HashSet::from([personal_prop_id]),
            "query={query}"
        );
    }

    // MDNCompany ontology filter includes both explicit artifact/impact_plan and server pinned_ontology fallback
    let (st, company_props) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/fde/proposals?target_ontology=MDNCompany")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{company_props}");
    assert_eq!(
        proposal_ids(&company_props),
        std::collections::HashSet::from([company_prop_id, company_fallback_prop_id])
    );

    // Cross-scope combination (PersonalLife server + MDNCompany ontology) returns empty
    let (st, cross_props) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/fde/proposals?mcp_server_id={}&target_ontology=MDNCompany",
                personal_server.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{cross_props}");
    assert!(cross_props.as_array().unwrap().is_empty());

    // Conflicting target_ontology and ontology params fail closed with 400
    let (prop_conflict_st, _) = request_value(
        app,
        Request::builder()
            .method("GET")
            .uri("/api/fde/proposals?target_ontology=PersonalLife&ontology=MDNCompany")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(prop_conflict_st, StatusCode::BAD_REQUEST);
}
