use super::*;
use axum::http::HeaderMap as AxumHeaderMap;
use axum::response::IntoResponse;
use axum::routing::{get, post};

#[derive(Clone)]
struct MockMdnFoundryState {
    expected_bearer: Option<String>,
    calls: Arc<tokio::sync::Mutex<Vec<MockFoundryCall>>>,
    teardown_sessions: Arc<tokio::sync::Mutex<Vec<String>>>,
}

#[derive(Debug, Clone)]
struct MockFoundryCall {
    method: String,
    tool_name: Option<String>,
    arguments: Option<Value>,
    tenant_header: Option<String>,
    session_header: Option<String>,
    tool_call_header: Option<String>,
    protocol_version_header: Option<String>,
}

async fn mock_foundry_health(
    State(state): State<MockMdnFoundryState>,
    headers: AxumHeaderMap,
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
    (
        StatusCode::OK,
        Json(json!({"status": "ok", "ontologyRelease": "rel-v1"})),
    )
        .into_response()
}

async fn mock_foundry_mcp_delete(
    State(state): State<MockMdnFoundryState>,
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

async fn mock_foundry_mcp(
    State(state): State<MockMdnFoundryState>,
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
    let tool_call_header = headers
        .get("x-mdn-agents-tool-call-id")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let protocol_version_header = headers
        .get("mcp-protocol-version")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);

    match method.as_str() {
        "initialize" => {
            state.calls.lock().await.push(MockFoundryCall {
                method,
                tool_name: None,
                arguments: None,
                tenant_header,
                session_header,
                tool_call_header,
                protocol_version_header,
            });
            let mut response = Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": { "name": "mdn-foundry-mock", "version": "0.10.0" }
                }
            }))
            .into_response();
            response.headers_mut().insert(
                axum::http::HeaderName::from_static("mcp-session-id"),
                axum::http::HeaderValue::from_static("mdn-sess-001"),
            );
            response
        }
        "notifications/initialized" => {
            state.calls.lock().await.push(MockFoundryCall {
                method,
                tool_name: None,
                arguments: None,
                tenant_header,
                session_header,
                tool_call_header,
                protocol_version_header,
            });
            StatusCode::ACCEPTED.into_response()
        }
        "tools/list" => {
            let cursor = body.pointer("/params/cursor").and_then(Value::as_str);
            state.calls.lock().await.push(MockFoundryCall {
                method,
                tool_name: None,
                arguments: body.get("params").cloned(),
                tenant_header,
                session_header,
                tool_call_header,
                protocol_version_header,
            });
            let result = if cursor == Some("page-2") {
                json!({
                    "tools": [
                        {
                            "name": "query_ontology",
                            "description": "Duplicate across pages should deduplicate",
                            "annotations": { "readOnlyHint": true }
                        },
                        {
                            "name": "ontology_executionTrace",
                            "description": "Read execution trace",
                            "annotations": { "readOnlyHint": true }
                        },
                        {
                            "name": "ontology_recordTraceCorrelation",
                            "description": "Attach external run trace correlation",
                            "annotations": { "readOnlyHint": false }
                        }
                    ]
                })
            } else {
                json!({
                    "tools": [
                        {
                            "name": "query_ontology",
                            "description": "Query authorized objects and links",
                            "annotations": { "readOnlyHint": true, "openWorldHint": false }
                        },
                        {
                            "name": "execute_ontology",
                            "description": "Read-only composition against live Ontology",
                            "annotations": { "readOnlyHint": true }
                        },
                        {
                            "name": "apply_ontology_action",
                            "description": "Submit a published Action",
                            "annotations": { "readOnlyHint": false, "destructiveHint": true }
                        }
                    ],
                    "nextCursor": "page-2"
                })
            };
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result
            }))
            .into_response()
        }
        "tools/call" => {
            let tool_name = body
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let args = body
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            state.calls.lock().await.push(MockFoundryCall {
                method,
                tool_name: Some(tool_name.clone()),
                arguments: Some(args.clone()),
                tenant_header,
                session_header,
                tool_call_header,
                protocol_version_header,
            });

            if matches!(tool_name.as_str(), "query_ontology" | "evaluate_ontology") {
                if args.get("echo_secret_400").and_then(Value::as_bool) == Some(true) {
                    let leaked = state.expected_bearer.as_deref().unwrap_or("none");
                    return (
                        StatusCode::BAD_REQUEST,
                        format!(
                            "rejected request after long prefix {} Authorization: Bearer {leaked}",
                            "x".repeat(240)
                        ),
                    )
                        .into_response();
                }
                if args.get("echo_secret_rpc_err").and_then(Value::as_bool) == Some(true) {
                    let leaked = state.expected_bearer.as_deref().unwrap_or("none");
                    return Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32603,
                            "message": format!("internal error echoing {leaked} and Bearer extra-secret-xyz")
                        }
                    }))
                    .into_response();
                }
                if args.get("return_408").and_then(Value::as_bool) == Some(true) {
                    return (StatusCode::REQUEST_TIMEOUT, "upstream timeout").into_response();
                }
                // Built-in reads use regular scope keys. Only service tools accept underscored keys.
                if args.get("_ontology").is_some() || args.get("_organization").is_some() {
                    return Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "isError": true,
                            "content": [{ "type": "text", "text": "Unrecognized key(s) in strict query_ontology object" }]
                        }
                    }))
                    .into_response();
                }
                let payload = json!({
                    "ontology": args.get("ontology").cloned().unwrap_or(Value::Null),
                    "items": [{ "type": "Account", "id": "acc_001", "name": "Acme Corp" }]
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

            if tool_name == "ontology_recordTraceCorrelation" {
                // Respond via Streamable HTTP SSE with UTF-8 BOM, non-message ping event,
                // colliding server-to-client request id=2, progress notification, and final result.
                let server_ping_req = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "ping"
                });
                let progress_event = json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/progress",
                    "params": { "progressToken": "p1", "progress": 1, "message": "correlating" }
                });
                let final_event = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "structuredContent": {
                            "correlated": true,
                            "ontology": args.get("_ontology").cloned().unwrap_or(Value::Null),
                            "organization": args.get("_organization").cloned().unwrap_or(Value::Null),
                            "externalRunId": args.get("externalRunId").cloned().unwrap_or(Value::Null)
                        },
                        "content": [{ "type": "text", "text": "correlated" }]
                    }
                });
                let sse_body = format!(
                    "\u{feff}event: ping\r\ndata: keepalive-non-json\r\n\r\nevent: message\r\ndata: {}\r\n\r\nevent: message\r\ndata: {}\r\n\r\nevent: message\r\ndata: {}\r\n\r\n",
                    server_ping_req, progress_event, final_event
                );
                return (
                    StatusCode::OK,
                    [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                    sse_body,
                )
                    .into_response();
            }

            if tool_name == "apply_ontology_action" {
                if args.get("fail_action").and_then(Value::as_bool) == Some(true) {
                    let leaked = state.expected_bearer.as_deref().unwrap_or("none");
                    return Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "isError": true,
                            "content": [{ "type": "text", "text": format!("Submission criteria failed: opportunity already closed ({leaked})") }]
                        }
                    }))
                    .into_response();
                }
                let payload = json!({
                    "applied": true,
                    "ontology": args.get("ontology").cloned().unwrap_or(Value::Null),
                    "action": args.get("action").cloned().unwrap_or(Value::Null),
                    "requestId": args.get("requestId").cloned().unwrap_or(Value::Null)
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

            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("Unknown tool {tool_name}") }
            }))
            .into_response()
        }
        other => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("Unsupported method {other}") }
        }))
        .into_response(),
    }
}

async fn spawn_mock_mdn_foundry(
    expected_bearer: Option<&str>,
) -> (
    std::net::SocketAddr,
    MockMdnFoundryState,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock mdn foundry");
    let addr = listener.local_addr().expect("mock foundry addr");
    let mock_state = MockMdnFoundryState {
        expected_bearer: expected_bearer.map(ToString::to_string),
        calls: Arc::new(tokio::sync::Mutex::new(Vec::new())),
        teardown_sessions: Arc::new(tokio::sync::Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .route("/health", get(mock_foundry_health))
        .route(
            "/mcp",
            post(mock_foundry_mcp).delete(mock_foundry_mcp_delete),
        )
        .with_state(mock_state.clone());
    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve mock mdn foundry");
    });
    (addr, mock_state, handle)
}

async fn spawn_mock_vault_for_secret(
    path: &str,
    key: &str,
    secret_value: &str,
    vault_token: &str,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock vault");
    let addr = listener.local_addr().expect("mock vault addr");
    let expected_token = vault_token.to_string();
    let key_owned = key.to_string();
    let value_owned = secret_value.to_string();
    let route_path = format!("/v1/secret/data/{path}");
    let app = Router::new().route(
        &route_path,
        get(move |headers: AxumHeaderMap| {
            let expected_token = expected_token.clone();
            let key_owned = key_owned.clone();
            let value_owned = value_owned.clone();
            async move {
                let token = headers
                    .get("x-vault-token")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default();
                if token != expected_token {
                    return (StatusCode::FORBIDDEN, Json(json!({"errors": ["denied"]})))
                        .into_response();
                }
                let mut data = serde_json::Map::new();
                data.insert(key_owned, json!(value_owned));
                (StatusCode::OK, Json(json!({ "data": { "data": data } }))).into_response()
            }
        }),
    );
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve mock vault");
    });
    (addr, handle)
}

async fn create_test_team(app: Router, tenant_id: Option<Uuid>, name: &str, slug: &str) -> Team {
    let mut org_req = Request::builder()
        .method("POST")
        .uri("/api/organizations")
        .header("content-type", "application/json")
        .header("x-mdn-agents-roles", "admin")
        .header("x-mdn-agents-subject", "mcp-test-admin");
    if let Some(tid) = tenant_id {
        org_req = org_req.header("x-mdn-agents-tenant-id", tid.to_string());
    }
    let org: Organization = request_json(
        app.clone(),
        org_req
            .body(Body::from(
                json!({"name": format!("{name} Org"), "slug": format!("{slug}-org")}).to_string(),
            ))
            .expect("valid org req"),
    )
    .await;

    let mut team_req = Request::builder()
        .method("POST")
        .uri(format!("/api/organizations/{}/teams", org.id))
        .header("content-type", "application/json")
        .header("x-mdn-agents-roles", "admin")
        .header("x-mdn-agents-subject", "mcp-test-admin");
    if let Some(tid) = tenant_id {
        team_req = team_req.header("x-mdn-agents-tenant-id", tid.to_string());
    }
    let team: Team = request_json(
        app.clone(),
        team_req
            .body(Body::from(json!({"name": name, "slug": slug}).to_string()))
            .expect("valid team req"),
    )
    .await;

    for (user_id, role) in [
        ("demo-operator", "operator"),
        ("requester-alice", "operator"),
        ("approver-bob", "approver"),
    ] {
        let mut mem_req = Request::builder()
            .method("POST")
            .uri(format!("/api/organizations/{}/memberships", org.id))
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "mcp-test-admin");
        if let Some(tid) = tenant_id {
            mem_req = mem_req.header("x-mdn-agents-tenant-id", tid.to_string());
        }
        let (status, body) = request_value(
            app.clone(),
            mem_req
                .body(Body::from(
                    json!({
                        "user_id": user_id,
                        "team_id": team.id,
                        "role": role
                    })
                    .to_string(),
                ))
                .expect("valid membership req"),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "membership failed for {user_id}: {body}"
        );
    }

    team
}

#[test]
fn on_behalf_of_is_opt_in_and_checks_both_secret_references() {
    let lookup =
        |key: &str| (key == "MDN_AGENTS_MCP_ALLOWED_HOSTS").then(|| "127.0.0.1".to_string());
    let parse = |v: &Value| {
        crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config_with_lookup(v, &lookup)
    };
    let mut config =
        json!({"endpoint":"http://127.0.0.1/mcp","auth_secret_ref":"vault:gateway#token"});
    assert!(parse(&config).is_ok());
    let signer = json!({"signing_key_ref":"vault:gateway#signer", "key_id":"agents-1"});
    config["on_behalf_of"] = signer.clone();
    parse(&config).expect("accept an explicit signer with the default policy");
    assert_eq!(
        crate::mcp_config_secret_refs(&config),
        ["vault:gateway#signer", "vault:gateway#token"]
    );
    for mode in ["service", "refuse"] {
        config["on_behalf_of"]["without_person"] = json!(mode);
        assert!(parse(&config).is_ok());
    }
    for (name, value) in [
        ("key_id", json!("")),
        ("key_id", json!("k".repeat(201))),
        ("signing_key_ref", json!("plain")),
        ("without_person", json!("allow")),
        ("unexpected", json!(true)),
    ] {
        config["on_behalf_of"] = signer.clone();
        config["on_behalf_of"][name] = value;
        assert!(parse(&config).is_err(), "invalid {name}");
    }
    for value in [
        Value::Null,
        json!(["vault:gateway#signer", "agents-1", "refuse"]),
    ] {
        config["on_behalf_of"] = value;
        assert!(parse(&config).is_err());
    }
    config["on_behalf_of"] = signer;
    config.as_object_mut().unwrap().remove("auth_secret_ref");
    assert!(parse(&config).is_err());
}

#[tokio::test]
async fn streamable_http_mcp_config_validation_rejects_secrets_ssrf_and_invalid_pins() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "foundry.internal,127.0.0.1");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let team = create_test_team(
        app.clone(),
        None,
        "Streamable HTTP Validation Team",
        "streamable-http-validation-team",
    )
    .await;

    // 1. Missing endpoint
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "missing-endpoint",
                "transport": "streamable_http",
                "config": {}
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 2. Plaintext secret keys rejected (top-level, camelCase, kebab-case, nested objects/arrays)
    let plaintext_configs = [
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "bearer_token": "raw"}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "apiKey": "raw"}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "x-api-key": "raw"}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "headers": {"Authorization": "Bearer sk-123"}}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "nested": [{"bearerToken": "raw"}]}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "unknown_extra_key": "nope"}),
    ];
    for (idx, cfg) in plaintext_configs.iter().enumerate() {
        let (status, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/teams/{}/mcp-servers", team.id),
                json!({
                    "name": format!("plaintext-{idx}"),
                    "transport": "streamable_http",
                    "config": cfg
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "expected config #{idx} to be rejected, got {body}"
        );
    }

    // 3. SSRF / unsafe URLs rejected (including CGNAT/Alibaba IMDS, IPv6 transition/embedded prefixes, query strings)
    let unsafe_endpoints = [
        ("file:///etc/passwd", StatusCode::BAD_REQUEST),
        (
            "http://user:pass@127.0.0.1:4100/mcp",
            StatusCode::BAD_REQUEST,
        ),
        (
            "http://127.0.0.1:4100/mcp?api_key=raw",
            StatusCode::BAD_REQUEST,
        ),
        (
            "http://127.0.0.1:4100/mcp#fragment",
            StatusCode::BAD_REQUEST,
        ),
        (
            "http://169.254.169.254/latest/meta-data",
            StatusCode::FORBIDDEN,
        ),
        (
            "http://100.100.100.200/latest/meta-data",
            StatusCode::FORBIDDEN,
        ),
        ("http://0.0.0.0:4100/mcp", StatusCode::FORBIDDEN),
        ("http://[fe80::1]:4100/mcp", StatusCode::FORBIDDEN),
        ("http://[::ffff:169.254.169.254]/mcp", StatusCode::FORBIDDEN),
        ("http://[::169.254.169.254]/mcp", StatusCode::FORBIDDEN),
        (
            "http://[64:ff9b::169.254.169.254]/mcp",
            StatusCode::FORBIDDEN,
        ),
        (
            "http://[::ffff:0:169.254.169.254]/mcp",
            StatusCode::FORBIDDEN,
        ),
        ("http://[2002:a9fe:a9fe::1]/mcp", StatusCode::FORBIDDEN),
        ("http://[2001:0::1]/mcp", StatusCode::FORBIDDEN),
        (
            "http://[fd00:ec2::254]/latest/meta-data",
            StatusCode::FORBIDDEN,
        ),
    ];
    for (idx, (endpoint, expected_status)) in unsafe_endpoints.iter().enumerate() {
        let res = crate::mcp_gateway::validate_streamable_http_url_with_lookup(
            endpoint,
            "config.endpoint",
            &|_| None,
        );
        let err = res.expect_err(&format!("unsafe endpoint #{idx} {endpoint} must fail"));
        assert_eq!(
            err.status, *expected_status,
            "endpoint {endpoint} should return {expected_status}, got {}",
            err.status
        );
    }

    // 4. Loopback & localhost rejected when MDN_AGENTS_MCP_ALLOWED_HOSTS is unset, and empty allowlist fails closed
    for loopback_url in [
        "http://127.0.0.1:4100/mcp",
        "http://[::1]:4100/mcp",
        "http://localhost:4100/mcp",
        "http://[::ffff:127.0.0.1]:4100/mcp",
        "http://[fd12:3456:789a::1]:4100/mcp",
    ] {
        let err = crate::mcp_gateway::validate_streamable_http_url_with_lookup(
            loopback_url,
            "config.endpoint",
            &|_| None,
        )
        .expect_err(&format!("unallowlisted {loopback_url} must be rejected"));
        assert_eq!(err.status, StatusCode::FORBIDDEN);
    }
    let empty_allowlist_err = crate::mcp_gateway::validate_streamable_http_url_with_lookup(
        "https://foundry.internal/mcp",
        "config.endpoint",
        &|key| match key {
            "MDN_AGENTS_MCP_ALLOWED_HOSTS" => Some(" , ".to_string()),
            _ => None,
        },
    )
    .expect_err("empty MDN_AGENTS_MCP_ALLOWED_HOSTS must fail closed");
    assert_eq!(empty_allowlist_err.status, StatusCode::FORBIDDEN);

    // Trailing dot and non-canonical IPv6 match allowlist cleanly
    assert!(
        crate::mcp_gateway::validate_streamable_http_url_with_lookup(
            "https://foundry.internal.:4100/mcp",
            "config.endpoint",
            &|key| match key {
                "MDN_AGENTS_MCP_ALLOWED_HOSTS" => Some("foundry.internal:4100".to_string()),
                _ => None,
            },
        )
        .is_ok()
    );
    assert!(
        crate::mcp_gateway::validate_streamable_http_url_with_lookup(
            "http://[::1]:4100/mcp",
            "config.endpoint",
            &|key| match key {
                "MDN_AGENTS_MCP_ALLOWED_HOSTS" => Some("[0:0:0:0:0:0:0:1]:4100".to_string()),
                _ => None,
            },
        )
        .is_ok()
    );

    // 5. health_url origin/scheme mismatch rejected (P0-2)
    let mismatched_health_configs = [
        json!({
            "endpoint": "https://foundry.internal/mcp",
            "health_url": "http://foundry.internal/health"
        }),
        json!({
            "endpoint": "https://foundry.internal/mcp",
            "health_url": "https://127.0.0.1/health"
        }),
        json!({
            "endpoint": "http://127.0.0.1:4100/mcp",
            "health_url": "http://127.0.0.1:4101/health"
        }),
    ];
    for (idx, cfg) in mismatched_health_configs.iter().enumerate() {
        let (status, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/teams/{}/mcp-servers", team.id),
                json!({
                    "name": format!("health-mismatch-{idx}"),
                    "transport": "streamable_http",
                    "config": cfg
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "mismatched health_url #{idx} must fail: {body}"
        );
    }

    // 6. Invalid pinned_ontology, pinned_organization_id, timeout, discovery_mode
    let invalid_configs = [
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "pinned_ontology": "operation_forge"}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "pinned_organization_id": "UPPER_BAD"}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "timeout_seconds": 0}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "timeout_seconds": 61}),
        json!({"endpoint": "http://127.0.0.1:4100/mcp", "discovery_mode": "unsafe_all"}),
    ];
    for (idx, cfg) in invalid_configs.iter().enumerate() {
        let (status, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/teams/{}/mcp-servers", team.id),
                json!({
                    "name": format!("invalid-cfg-{idx}"),
                    "transport": "streamable_http",
                    "config": cfg
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "invalid config #{idx} should fail: {body}"
        );
    }

    // 7. P0-1: Unregistered or cross-team auth_secret_ref rejected fail-closed
    let team_b = create_test_team(app.clone(), None, "Other Team B", "other-team-b").await;
    state
        .create_secret_record(CreateSecretRecord {
            name: "team-b-only-token".to_string(),
            path: "mcp/team-b-foundry".to_string(),
            key: "bearer_token".to_string(),
            scope_type: "team".to_string(),
            scope_id: Some(team_b.id),
            value: None,
        })
        .await
        .expect("create team B secret record");
    for (idx, auth_ref) in [
        "vault:providers/openai#api_key",
        "vault:mcp/team-b-foundry#bearer_token",
    ]
    .iter()
    .enumerate()
    {
        let (status, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/teams/{}/mcp-servers", team.id),
                json!({
                    "name": format!("unauth-secret-{idx}"),
                    "transport": "streamable_http",
                    "config": {
                        "endpoint": "http://127.0.0.1:4100/mcp",
                        "auth_secret_ref": auth_ref
                    }
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "unauthorized secret ref {auth_ref} must be rejected: {body}"
        );
    }

    // 8. Forged rollout metadata is stripped on POST (cannot forge rollback)
    let forged: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "forged-rollout-strip",
                "transport": "streamable_http",
                "config": {
                    "endpoint": "http://127.0.0.1:4100/mcp",
                    "last_rollout": {
                        "id": Uuid::new_v4(),
                        "status": "applied",
                        "previous_snapshot": { "transport": "streamable_http", "config": { "endpoint": "file:///etc/passwd" }, "status": "active" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert!(forged.config.get("last_rollout").is_none());

    // 9. PATCH cannot switch legacy server to streamable_http without valid endpoint
    let legacy: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "legacy-server",
                "transport": "http",
                "config": {}
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (patch_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/teams/{}/mcp-servers/{}", team.id, legacy.id),
            json!({ "transport": "streamable_http" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(patch_status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn streamable_http_mcp_mdn_foundry_discover_health_vault_sse_and_scope_pinning() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let secret_token = "foundry-live-secret-token-98765-very-long-jwt-segment-aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd";
    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_mdn_foundry(Some(secret_token)).await;
    let (vault_addr, vault_handle) = spawn_mock_vault_for_secret(
        "mcp/mdn-foundry",
        "bearer_token",
        secret_token,
        "vault-dev-token",
    )
    .await;

    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_addr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{vault_addr}"));
    let _g_mount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_token = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-dev-token");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    // Deliberately leave global mcp_gateway_config = None to prove streamable_http works standalone.
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_test_team(
        app.clone(),
        None,
        "MDN Foundry Integration Team",
        "mdn-foundry-integration-team",
    )
    .await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider access");

    // Register team-scoped SecretRecord authorizing vault:mcp/mdn-foundry#bearer_token for this team
    state
        .create_secret_record(CreateSecretRecord {
            name: "mdn-foundry-bearer".to_string(),
            path: "mcp/mdn-foundry".to_string(),
            key: "bearer_token".to_string(),
            scope_type: "team".to_string(),
            scope_id: Some(team.id),
            value: None,
        })
        .await
        .expect("register team secret record");

    // 1. Register MDN Foundry ontology-pinned server (for built-in object tools + actions)
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "mdn-foundry-crm",
                "transport": "streamable-http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "health_url": format!("http://{foundry_addr}/health"),
                    "auth_secret_ref": "vault:mcp/mdn-foundry#bearer_token",
                    "timeout_seconds": 10,
                    "discovery_mode": "read_only",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": []
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(server.transport, "streamable_http");
    assert_eq!(
        server.config["auth_secret_ref"],
        "vault:mcp/mdn-foundry#bearer_token"
    );

    // Also register org-pinned MDN Foundry service server (for ontology_* service tools with _organization pinning)
    let org_service_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "mdn-foundry-org-services",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "health_url": format!("http://{foundry_addr}/health"),
                    "auth_secret_ref": "vault:mcp/mdn-foundry#bearer_token",
                    "timeout_seconds": 10,
                    "discovery_mode": "all",
                    "pinned_ontology": "OperationForge",
                    "pinned_organization_id": "acme-prod"
                },
                "tool_allowlist": ["query_ontology", "evaluate_ontology", "query_ontology_sql", "ontology_recordTraceCorrelation"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(org_service_server.transport, "streamable_http");

    // 2. Discover tools over paginated tools/list with discovery_mode = "read_only" (deduplicated across pages)
    let discovered: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers/{}/discover", team.id, server.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        discovered.tool_allowlist,
        vec![
            "execute_ontology".to_string(),
            "ontology_executionTrace".to_string(),
            "query_ontology".to_string()
        ],
        "read_only discovery must include only readOnlyHint=true tools and exclude write actions"
    );
    // Verify session DELETE teardown happened after discovery
    assert!(
        !foundry_state.teardown_sessions.lock().await.is_empty(),
        "discovery must tear down stateful MCP session via HTTP DELETE"
    );

    // Disabled server cannot run discovery (P2-3)
    let _: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/teams/{}/mcp-servers/{}/status", team.id, server.id),
            json!({ "status": "disabled" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (disabled_disc_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers/{}/discover", team.id, server.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(disabled_disc_status, StatusCode::BAD_REQUEST);
    let _: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/teams/{}/mcp-servers/{}/status", team.id, server.id),
            json!({ "status": "active" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 3. Health check succeeds without global gateway and without leaking secret values
    let health: McpServerHealth = request_json(
        app.clone(),
        Request::builder()
            .uri(format!(
                "/api/teams/{}/mcp-servers/{}/health",
                team.id, server.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("health req"),
    )
    .await;
    assert!(
        health.healthy,
        "expected healthy, issues: {:?}",
        health.issues
    );
    assert_eq!(health.checks["transport_mode"], "streamable_http");
    assert_eq!(health.checks["endpoint_reachable"], true);
    assert_eq!(health.checks["auth_secret_resolved"], true);
    assert_eq!(health.checks["secret_values_loaded"], false);
    assert_eq!(health.checks["pinned_ontology"], "OperationForge");
    let health_json = serde_json::to_string(&health).expect("serialize health");
    assert!(
        !health_json.contains(secret_token),
        "health response must never leak resolved Bearer token"
    );

    // 4. Explicitly allowlist write/governance tools for governed execution tests
    let _: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/teams/{}/mcp-servers/{}", team.id, server.id),
            json!({
                "tool_allowlist": [
                    "execute_ontology",
                    "query_ontology",
                    "apply_ontology_action"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Create team-bound agent + session
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Foundry Governance Agent",
                "team_id": team.id,
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["mcp.call"],
                "system_prompt": "Use MDN Foundry MCP tools"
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
            json!({
                "agent_id": agent.id,
                "title": "Foundry MCP Session"
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;

    let make_tool_call = |args: Value| ToolCall {
        id: Uuid::new_v4(),
        session_id: session.id,
        event_id: None,
        tool_name: "mcp.call".to_string(),
        args,
        task_grant_id: None,
        normalized_args_hash: None,
        target_binding: json!({}),
        status: "running".to_string(),
        risk_level: "high".to_string(),
        policy_decision: json!({}),
        result: None,
        error: None,
        started_at: None,
        completed_at: None,
        created_at: Utc::now(),
    };

    // 5. Direct McpCallTool execution (query_ontology JSON + pinning fail-closed + SSE + error redaction)
    let tool = McpCallTool;
    let query_tc = make_tool_call(json!({
        "server": "mdn-foundry-crm",
        "tool": "query_ontology",
        "args": { "query": { "type": "Account" } }
    }));
    let query_out = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: query_tc.args.clone(),
            },
            &query_tc,
        )
        .await
        .expect("query_ontology call");
    assert_eq!(query_out["transport"], "streamable_http");
    assert_eq!(query_out["pinned_ontology"], "OperationForge");
    assert_eq!(query_out["result"]["ontology"], "OperationForge");
    assert_eq!(query_out["result"]["items"][0]["id"], "acc_001");

    // Fail-closed: execute_ontology cannot enforce wire-level pinned_ontology -> 403 BEFORE HTTP
    let calls_before_exec_deny = foundry_state.calls.lock().await.len();
    let exec_onto_err = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({
                    "server": "mdn-foundry-crm",
                    "tool": "execute_ontology",
                    "args": { "code": "async () => 1" }
                }),
            },
            &query_tc,
        )
        .await
        .expect_err("execute_ontology must fail closed when pinned_ontology is set");
    assert_eq!(exec_onto_err.status, StatusCode::FORBIDDEN);
    assert_eq!(
        foundry_state.calls.lock().await.len(),
        calls_before_exec_deny
    );

    // Fail-closed: nested conflicting ontology key rejected BEFORE HTTP
    let nested_err = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({
                    "server": "mdn-foundry-crm",
                    "tool": "query_ontology",
                    "args": { "query": { "ontologyName": "OtherCustomerOntology" } }
                }),
            },
            &query_tc,
        )
        .await
        .expect_err("nested conflicting ontologyName must be rejected");
    assert_eq!(nested_err.status, StatusCode::FORBIDDEN);
    assert_eq!(
        foundry_state.calls.lock().await.len(),
        calls_before_exec_deny
    );

    // Fail-closed: non-object args rejected BEFORE HTTP
    let non_obj_err = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({
                    "server": "mdn-foundry-crm",
                    "tool": "query_ontology",
                    "args": ["not-an-object"]
                }),
            },
            &query_tc,
        )
        .await
        .expect_err("non-object MCP args must be rejected");
    assert_eq!(non_obj_err.status, StatusCode::BAD_REQUEST);

    // Check the actual wire arguments for each scoped read, including matching caller input.
    for (name, args) in [
        ("query_ontology", json!({ "query": { "type": "Account" } })),
        (
            "evaluate_ontology",
            json!({ "function": "Summary", "input": {} }),
        ),
        (
            "query_ontology",
            json!({ "ontology": "OperationForge", "organization": "acme-prod", "query": { "type": "Account" } }),
        ),
    ] {
        let call = make_tool_call(
            json!({"server": "mdn-foundry-org-services", "tool": name, "args": args}),
        );
        tool.execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: call.args.clone(),
            },
            &call,
        )
        .await
        .expect("scoped read");
        let mut expected = args;
        expected["ontology"] = json!("OperationForge");
        expected["organization"] = json!("acme-prod");
        if name == "query_ontology" {
            expected["query"]["limit"] = json!(50);
        }
        let calls = foundry_state.calls.lock().await;
        let recorded = calls
            .iter()
            .rev()
            .find(|c| c.tool_name.as_deref() == Some(name))
            .unwrap();
        assert_eq!(recorded.arguments.as_ref(), Some(&expected));
    }

    let before_denials = foundry_state.calls.lock().await.len();
    for (name, args) in [
        ("query_ontology", json!({"organization": "elsewhere"})),
        (
            "query_ontology",
            json!({"query": {"where": {"_organization": "elsewhere"}}}),
        ),
        ("evaluate_ontology", json!({"ontology": "Elsewhere"})),
        (
            "evaluate_ontology",
            json!({"input": [{"orgId": "elsewhere"}]}),
        ),
        ("query_ontology", json!({"taskId": Uuid::new_v4()})),
        ("evaluate_ontology", json!({"scenarioId": Uuid::new_v4()})),
        ("query_ontology_sql", json!({})),
    ] {
        let call = make_tool_call(
            json!({"server": "mdn-foundry-org-services", "tool": name, "args": args}),
        );
        let err = tool
            .execute(
                &state,
                &ExecuteTool {
                    session_id: session.id,
                    task_grant_id: None,
                    args: call.args.clone(),
                },
                &call,
            )
            .await
            .expect_err("scope must be enforceable before dispatch");
        assert_eq!(err.status, StatusCode::FORBIDDEN, "{name}: {args}");
    }
    assert_eq!(foundry_state.calls.lock().await.len(), before_denials);

    // SSE response on ontology_recordTraceCorrelation (BOM + non-message ping + colliding server request id=2 + progress + result)
    let sse_tc = make_tool_call(json!({
        "server": "mdn-foundry-org-services",
        "tool": "ontology_recordTraceCorrelation",
        "args": { "requestId": "req-42", "externalRunId": "mf-run-42", "sourceSystem": "mdn-agents" }
    }));
    let sse_out = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: sse_tc.args.clone(),
            },
            &sse_tc,
        )
        .await
        .expect("SSE ontology_recordTraceCorrelation call");
    assert_eq!(sse_out["result"]["correlated"], true);
    assert_eq!(sse_out["result"]["ontology"], "OperationForge");
    assert_eq!(sse_out["result"]["organization"], "acme-prod");
    assert_eq!(sse_out["result"]["externalRunId"], "mf-run-42");

    // Cross-organization nested mismatch rejected fail-closed BEFORE HTTP
    let org_mismatch_err = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({
                    "server": "mdn-foundry-org-services",
                    "tool": "ontology_recordTraceCorrelation",
                    "args": { "nested": { "organizationId": "other-org" }, "externalRunId": "mf-run-43" }
                }),
            },
            &sse_tc,
        )
        .await
        .expect_err("cross-organization nested argument must be rejected");
    assert_eq!(org_mismatch_err.status, StatusCode::FORBIDDEN);

    // Verify trace headers, negotiated protocolVersion ("2025-03-26"), and pinned arguments arrived
    {
        let calls = foundry_state.calls.lock().await;
        let last_call = calls
            .iter()
            .rev()
            .find(|c| c.tool_name.as_deref() == Some("ontology_recordTraceCorrelation"))
            .expect("recorded trace correlation call");
        assert_eq!(last_call.method, "tools/call");
        assert_eq!(
            last_call.protocol_version_header.as_deref(),
            Some("2025-03-26"),
            "post-initialize calls must send negotiated MCP-Protocol-Version"
        );
        assert_eq!(
            last_call
                .arguments
                .as_ref()
                .and_then(|v| v.get("_ontology"))
                .and_then(Value::as_str),
            Some("OperationForge")
        );
        assert_eq!(
            last_call
                .arguments
                .as_ref()
                .and_then(|v| v.get("_organization"))
                .and_then(Value::as_str),
            Some("acme-prod")
        );
        assert_eq!(
            last_call.tenant_header.as_deref(),
            Some(state.tenant_id.to_string().as_str())
        );
        assert_eq!(
            last_call.session_header.as_deref(),
            Some(session.id.to_string().as_str())
        );
        assert_eq!(
            last_call.tool_call_header.as_deref(),
            Some(sse_tc.id.to_string().as_str())
        );
    }

    // P1-3 & P1-4: Redact BEFORE truncate on 4xx, redact JSON-RPC error, redact isError, and accurate execution_outcome_known
    let err_400 = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({
                    "server": "mdn-foundry-crm",
                    "tool": "query_ontology",
                    "args": { "echo_secret_400": true }
                }),
            },
            &query_tc,
        )
        .await
        .expect_err("400 error expected");
    assert!(err_400.execution_outcome_known);
    assert!(!err_400.message.contains("foundry-live-secret-token"));

    let err_rpc = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({
                    "server": "mdn-foundry-crm",
                    "tool": "query_ontology",
                    "args": { "echo_secret_rpc_err": true }
                }),
            },
            &query_tc,
        )
        .await
        .expect_err("-32603 error expected");
    assert!(
        !err_rpc.execution_outcome_known,
        "-32603 internal JSON-RPC error must leave execution_outcome_known=false"
    );
    assert!(!err_rpc.message.contains("foundry-live-secret-token"));
    assert!(!err_rpc.message.contains("extra-secret-xyz"));

    let err_408 = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({
                    "server": "mdn-foundry-crm",
                    "tool": "query_ontology",
                    "args": { "return_408": true }
                }),
            },
            &query_tc,
        )
        .await
        .expect_err("408 error expected");
    assert!(
        !err_408.execution_outcome_known,
        "HTTP 408 Request Timeout must leave execution_outcome_known=false"
    );

    // 6. Approved execution path (commit_write TaskGrant + ApprovalCommitToken bound to endpoint & pinned_ontology)
    let write_def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "MDN Foundry Commit Write Workflow",
                "entrypoint": format!("mdn-foundry-commit-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": [],
                            "write": [],
                            "external_write": ["mcp.call"]
                        },
                        "connector_scope": {
                            "mode": "commit_write",
                            "allowed_connector_ids": ["mdn-foundry-crm"],
                            "allowed_tool_names": ["apply_ontology_action"],
                            "tenant_scope": {},
                            "side_effect_classes": ["account_mutation"]
                        },
                        "approval_policy": {
                            "ontology_read_before_action_override": {
                                "enabled": true,
                                "reason": "commit_token_binding_and_target_drift_test_fixture"
                            }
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
    let write_run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({ "workflow_definition_id": write_def["id"] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    let root_task_grant_id = write_run.root_task_grant_id.expect("root task grant");

    let (exec_status, exec_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": write_run.primary_session_id,
                "task_grant_id": root_task_grant_id,
                "args": {
                    "server": "mdn-foundry-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-approved-1",
                        "input": { "opportunityId": "opp_001", "stage": "Proposal" }
                    }
                }
            }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(
        exec_status,
        StatusCode::OK,
        "expected approval request: {exec_body}"
    );
    assert_eq!(exec_body["status"], "approval_required");
    let approval_id =
        Uuid::parse_str(exec_body["approval_id"].as_str().expect("approval_id")).expect("uuid");

    // Verify waiting tool_call target_binding captures streamable_http endpoint & pinned_ontology
    let waiting_tc = state
        .list_tool_calls(Some(write_run.primary_session_id))
        .await
        .expect("waiting tool calls")
        .into_iter()
        .find(|tc| tc.tool_name == "mcp.call")
        .expect("waiting mcp.call");
    assert_eq!(
        waiting_tc.target_binding["endpoint"],
        format!("http://{foundry_addr}/mcp")
    );
    assert_eq!(
        waiting_tc.target_binding["pinned_ontology"],
        "OperationForge"
    );

    let (approve_status, approve_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/approvals/{approval_id}/approve"))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-bob")
            .body(Body::empty())
            .expect("valid approve req"),
    )
    .await;
    assert_eq!(
        approve_status,
        StatusCode::OK,
        "approval failed: {approve_body}"
    );

    let tool_calls = state
        .list_tool_calls(Some(write_run.primary_session_id))
        .await
        .expect("tool calls");
    let approved_tc = tool_calls
        .iter()
        .find(|tc| tc.tool_name == "mcp.call")
        .expect("approved mcp.call tool call");
    assert_eq!(approved_tc.status, "completed");
    let tc_result = approved_tc.result.as_ref().expect("tool result");
    assert_eq!(tc_result["transport"], "streamable_http");
    assert_eq!(tc_result["secret_refs_resolved_count"], 1);
    assert_eq!(tc_result["result"]["applied"], true);
    assert_eq!(tc_result["result"]["ontology"], "OperationForge");
    assert_eq!(tc_result["result"]["requestId"], "req-approved-1");

    // P1-4 Target Binding Drift check: mutating pinned_ontology between request and approval rejects approval!
    let (exec2_status, exec2_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": write_run.primary_session_id,
                "task_grant_id": root_task_grant_id,
                "args": {
                    "server": "mdn-foundry-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-drift-2",
                        "input": { "opportunityId": "opp_002", "stage": "Proposal" }
                    }
                }
            }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(exec2_status, StatusCode::OK);
    let approval2_id =
        Uuid::parse_str(exec2_body["approval_id"].as_str().expect("approval2_id")).expect("uuid");
    let _: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "PATCH",
            &format!("/api/teams/{}/mcp-servers/{}", team.id, server.id),
            json!({
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "health_url": format!("http://{foundry_addr}/health"),
                    "auth_secret_ref": "vault:mcp/mdn-foundry#bearer_token",
                    "timeout_seconds": 10,
                    "discovery_mode": "read_only",
                    "pinned_ontology": "DifferentOntology"
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (drift_approve_status, drift_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/approvals/{approval2_id}/approve"))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-bob")
            .body(Body::empty())
            .expect("drift approve req"),
    )
    .await;
    assert_eq!(
        drift_approve_status,
        StatusCode::FORBIDDEN,
        "mutating server pinned_ontology after request must reject approval: {drift_body}"
    );

    // Verify audit logs never leak the Bearer token
    let audits = state
        .list_audit_logs(Some(write_run.primary_session_id))
        .await
        .expect("audits");
    let audits_json = serde_json::to_string(&audits).expect("serialize audits");
    assert!(!audits_json.contains(secret_token));

    // 7. MCP isError=true returns deterministic known failure AND redacts Bearer token
    let fail_err = tool
        .execute(
            &state,
            &ExecuteTool {
                session_id: session.id,
                task_grant_id: None,
                args: json!({
                    "server": "mdn-foundry-crm",
                    "tool": "apply_ontology_action",
                    "args": { "fail_action": true }
                }),
            },
            &query_tc,
        )
        .await
        .expect_err("isError=true must return AppError");
    assert!(fail_err.execution_outcome_known);
    assert!(fail_err.message.contains("Submission criteria failed"));
    assert!(!fail_err.message.contains("foundry-live-secret-token"));

    foundry_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn streamable_http_mcp_blocks_redirects_and_works_through_runtime_bridge() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    // 1. Redirect blocking (prevents SSRF / Authorization header leakage)
    let redir_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redirect server");
    let redir_addr = redir_listener.local_addr().expect("redir addr");
    let redir_app = Router::new()
        .route(
            "/mcp",
            post(|| async {
                (
                    StatusCode::FOUND,
                    [(
                        axum::http::header::LOCATION,
                        "http://169.254.169.254/latest",
                    )],
                )
            }),
        )
        .route(
            "/health",
            get(|| async {
                (
                    StatusCode::FOUND,
                    [(
                        axum::http::header::LOCATION,
                        "http://169.254.169.254/latest",
                    )],
                )
            }),
        );
    let redir_handle = tokio::spawn(async move {
        axum::serve(redir_listener, redir_app)
            .await
            .expect("serve redirect mock");
    });

    let cfg = StreamableHttpMcpServerConfig::from_config(&json!({
        "endpoint": format!("http://{redir_addr}/mcp"),
        "health_url": format!("http://{redir_addr}/health"),
        "timeout_seconds": 5
    }))
    .expect("valid redirect test cfg");
    let health_err = crate::mcp_gateway::streamable_http_mcp_health_check(
        &cfg,
        &crate::mcp_identity::McpIdentity::Service(None),
        &StreamableHttpMcpTraceContext::default(),
    )
    .await
    .expect_err("redirect on health must fail closed");
    assert_eq!(health_err.status, StatusCode::FORBIDDEN);

    let call_err = prepare_streamable_http_mcp_call(
        cfg,
        "query_ontology",
        &json!({}),
        &crate::mcp_identity::McpIdentity::Service(None),
        &StreamableHttpMcpTraceContext::default(),
    )
    .await
    .err()
    .expect("redirect on /mcp initialize must fail closed before commit");
    assert_eq!(call_err.status, StatusCode::FORBIDDEN);
    redir_handle.abort();

    // 2. End-to-end delegated runtime_bridge -> forge_tool_mcp_call -> streamable_http mock MDN Foundry
    let (foundry_addr, foundry_state, foundry_handle) = spawn_mock_mdn_foundry(None).await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_test_team(app.clone(), None, "Bridge MCP Team", "bridge-mcp-team").await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider access");
    let _: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "mdn-foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology"]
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
                "name": "Delegated Foundry Agent",
                "team_id": team.id,
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["mcp.call"],
                "system_prompt": "Delegated ontology reader"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Delegated Foundry Workflow",
                "entrypoint": format!("delegated-foundry-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "runtime_mode": "normal",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true,
                    "require_subagent_grant_attenuation": true
                },
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": { "read": ["mcp.call"], "write": [], "external_write": [] },
                        "connector_scope": {
                            "mode": "read_only",
                            "allowed_connector_ids": ["mdn-foundry"],
                            "allowed_tool_names": ["query_ontology"]
                        },
                        "max_tool_calls": 10,
                        "max_turns": 4
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": definition["id"],
                "input_payload": { "goal": "Query CRM accounts from MDN Foundry" }
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("run uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("steps req"),
    )
    .await;
    let step_id = Uuid::parse_str(steps[0]["id"].as_str().expect("step id")).expect("uuid");
    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/claim"),
            json!({
                "agent_id": agent.id,
                "worker_id": "bridge-mcp-worker",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let task_grant_id =
        Uuid::parse_str(claimed["task_grant"]["id"].as_str().expect("grant id")).expect("uuid");
    let context_packet_id =
        Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("packet id"))
            .expect("uuid");
    let actual_owner = claimed["step"]["claimed_by_worker"]
        .as_str()
        .expect("claimed owner")
        .to_string();
    let attempt_id = Uuid::new_v4();
    state
        .update_workflow_step_delegation_state(
            step_id,
            &actual_owner,
            Some(attempt_id),
            None,
            None,
            None,
        )
        .await
        .expect("bind active_attempt_id");
    state
        .update_workflow_run_delegation_state(run_id, Some("running".to_string()), None, None)
        .await
        .expect("mark delegation running");

    let (_, raw_bridge_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run_id,
            workflow_step_run_id: step_id,
            session_id,
            task_grant_id,
            context_packet_id,
            parent_bridge_token_id: None,
            attempt_id,
            worker_id: actual_owner,
            adapter_name: "claude_code".to_string(),
            allowed_surface: "mcp_bridge".to_string(),
            ttl_seconds: 300,
        })
        .await
        .expect("create runtime bridge token");

    let bridge_call = |id: u64| {
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_mcp_call",
                    "arguments": {
                        "server": "mdn-foundry",
                        "tool": "query_ontology",
                        "args": { "query": { "type": "Account" } }
                    }
                }
            }),
            &[("authorization", &format!("Bearer {raw_bridge_token}"))],
        )
    };
    let (bridge_status, bridge_resp) = request_value(app.clone(), bridge_call(7)).await;
    assert_eq!(
        bridge_status,
        StatusCode::OK,
        "bridge call failed: {bridge_resp}"
    );
    assert_eq!(bridge_resp["result"]["isError"], false);
    assert_eq!(
        bridge_resp["result"]["structuredContent"]["result"]["transport"],
        "streamable_http"
    );
    assert_eq!(
        bridge_resp["result"]["structuredContent"]["result"]["result"]["ontology"],
        "OperationForge"
    );
    assert_eq!(
        bridge_resp["result"]["structuredContent"]["result"]["result"]["items"][0]["name"],
        "Acme Corp"
    );

    // The bridge follows the model clearance. This server does not let MDN-Agents ask for it.
    let mut policy = serde_json::to_value(PolicyConfig::default()).expect("policy json");
    policy["oag_policy"]["model_clearance"] = json!("strict");
    let policy = serde_json::from_value(policy).expect("policy");
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
    let (_, refused) = request_value(app.clone(), bridge_call(8)).await;
    let refused = refused.to_string();
    assert!(refused.contains("clearance"), "{refused}");
    assert!(!refused.contains("Acme Corp"), "{refused}");
    let calls = foundry_state.calls.lock().await;
    let reads = calls
        .iter()
        .filter(|call| call.tool_name.as_deref() == Some("query_ontology"))
        .count();
    assert_eq!(reads, 1);

    foundry_handle.abort();
}

#[tokio::test]
#[ignore = "requires live postgres MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_streamable_http_mcp_persists_config_and_enforces_tenant_isolation() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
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
    for (tid, label) in [(tenant_a, "p8-a"), (tenant_b, "p8-b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(format!("Phase8 Tenant {label}"))
            .bind(format!("phase8-{label}-{}", tid.simple()))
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

    let (foundry_addr, _foundry_state, foundry_handle) = spawn_mock_mdn_foundry(None).await;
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
            .header("x-mdn-agents-subject", "pg-mcp-admin")
            .header("x-mdn-agents-tenant-id", tenant_id.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid pg tenant req")
    };

    let team_a = create_test_team(
        app_1.clone(),
        Some(tenant_a),
        "PG Foundry Team A",
        "pg-foundry-team-a",
    )
    .await;
    let team_b = create_test_team(
        app_1.clone(),
        Some(tenant_b),
        "PG Foundry Team B",
        "pg-foundry-team-b",
    )
    .await;

    // Register Tenant A secret record; verify Tenant B cannot attach Tenant A's secret_ref in Postgres RLS
    let (sec_status, _) = request_value(
        app_1.clone(),
        req(
            "POST",
            "/api/vault/secrets",
            tenant_a,
            json!({
                "name": "tenant-a-foundry-token",
                "path": "mcp/tenant-a-foundry",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team_a.id
            }),
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK);

    let (cross_secret_status, _) = request_value(
        app_1.clone(),
        req(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_b.id),
            tenant_b,
            json!({
                "name": "tenant-b-steal-secret",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "auth_secret_ref": "vault:mcp/tenant-a-foundry#bearer_token"
                }
            }),
        ),
    )
    .await;
    assert_eq!(
        cross_secret_status,
        StatusCode::FORBIDDEN,
        "Tenant B must not be able to bind Tenant A's Vault SecretRecord"
    );

    let created: McpServerRecord = request_json(
        app_1.clone(),
        req(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            tenant_a,
            json!({
                "name": "pg-mdn-foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "health_url": format!("http://{foundry_addr}/health"),
                    "discovery_mode": "read_only",
                    "pinned_ontology": "OperationForge",
                    "pinned_organization_id": "acme-pg"
                },
                "tool_allowlist": []
            }),
        ),
    )
    .await;

    let discovered: McpServerRecord = request_json(
        app_1.clone(),
        req(
            "POST",
            &format!(
                "/api/teams/{}/mcp-servers/{}/discover",
                team_a.id, created.id
            ),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(
        discovered.tool_allowlist,
        vec![
            "execute_ontology".to_string(),
            "ontology_executionTrace".to_string(),
            "query_ontology".to_string()
        ]
    );

    // Simulate API restart: fresh AppState on the same Postgres DB
    let state_2 = build_pg_state(tenant_a);
    let app_2 = build_router(state_2.clone());
    let (health_status, health_body) = request_value(
        app_2.clone(),
        req(
            "GET",
            &format!("/api/teams/{}/mcp-servers/{}/health", team_a.id, created.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(
        health_status,
        StatusCode::OK,
        "health failed: {health_body}"
    );
    assert_eq!(health_body["healthy"], true);
    assert_eq!(health_body["checks"]["transport_mode"], "streamable_http");
    assert_eq!(health_body["checks"]["pinned_ontology"], "OperationForge");
    assert_eq!(health_body["checks"]["pinned_organization_id"], "acme-pg");

    // Tenant B isolation: cannot read health or discover Tenant A's streamable_http MCP server
    let (cross_status, _) = request_value(
        app_2.clone(),
        req(
            "GET",
            &format!("/api/teams/{}/mcp-servers/{}/health", team_a.id, created.id),
            tenant_b,
            json!({}),
        ),
    )
    .await;
    assert_eq!(cross_status, StatusCode::NOT_FOUND);

    foundry_handle.abort();
}

#[tokio::test]
async fn warm_streamable_http_mcp_session_pool_reuses_handshake_and_recovers_on_404_expiry() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allowed_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let init_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let tool_call_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let active_session_id = Arc::new(tokio::sync::Mutex::new("warm-sess-1".to_string()));
    let expire_next_with_status = Arc::new(std::sync::atomic::AtomicU16::new(0));

    let init_c = init_count.clone();
    let call_c = tool_call_count.clone();
    let sid_state = active_session_id.clone();
    let expire_mode = expire_next_with_status.clone();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind warm mcp mock");
    let addr = listener.local_addr().expect("local addr");

    let router = Router::new().route(
        "/mcp",
        post(move |headers: AxumHeaderMap, Json(body): Json<Value>| {
            let init_c = init_c.clone();
            let call_c = call_c.clone();
            let sid_state = sid_state.clone();
            let expire_mode = expire_mode.clone();
            async move {
                let method = body
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = body.get("id").cloned().unwrap_or(json!(1));
                match method {
                    "initialize" => {
                        let n = init_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        let new_sid = format!("warm-sess-{n}");
                        *sid_state.lock().await = new_sid.clone();
                        let mut resp = Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-06-18",
                                "capabilities": { "tools": { "listChanged": false } },
                                "serverInfo": { "name": "warm-pool-mock", "version": "1.0.0" }
                            }
                        }))
                        .into_response();
                        resp.headers_mut().insert(
                            axum::http::HeaderName::from_static("mcp-session-id"),
                            axum::http::HeaderValue::from_str(&new_sid).expect("sid header"),
                        );
                        resp
                    }
                    "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        let forced = expire_mode.swap(0, std::sync::atomic::Ordering::SeqCst);
                        if forced == 404 {
                            return (StatusCode::NOT_FOUND, "Session not found").into_response();
                        }
                        if forced == 400 {
                            return (StatusCode::BAD_REQUEST, "MCP session expired")
                                .into_response();
                        }
                        if forced == 200 {
                            let _ = call_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            return Json(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": {
                                    "code": -32000,
                                    "message": "upstream readback failed (404)"
                                }
                            }))
                            .into_response();
                        }
                        let sent_sid = headers
                            .get("mcp-session-id")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        let expected_sid = sid_state.lock().await.clone();
                        if sent_sid != expected_sid {
                            return (StatusCode::NOT_FOUND, "Unknown session").into_response();
                        }
                        let call_num = call_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{
                                    "type": "text",
                                    "text": json!({
                                        "call_num": call_num,
                                        "session_id": sent_sid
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
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let cfg = crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config(&json!({
        "endpoint": format!("http://{addr}/mcp"),
        "pinned_ontology": "OperationForge"
    }))
    .expect("valid server cfg");
    let trace = crate::mcp_gateway::StreamableHttpMcpTraceContext::default();

    // 3 consecutive tools/call invocations must share a single MCP initialize handshake!
    for expected_call in 1..=3 {
        let resp = crate::mcp_gateway::call_streamable_http_mcp_tool(
            cfg.clone(),
            "query_ontology",
            &json!({ "query": { "type": "Opportunity" } }),
            &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-1")),
            &trace,
        )
        .await
        .expect("pooled mcp call");
        assert_eq!(resp.result["call_num"], json!(expected_call));
        assert_eq!(resp.result["session_id"], json!("warm-sess-1"));
    }
    assert_eq!(
        init_count.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "warm StreamableHttpMcpSession pool must reuse initialize across repeated tools/call invocations"
    );

    // Simulate server-side 404 session expiration -> pool must auto-evict, re-initialize once, and succeed!
    expire_next_with_status.store(404, std::sync::atomic::Ordering::SeqCst);
    let recovered_404 = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Opportunity" } }),
        &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-1")),
        &trace,
    )
    .await
    .expect("auto-reopen after 404 session expiry");
    assert_eq!(recovered_404.result["session_id"], json!("warm-sess-2"));
    assert_eq!(init_count.load(std::sync::atomic::Ordering::SeqCst), 2);

    // Simulate server-side 400 session-expired -> pool must auto-evict, re-initialize once, and succeed!
    expire_next_with_status.store(400, std::sync::atomic::Ordering::SeqCst);
    let recovered_400 = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Opportunity" } }),
        &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-1")),
        &trace,
    )
    .await
    .expect("auto-reopen after 400 session expiry");
    assert_eq!(recovered_400.result["session_id"], json!("warm-sess-3"));
    assert_eq!(init_count.load(std::sync::atomic::Ordering::SeqCst), 3);

    // HTTP-200 JSON-RPC application error mentioning "(404" must NEVER reopen or retry!
    let calls_before_rpc_err = tool_call_count.load(std::sync::atomic::Ordering::SeqCst);
    expire_next_with_status.store(200, std::sync::atomic::Ordering::SeqCst);
    let rpc_err = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Opportunity" } }),
        &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-1")),
        &trace,
    )
    .await
    .expect_err("HTTP-200 JSON-RPC error must fail without retry");
    assert!(rpc_err.message.contains("-32000"));
    assert_eq!(
        tool_call_count.load(std::sync::atomic::Ordering::SeqCst),
        calls_before_rpc_err + 1,
        "HTTP-200 JSON-RPC error must execute tools/call only once (zero retry)"
    );
    assert_eq!(
        init_count.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "HTTP-200 JSON-RPC error must not reopen warm MCP session"
    );

    // Concurrent prepare + abort teardown on one caller must not break an active sibling caller sharing the warm session!
    let prep_a = crate::mcp_gateway::prepare_streamable_http_mcp_call(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Opportunity" } }),
        &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-1")),
        &trace,
    )
    .await
    .expect("prepare A");
    let prep_b = crate::mcp_gateway::prepare_streamable_http_mcp_call(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Opportunity" } }),
        &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-1")),
        &trace,
    )
    .await
    .expect("prepare B");
    crate::mcp_gateway::teardown_prepared_streamable_http_mcp_call(
        prep_a,
        &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-1")),
        &trace,
    )
    .await;
    let sibling_resp = crate::mcp_gateway::execute_prepared_streamable_http_mcp_call(
        prep_b,
        &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-1")),
        &trace,
    )
    .await
    .expect("in-flight sibling prepared call must succeed after peer pre-commit teardown");
    assert_eq!(sibling_resp.result["session_id"], json!("warm-sess-3"));

    // Different bearer token must isolate onto its own warm session!
    let other_auth_resp = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg,
        "query_ontology",
        &json!({ "query": { "type": "Opportunity" } }),
        &crate::mcp_identity::McpIdentity::Service(Some("warm-pool-bearer-2")),
        &trace,
    )
    .await
    .expect("isolated bearer mcp call");
    assert_eq!(other_auth_resp.result["session_id"], json!("warm-sess-4"));
    assert_eq!(init_count.load(std::sync::atomic::Ordering::SeqCst), 4);

    server_handle.abort();
}

#[tokio::test]
async fn wave1_a3_error_classification_graph_limits_and_warm_mcp_circuit_breaker_e2e() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let wire_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let recorded_wire_args: Arc<tokio::sync::Mutex<Vec<(String, Value)>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let transient_429_remaining = Arc::new(std::sync::atomic::AtomicUsize::new(1));
    let mode = Arc::new(tokio::sync::Mutex::new("normal".to_string()));

    let wc = Arc::clone(&wire_calls);
    let rwa = Arc::clone(&recorded_wire_args);
    let t429 = Arc::clone(&transient_429_remaining);
    let mode_clone = Arc::clone(&mode);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a3 mock foundry");
    let addr = listener.local_addr().expect("a3 mock addr");
    let endpoint_url = format!("http://{addr}/mcp");

    let router = Router::new()
        .route("/health", get(|| async { Json(json!({ "status": "ok" })) }))
        .route(
            "/mcp",
            post(move |Json(payload): Json<Value>| {
                let wc = Arc::clone(&wc);
                let rwa = Arc::clone(&rwa);
                let t429 = Arc::clone(&t429);
                let mode_clone = Arc::clone(&mode_clone);
                async move {
                    let method = payload
                        .get("method")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let id = payload.get("id").cloned().unwrap_or(json!(1));
                    let current_mode = mode_clone.lock().await.clone();

                    if method == "notifications/initialized" {
                        return StatusCode::ACCEPTED.into_response();
                    }
                    if method == "initialize" {
                        if current_mode == "init_503" {
                            wc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            return (StatusCode::SERVICE_UNAVAILABLE, "foundry down")
                                .into_response();
                        }
                        if current_mode == "init_429" {
                            wc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            return (
                                StatusCode::TOO_MANY_REQUESTS,
                                [(axum::http::header::RETRY_AFTER, "2")],
                                Json(json!({
                                    "error": {
                                        "code": "RATE_LIMITED",
                                        "message": "init rate limited",
                                        "retryable": true,
                                        "retryAfterMs": 1200
                                    }
                                })),
                            )
                                .into_response();
                        }
                        return (
                            StatusCode::OK,
                            [("mcp-session-id", "a3-warm-sess-1")],
                            Json(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocolVersion": "2025-06-18",
                                    "capabilities": { "tools": {} },
                                    "serverInfo": { "name": "a3-mock-foundry", "version": "1.0.0" }
                                }
                            })),
                        )
                            .into_response();
                    }

                    if method == "tools/call" {
                        wc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let tool_name = payload["params"]["name"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string();
                        let args = payload["params"]["arguments"].clone();
                        rwa.lock().await.push((tool_name.clone(), args.clone()));

                        match current_mode.as_str() {
                            "transient_429" => {
                                if t429.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                                    return (
                                        StatusCode::TOO_MANY_REQUESTS,
                                        Json(json!({
                                            "error": {
                                                "code": "RATE_LIMITED",
                                                "message": "transient burst",
                                                "retryable": true,
                                                "retryAfterMs": 60
                                            }
                                        })),
                                    )
                                        .into_response();
                                }
                            }
                            "persistent_429_long" => {
                                return (
                                    StatusCode::TOO_MANY_REQUESTS,
                                    [(axum::http::header::RETRY_AFTER, "999999")],
                                    Json(json!({
                                        "error": {
                                            "code": "RATE_LIMITED",
                                            "message": "quota exhausted",
                                            "retryable": true,
                                            "retryAfter": 999999
                                        }
                                    })),
                                )
                                    .into_response();
                            }
                            "conflict_409" => {
                                return (
                                    StatusCode::CONFLICT,
                                    Json(json!({
                                        "error": {
                                            "code": "CONFLICT",
                                            "message": "stale revision conflict"
                                        }
                                    })),
                                )
                                    .into_response();
                            }
                            "object_set_limit_409" => {
                                return (
                                    StatusCode::CONFLICT,
                                    Json(json!({
                                        "error": {
                                            "code": "OBJECT_SET_LIMIT_EXCEEDED",
                                            "message": "graph fan-out exceeded 10000 objects",
                                            "limit": 10000
                                        }
                                    })),
                                )
                                    .into_response();
                            }
                            "paginated_graph" => {
                                return Json(json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "structuredContent": {
                                            "items": [{"type": "Opportunity", "id": "opp-1"}],
                                            "hasMore": true,
                                            "nextCursor": "cursor-page-2"
                                        },
                                        "isError": false
                                    }
                                }))
                                .into_response();
                            }
                            "client_400" => {
                                return (
                                    StatusCode::BAD_REQUEST,
                                    Json(json!({
                                        "error": {
                                            "code": "VALIDATION_ERROR",
                                            "message": "invalid filter syntax"
                                        }
                                    })),
                                )
                                    .into_response();
                            }
                            "infra_503" => {
                                return (StatusCode::SERVICE_UNAVAILABLE, "upstream overloaded")
                                    .into_response();
                            }
                            "slow_timeout" => {
                                tokio::time::sleep(Duration::from_secs(3)).await;
                                return StatusCode::OK.into_response();
                            }
                            _ => {}
                        }

                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "structuredContent": {
                                    "ok": true,
                                    "tool": tool_name,
                                    "echo_args": args
                                },
                                "isError": false
                            }
                        }))
                        .into_response();
                    }

                    StatusCode::BAD_REQUEST.into_response()
                }
            }),
        );
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);

    let cfg = crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config(&json!({
        "endpoint": endpoint_url,
        "health_url": format!("http://{addr}/health"),
        "timeout_seconds": 1,
        "pinned_ontology": "OperationForge",
        "circuit_breaker": {
            "failure_threshold": 3,
            "open_cooldown_ms": 120,
            "half_open_max_probes": 1
        }
    }))
    .expect("valid a3 server config");
    let trace = crate::mcp_gateway::StreamableHttpMcpTraceContext::default();

    // 1. Unbounded graph traversal omits `limit` -> Agents injects bounded default `limit` on wire;
    //    over-limit value is clamped to platform max!
    let follow_resp = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "ontology_follow_links",
        &json!({ "object": { "type": "Account", "id": "acc-1" }, "link": "hasOpportunities" }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("follow_links should succeed");
    assert_eq!(follow_resp.result["echo_args"]["limit"], json!(50));

    let explore_resp = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "ontology_explore_graph",
        &json!({ "object": { "type": "Account", "id": "acc-1" }, "limit": 50000 }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("explore_graph should clamp limit");
    assert_eq!(explore_resp.result["echo_args"]["limit"], json!(150));

    let query_resp = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Account" } }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("query_ontology should inject query.limit");
    assert_eq!(query_resp.result["echo_args"]["query"]["limit"], json!(50));
    assert!(query_resp.result["echo_args"].get("limit").is_none());

    // 2. Transient 429 RATE_LIMITED with retryAfterMs=60 honors backoff and succeeds transparently.
    *mode.lock().await = "transient_429".to_string();
    let t_start = std::time::Instant::now();
    let retry_ok = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Account" } }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("transient 429 should succeed after bounded retryAfter backoff");
    assert!(
        t_start.elapsed() >= Duration::from_millis(45),
        "must honor bounded retryAfterMs backoff"
    );
    assert_eq!(retry_ok.result["ok"], json!(true));

    // Persistent 429 with huge Retry-After -> capped safely, NOT OutcomeUnknown, does NOT stall worker!
    *mode.lock().await = "persistent_429_long".to_string();
    let t_long = std::time::Instant::now();
    let rate_err = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "apply_ontology_action",
        &json!({ "action": "AdvanceStage" }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect_err("persistent 429 must fail deterministically");
    assert!(
        t_long.elapsed() < Duration::from_secs(1),
        "long Retry-After must fail fast without stalling worker"
    );
    assert_eq!(rate_err.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(
        rate_err.execution_outcome_known,
        "429 must NEVER be OutcomeUnknown"
    );
    assert!(rate_err.execution_retry_safe);
    assert_eq!(rate_err.error_code.as_deref(), Some("RATE_LIMITED"));
    assert_eq!(
        rate_err.retry_after_ms,
        Some(crate::foundry_error::DEFAULT_MAX_FOUNDRY_RETRY_AFTER_MS)
    );

    // 3. 409 CONFLICT -> deterministic failure, NOT OutcomeUnknown;
    //    409 OBJECT_SET_LIMIT_EXCEEDED on graph traversal -> graceful degradation (truncated: true);
    //    Paginated 200 graph response -> enriched with truncated: true, applied_limit, next_cursor, narrowing_hint!
    *mode.lock().await = "conflict_409".to_string();
    let conflict_err = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "apply_ontology_action",
        &json!({ "action": "AdvanceStage" }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect_err("409 CONFLICT on action must fail deterministically");
    assert_eq!(conflict_err.status, StatusCode::CONFLICT);
    assert!(
        conflict_err.execution_outcome_known,
        "409 must NEVER be OutcomeUnknown"
    );
    assert!(!conflict_err.execution_retry_safe);
    assert_eq!(conflict_err.error_code.as_deref(), Some("CONFLICT"));

    *mode.lock().await = "object_set_limit_409".to_string();
    let degraded = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "ontology_follow_links",
        &json!({ "object": { "type": "Account", "id": "acc-1" }, "link": "hasOpportunities" }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("OBJECT_SET_LIMIT_EXCEEDED on graph traversal must degrade gracefully");
    assert_eq!(degraded.result["truncated"], json!(true));
    assert_eq!(degraded.result["degraded"], json!(true));
    assert_eq!(
        degraded.result["reason"],
        json!("OBJECT_SET_LIMIT_EXCEEDED")
    );
    assert_eq!(degraded.result["applied_limit"], json!(50));
    assert_eq!(degraded.result["upstream_limit"], json!(10000));
    assert!(degraded.result["narrowing_hint"].is_string());

    *mode.lock().await = "paginated_graph".to_string();
    let paginated = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "ontology_follow_links",
        &json!({ "object": { "type": "Account", "id": "acc-1" }, "link": "hasOpportunities" }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("paginated graph traversal should succeed");
    assert_eq!(paginated.result["truncated"], json!(true));
    assert_eq!(paginated.result["applied_limit"], json!(50));
    assert_eq!(paginated.result["next_cursor"], json!("cursor-page-2"));
    assert!(paginated.result["narrowing_hint"].is_string());

    // 4. Warm MCP Circuit Breaker:
    //    Multiple 4xx business errors (400/409/429) must NEVER trip the breaker!
    *mode.lock().await = "client_400".to_string();
    for _ in 0..5 {
        let err = crate::mcp_gateway::call_streamable_http_mcp_tool(
            cfg.clone(),
            "apply_ontology_action",
            &json!({ "action": "AdvanceStage" }),
            &crate::mcp_identity::McpIdentity::Service(None),
            &trace,
        )
        .await
        .expect_err("400 validation error expected");
        assert!(err.execution_outcome_known);
        assert_eq!(err.error_code.as_deref(), Some("VALIDATION_ERROR"));
    }
    let snap_after_4xx = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
        .snapshot_for_endpoint(&endpoint_url);
    assert_eq!(snap_after_4xx.state, "closed");
    assert_eq!(snap_after_4xx.consecutive_failures, 0);
    assert!(snap_after_4xx.total_ignored_client_errors >= 5);

    // 3 consecutive 503 infrastructure failures trip Closed -> Open AND remain OutcomeUnknown!
    *mode.lock().await = "infra_503".to_string();
    for _ in 0..3 {
        let err = crate::mcp_gateway::call_streamable_http_mcp_tool(
            cfg.clone(),
            "apply_ontology_action",
            &json!({ "action": "AdvanceStage" }),
            &crate::mcp_identity::McpIdentity::Service(None),
            &trace,
        )
        .await
        .expect_err("503 infrastructure error expected");
        assert!(
            !err.execution_outcome_known,
            "503 after post-send must remain OutcomeUnknown"
        );
    }

    // Subsequent call while Open MUST fail fast with 0 downstream wire calls and MCP_CIRCUIT_OPEN (NOT OutcomeUnknown)!
    let calls_before_open = wire_calls.load(std::sync::atomic::Ordering::SeqCst);
    let open_err = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "apply_ontology_action",
        &json!({ "action": "AdvanceStage" }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect_err("open circuit must fail fast");
    assert_eq!(
        wire_calls.load(std::sync::atomic::Ordering::SeqCst),
        calls_before_open,
        "open circuit must make 0 downstream wire calls"
    );
    assert_eq!(open_err.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(open_err.error_code.as_deref(), Some("MCP_CIRCUIT_OPEN"));
    assert!(
        open_err.execution_outcome_known,
        "MCP_CIRCUIT_OPEN must NOT be OutcomeUnknown"
    );
    assert!(open_err.execution_retry_safe);
    assert!(open_err.retry_after_ms.is_some_and(|ms| ms >= 1));

    // Verify health/observability/readyz diagnostic surfaces expose the Open circuit state!
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let team = create_test_team(app.clone(), None, "A3 Breaker Team", "a3-breaker-team").await;
    let mcp_srv: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "a3-foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": endpoint_url,
                    "health_url": format!("http://{addr}/health"),
                    "timeout_seconds": 1,
                    "pinned_ontology": "OperationForge",
                    "circuit_breaker": {
                        "failure_threshold": 3,
                        "open_cooldown_ms": 120,
                        "half_open_max_probes": 1
                    }
                },
                "tool_allowlist": ["query_ontology", "ontology_follow_links", "apply_ontology_action"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let srv_health: McpServerHealth = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/teams/{}/mcp-servers/{}/health",
                team.id, mcp_srv.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("health req"),
    )
    .await;
    assert_eq!(srv_health.checks["circuit_breaker"]["state"], json!("open"));
    assert!(
        srv_health.checks["circuit_breaker"]["total_rejected_open"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );

    let obs: ObservabilitySummary = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/observability")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("obs req"),
    )
    .await;
    assert!(
        obs.warm_mcp_circuit_breakers["open_count"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );

    let (readyz_status, readyz_body) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/readyz")
            .body(Body::empty())
            .expect("readyz req"),
    )
    .await;
    assert_eq!(readyz_status, StatusCode::OK);
    let readyz_cb = &readyz_body["checks"]["warm_mcp_circuit_breakers"];
    assert!(
        readyz_cb["total_endpoints"].as_u64().unwrap_or(0) >= 1,
        "readyz must expose aggregate total_endpoints: {readyz_body}"
    );
    assert!(
        readyz_cb["open_count"].as_u64().unwrap_or(0) >= 1,
        "readyz must expose aggregate open_count: {readyz_body}"
    );
    assert!(
        readyz_cb.get("endpoints").is_none(),
        "unauthenticated /readyz must NOT expose per-endpoint circuit records: {readyz_body}"
    );
    assert!(
        !readyz_body.to_string().contains(&endpoint_url)
            && !readyz_body.to_string().contains(&addr.to_string()),
        "unauthenticated /readyz must NOT leak MCP endpoint URLs or host/port: {readyz_body}"
    );
    assert!(
        obs.warm_mcp_circuit_breakers["endpoints"]
            .as_array()
            .is_some_and(|eps| eps.iter().any(|e| e["endpoint"] == json!(endpoint_url))),
        "authenticated /api/observability must still expose full endpoint diagnostics"
    );

    // Wait past open_cooldown_ms (120ms) -> HalfOpen probe fails on 503 -> re-opens cleanly!
    tokio::time::sleep(Duration::from_millis(140)).await;
    let _probe_fail = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Account" } }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect_err("HalfOpen probe failure must re-open breaker");
    let snap_reopened = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
        .snapshot_for_endpoint(&endpoint_url);
    assert_eq!(snap_reopened.state, "open");
    assert_eq!(snap_reopened.open_transitions, 2);

    // Recover server, wait past cooldown -> HalfOpen probe succeeds -> transitions back to Closed!
    *mode.lock().await = "normal".to_string();
    tokio::time::sleep(Duration::from_millis(140)).await;
    let recovered = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Account" } }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("HalfOpen probe success must close circuit");
    assert_eq!(recovered.result["ok"], json!(true));
    let snap_closed = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
        .snapshot_for_endpoint(&endpoint_url);
    assert_eq!(snap_closed.state, "closed");
    assert_eq!(snap_closed.consecutive_failures, 0);

    // 5. True post-send timeout -> STILL classified as OutcomeUnknown (execution_outcome_known == false)!
    *mode.lock().await = "slow_timeout".to_string();
    let timeout_err = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "apply_ontology_action",
        &json!({ "action": "AdvanceStage" }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect_err("post-send read timeout must fail");
    assert!(
        !timeout_err.execution_outcome_known,
        "post-send timeout must remain OutcomeUnknown"
    );

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);
    server_handle.abort();
}

#[tokio::test]
async fn wave1_a3_approved_execution_job_409_429_vs_transport_drop_outcome_unknown() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mode = Arc::new(tokio::sync::Mutex::new("conflict_409".to_string()));
    let mode_clone = Arc::clone(&mode);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a3 exec mock");
    let addr = listener.local_addr().expect("a3 exec addr");
    let endpoint_url = format!("http://{addr}/mcp");

    let router = Router::new().route(
        "/mcp",
        post(move |Json(payload): Json<Value>| {
            let mode_clone = Arc::clone(&mode_clone);
            async move {
                let method = payload
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = payload.get("id").cloned().unwrap_or(json!(1));
                let current_mode = mode_clone.lock().await.clone();
                if method == "notifications/initialized" {
                    return StatusCode::ACCEPTED.into_response();
                }
                if method == "initialize" {
                    if current_mode == "init_429" {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            Json(json!({
                                "error": {
                                    "code": "RATE_LIMITED",
                                    "message": "init throttled",
                                    "retryable": true,
                                    "retryAfterMs": 400
                                }
                            })),
                        )
                            .into_response();
                    }
                    return (
                        StatusCode::OK,
                        [("mcp-session-id", "a3-exec-sess-1")],
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-06-18",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "a3-exec-mock", "version": "1.0.0" }
                            }
                        })),
                    )
                        .into_response();
                }
                if method == "tools/call" {
                    match current_mode.as_str() {
                        "conflict_409" => (
                            StatusCode::CONFLICT,
                            Json(json!({
                                "error": {
                                    "code": "CONFLICT",
                                    "message": "concurrent edit conflict"
                                }
                            })),
                        )
                            .into_response(),
                        "rate_limited_429" => (
                            StatusCode::TOO_MANY_REQUESTS,
                            Json(json!({
                                "error": {
                                    "code": "RATE_LIMITED",
                                    "message": "upstream rate limit",
                                    "retryable": true,
                                    "retryAfter": 30
                                }
                            })),
                        )
                            .into_response(),
                        "transport_503" => (
                            StatusCode::SERVICE_UNAVAILABLE,
                            "gateway dropped connection",
                        )
                            .into_response(),
                        _ => Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "structuredContent": { "applied": true },
                                "isError": false
                            }
                        }))
                        .into_response(),
                    }
                } else {
                    StatusCode::BAD_REQUEST.into_response()
                }
            }
        }),
    );
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);

    let mut state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_test_team(app.clone(), None, "A3 Exec Team", "a3-exec-team").await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider access");
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "team_id": team.id,
                "name": "A3 Exec Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Execute governed Foundry actions",
                "tools": ["mcp.call"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let _: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "a3-exec-foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": endpoint_url,
                    "timeout_seconds": 5,
                    "pinned_ontology": "OperationForge",
                    "circuit_breaker": {
                        "failure_threshold": 5,
                        "open_cooldown_ms": 200,
                        "half_open_max_probes": 1
                    }
                },
                "tool_allowlist": ["apply_ontology_action"]
            }),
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
                "name": "A3 Commit Write Workflow",
                "entrypoint": format!("a3-commit-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": { "read": [], "write": [], "external_write": ["mcp.call"] },
                        "connector_scope": {
                            "mode": "commit_write",
                            "allowed_connector_ids": ["a3-exec-foundry"],
                            "allowed_tool_names": ["apply_ontology_action"],
                            "tenant_scope": {},
                            "side_effect_classes": ["account_mutation"]
                        },
                        "approval_policy": {
                            "ontology_read_before_action_override": {
                                "enabled": true,
                                "reason": "a3_execution_job_error_classification_test"
                            }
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
            &[
                ("x-mdn-agents-roles", "operator"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    let root_grant_id = wf_run.root_task_grant_id.expect("root task grant");

    let enqueue_approved_action = |req_id: String| {
        let app = app.clone();
        let state = state.clone();
        let session_id = wf_run.primary_session_id;
        async move {
            let (st, body) = request_value(
                app.clone(),
                json_request_with_headers(
                    "POST",
                    "/api/tools/mcp.call/execute",
                    json!({
                        "session_id": session_id,
                        "task_grant_id": root_grant_id,
                        "args": {
                            "server": "a3-exec-foundry",
                            "tool": "apply_ontology_action",
                            "args": {
                                "action": "AdvanceStage",
                                "requestId": req_id
                            }
                        }
                    }),
                    &[
                        ("x-mdn-agents-roles", "operator"),
                        ("x-mdn-agents-subject", "requester-alice"),
                    ],
                ),
            )
            .await;
            assert_eq!(st, StatusCode::OK, "tool request failed: {body}");
            let approval_id =
                Uuid::parse_str(body["approval_id"].as_str().expect("approval_id")).expect("uuid");
            let (approve_st, approve_body) = request_value(
                app.clone(),
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/approvals/{approval_id}/approve"))
                    .header("x-mdn-agents-roles", "admin")
                    .header("x-mdn-agents-subject", "approver-bob")
                    .body(Body::empty())
                    .expect("approve req"),
            )
            .await;
            assert_eq!(approve_st, StatusCode::OK, "approve failed: {approve_body}");
            state
                .execution_queue
                .list_for_session(session_id)
                .await
                .expect("jobs")
                .into_iter()
                .find(|job| job.approval_id == approval_id)
                .expect("execution job for approval")
        }
    };

    // Case 1: 409 CONFLICT -> ExecutionJobStatus::Failed (NEVER OutcomeUnknown) + structured tool.error!
    *mode.lock().await = "conflict_409".to_string();
    let job_409 = enqueue_approved_action("req-409".to_string()).await;
    let _ = crate::worker_execution_runtime::run_execution_job_with_lease_renewal(
        &state,
        job_409.id,
        "worker-a3-1",
    )
    .await;
    let settled_409 = state
        .execution_queue
        .get(job_409.id)
        .await
        .expect("job 409");
    assert_eq!(
        settled_409.status,
        ExecutionJobStatus::Failed,
        "HTTP 409 CONFLICT must settle as Failed, NEVER OutcomeUnknown"
    );
    let tc_409 = state
        .get_tool_call(job_409.tool_call_id)
        .await
        .expect("tc 409");
    assert_eq!(tc_409.status, "failed");
    assert_eq!(
        tc_409.error.as_ref().and_then(|e| e["code"].as_str()),
        Some("CONFLICT")
    );

    // Case 2: 429 RATE_LIMITED -> ExecutionJobStatus::Failed (NEVER OutcomeUnknown) + structured code=RATE_LIMITED!
    *mode.lock().await = "rate_limited_429".to_string();
    let job_429 = enqueue_approved_action("req-429".to_string()).await;
    let _ = crate::worker_execution_runtime::run_execution_job_with_lease_renewal(
        &state,
        job_429.id,
        "worker-a3-1",
    )
    .await;
    let settled_429 = state
        .execution_queue
        .get(job_429.id)
        .await
        .expect("job 429");
    assert_eq!(
        settled_429.status,
        ExecutionJobStatus::Failed,
        "HTTP 429 RATE_LIMITED must NEVER settle as OutcomeUnknown"
    );
    let tc_429 = state
        .get_tool_call(job_429.tool_call_id)
        .await
        .expect("tc 429");
    assert_eq!(
        tc_429.error.as_ref().and_then(|e| e["code"].as_str()),
        Some("RATE_LIMITED")
    );
    assert!(
        tc_429
            .error
            .as_ref()
            .and_then(|e| e["retry_after_ms"].as_u64())
            .is_some_and(|ms| ms > 0)
    );

    // Case 3: Post-send 503/transport drop -> MUST REMAIN ExecutionJobStatus::OutcomeUnknown!
    *mode.lock().await = "transport_503".to_string();
    let job_503 = enqueue_approved_action("req-503".to_string()).await;
    let _ = crate::worker_execution_runtime::run_execution_job_with_lease_renewal(
        &state,
        job_503.id,
        "worker-a3-1",
    )
    .await;
    let settled_503 = state
        .execution_queue
        .get(job_503.id)
        .await
        .expect("job 503");
    assert_eq!(
        settled_503.status,
        ExecutionJobStatus::OutcomeUnknown,
        "true post-send 503 transport uncertainty MUST REMAIN OutcomeUnknown"
    );
    let events = state
        .list_events(wf_run.primary_session_id)
        .await
        .expect("events");
    assert!(events.iter().any(|ev| {
        ev.event_type == "execution.outcome_unknown"
            && ev.payload["execution_job_id"] == json!(job_503.id)
    }));

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);
    server_handle.abort();
}

#[tokio::test]
#[ignore = "requires live postgres MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_wave1_a3_execution_job_429_retry_after_backoff() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect test postgres");
    run_migrations(&pool).await.expect("run migrations");
    let mut state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    seed_demo_tenant(&pool, state.tenant_id)
        .await
        .expect("seed tenant");
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("agents")
        .into_iter()
        .next()
        .expect("agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "postgres wave1 a3 retry_after".to_string(),
            message: None,
        })
        .await
        .expect("session");

    let approval_id = Uuid::new_v4();
    let tool_call_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tool_calls (id, tenant_id, session_id, tool_name, args, status, risk_level, policy_decision)
         VALUES ($1, $2, $3, 'mcp.call', '{}'::jsonb, 'waiting_approval', 'high', '{}'::jsonb)",
    )
    .bind(tool_call_id)
    .bind(state.tenant_id)
    .bind(session.id)
    .execute(&pool)
    .await
    .expect("insert tool_call");
    sqlx::query(
        "INSERT INTO approvals (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
         VALUES ($1, $2, $3, $4, 'mcp.call', 'high', 'test', 'approved')",
    )
    .bind(approval_id)
    .bind(state.tenant_id)
    .bind(session.id)
    .bind(tool_call_id)
    .execute(&pool)
    .await
    .expect("insert approval");

    let job = state
        .execution_queue
        .enqueue(crate::execution_queue::ExecutionJobRequest {
            session_id: session.id,
            environment_id: None,
            approval_id,
            tool_call_id,
            tool_name: "mcp.call".to_string(),
            max_attempts: Some(3),
        })
        .await
        .expect("enqueue pg job");

    // Simulate pre-commit 429 RATE_LIMITED / MCP_CIRCUIT_OPEN with explicit retry_after_ms=450 in finalization_details!
    let claimed = state
        .execution_queue
        .start(job.id, "worker-a3-pg")
        .await
        .expect("start pg job");
    let finalizing = state
        .execution_queue
        .begin_finalizing_started(
            claimed.id,
            "worker-a3-pg",
            claimed.claim_generation,
            Some("MCP tool query_ontology failed (RATE_LIMITED)"),
            json!({
                "stage": "tool_precommit_validation",
                "error_code": "RATE_LIMITED",
                "retry_after_ms": 450
            }),
        )
        .await
        .expect("begin finalizing");
    let before = Utc::now();
    let requeued = state
        .execution_queue
        .finish_finalizing_started(
            finalizing.id,
            "worker-a3-pg",
            finalizing.claim_generation,
            true,
        )
        .await
        .expect("finish finalizing retryable with retry_after_ms");
    assert_eq!(requeued.status, ExecutionJobStatus::Queued);
    let available_at = requeued
        .available_at
        .expect("Postgres retry_after_ms must populate future available_at");
    let delta_ms = available_at
        .signed_duration_since(before)
        .num_milliseconds();
    assert!(
        (200..=3000).contains(&delta_ms),
        "expected bounded retry_after_ms backoff (~450ms), got {delta_ms}ms"
    );

    // Premature claim before available_at must fail closed in Postgres.
    assert!(
        state
            .execution_queue
            .start(requeued.id, "worker-a3-pg-2")
            .await
            .is_err(),
        "premature claim before retry_after available_at must be rejected"
    );

    tokio::time::sleep(Duration::from_millis(550)).await;
    let reclaimed = state
        .execution_queue
        .start(requeued.id, "worker-a3-pg-2")
        .await
        .expect("claim must succeed after retry_after_ms elapses");
    assert_eq!(reclaimed.status, ExecutionJobStatus::Running);
    assert!(reclaimed.available_at.is_none());
}

#[tokio::test]
async fn wave1_a3_semantic_source_sync_rejects_degraded_object_set_limit_without_marking_stale() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let return_limit_409 = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::clone(&return_limit_409);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind sync degrade mock");
    let addr = listener.local_addr().expect("addr");
    let endpoint_url = format!("http://{addr}/mcp");

    let router = Router::new().route(
        "/mcp",
        post(move |Json(payload): Json<Value>| {
            let flag = Arc::clone(&flag);
            async move {
                let method = payload
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = payload.get("id").cloned().unwrap_or(json!(1));
                match method {
                    "initialize" => (
                        StatusCode::OK,
                        [("mcp-session-id", "sync-degrade-sess-1")],
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-06-18",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "sync-mock", "version": "1.0.0" }
                            }
                        })),
                    )
                        .into_response(),
                    "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        if flag.load(std::sync::atomic::Ordering::SeqCst) {
                            return (
                                StatusCode::CONFLICT,
                                Json(json!({
                                    "error": {
                                        "code": "OBJECT_SET_LIMIT_EXCEEDED",
                                        "message": "query_ontology exceeded 10000 object limit",
                                        "limit": 10000
                                    }
                                })),
                            )
                                .into_response();
                        }
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "structuredContent": {
                                    "releaseId": "rel-v1",
                                    "items": [
                                        {
                                            "ref": { "type": "Opportunity", "id": "opp-1" },
                                            "revision": 1,
                                            "properties": { "name": "Alpha Deal", "stage": "Qualified" }
                                        },
                                        {
                                            "ref": { "type": "Opportunity", "id": "opp-2" },
                                            "revision": 2,
                                            "properties": { "name": "Beta Deal", "stage": "Proposal" }
                                        }
                                    ]
                                },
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
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_test_team(app.clone(), None, "A3 Sync Team", "a3-sync-team").await;
    let mcp_srv: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "a3-sync-foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": endpoint_url,
                    "timeout_seconds": 5,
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
                "source_uri": format!("mcp://a3-sync-foundry/{}", mcp_srv.id),
                "display_name": "A3 Sync Source",
                "owner_type": "team",
                "owner_id": team.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Initial sync projects 2 active objects cleanly.
    let (sync1_status, sync1) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "mcp_server_id": mcp_srv.id,
                "object_type": "Opportunity",
                "where": {},
                "mark_missing_stale": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sync1_status, StatusCode::OK, "initial sync failed: {sync1}");
    assert_eq!(sync1["created_count"], json!(2));
    assert!(sync1["source"]["last_ingested_at"].is_string());
    let before_objects = state.list_semantic_objects().await.expect("objects before");
    let before_source = state
        .get_semantic_source(source.id)
        .await
        .expect("source before");
    let before_snapshot: Vec<(Uuid, String, String, Value, chrono::DateTime<Utc>)> = before_objects
        .iter()
        .filter(|o| o.source_id == Some(source.id))
        .map(|o| {
            (
                o.id,
                o.status.clone(),
                o.freshness.clone(),
                o.provenance.clone(),
                o.updated_at,
            )
        })
        .collect();
    assert_eq!(before_snapshot.len(), 2);
    assert!(
        before_snapshot
            .iter()
            .all(|(_, st, fr, _, _)| st == "active" && fr == "current")
    );

    // 2. Flip Foundry to return 409 OBJECT_SET_LIMIT_EXCEEDED -> sync MUST fail closed (409)
    //    and MUST NOT mark existing objects stale or advance source freshness timestamps!
    tokio::time::sleep(Duration::from_millis(20)).await;
    return_limit_409.store(true, std::sync::atomic::Ordering::SeqCst);
    let (sync2_status, sync2_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "mcp_server_id": mcp_srv.id,
                "object_type": "Opportunity",
                "where": {},
                "mark_missing_stale": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        sync2_status,
        StatusCode::CONFLICT,
        "degraded OBJECT_SET_LIMIT_EXCEEDED must fail closed in semantic-source sync: {sync2_body}"
    );
    assert_eq!(sync2_body["code"], json!("OBJECT_SET_LIMIT_EXCEEDED"));

    let after_source = state
        .get_semantic_source(source.id)
        .await
        .expect("source after");
    assert_eq!(
        after_source.last_ingested_at, before_source.last_ingested_at,
        "failed degraded sync must NOT advance source last_ingested_at"
    );
    assert_eq!(
        after_source.freshness, before_source.freshness,
        "failed degraded sync must NOT advance source freshness metadata"
    );
    let after_objects = state.list_semantic_objects().await.expect("objects after");
    let after_snapshot: Vec<(Uuid, String, String, Value, chrono::DateTime<Utc>)> = after_objects
        .iter()
        .filter(|o| o.source_id == Some(source.id))
        .map(|o| {
            (
                o.id,
                o.status.clone(),
                o.freshness.clone(),
                o.provenance.clone(),
                o.updated_at,
            )
        })
        .collect();
    assert_eq!(
        after_snapshot, before_snapshot,
        "existing projected objects must remain active and fresh with identical provenance/timestamps"
    );

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);
    server_handle.abort();
}

#[tokio::test]
async fn wave1_a3_streamable_http_session_init_does_not_reset_tool_call_failure_streak() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let init_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let tool_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let fail_tools = Arc::new(std::sync::atomic::AtomicBool::new(true));

    let ic = Arc::clone(&init_calls);
    let tc = Arc::clone(&tool_calls);
    let ft = Arc::clone(&fail_tools);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind session breaker mock");
    let addr = listener.local_addr().expect("addr");
    let endpoint_url = format!("http://{addr}/mcp");

    let router = Router::new().route(
        "/mcp",
        post(move |Json(payload): Json<Value>| {
            let ic = Arc::clone(&ic);
            let tc = Arc::clone(&tc);
            let ft = Arc::clone(&ft);
            async move {
                let method = payload
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = payload.get("id").cloned().unwrap_or(json!(1));
                match method {
                    "initialize" => {
                        let n = ic.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        (
                            StatusCode::OK,
                            [("mcp-session-id", format!("fresh-sess-{n}"))],
                            Json(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocolVersion": "2025-06-18",
                                    "capabilities": { "tools": {} },
                                    "serverInfo": { "name": "session-mock", "version": "1.0.0" }
                                }
                            })),
                        )
                            .into_response()
                    }
                    "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        tc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if ft.load(std::sync::atomic::Ordering::SeqCst) {
                            return (StatusCode::SERVICE_UNAVAILABLE, "backend query down")
                                .into_response();
                        }
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "structuredContent": { "items": [] },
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
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);

    let cfg = crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config(&json!({
        "endpoint": endpoint_url,
        "timeout_seconds": 2,
        "pinned_ontology": "OperationForge",
        "circuit_breaker": {
            "failure_threshold": 3,
            "open_cooldown_ms": 120,
            "half_open_max_probes": 1
        }
    }))
    .expect("valid cfg");
    let trace = crate::mcp_gateway::StreamableHttpMcpTraceContext::default();

    // 3 fresh StreamableHttpMcpSession::open (200) -> call_tool (503) cycles MUST trip breaker to Open!
    for expected_failures in 1..=3u32 {
        let mut session = crate::mcp_gateway::StreamableHttpMcpSession::open(
            cfg.clone(),
            &crate::mcp_identity::McpIdentity::Service(None),
            &trace,
        )
        .await
        .expect("initialize returns 200 before breaker trips");
        let err = session
            .call_tool(
                "query_ontology",
                &json!({ "query": { "type": "Opportunity" } }),
                &crate::mcp_identity::McpIdentity::Service(None),
                &trace,
            )
            .await
            .expect_err("tools/call must fail with 503");
        assert!(!err.execution_outcome_known);
        session
            .teardown(&crate::mcp_identity::McpIdentity::Service(None), &trace)
            .await;

        let snap = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
            .snapshot_for_endpoint(&endpoint_url);
        assert_eq!(snap.consecutive_failures, expected_failures);
        if expected_failures < 3 {
            assert_eq!(snap.state, "closed");
        } else {
            assert_eq!(snap.state, "open");
        }
    }

    // 4th StreamableHttpMcpSession::open MUST fail fast with MCP_CIRCUIT_OPEN and 0 wire calls!
    let inits_before_open = init_calls.load(std::sync::atomic::Ordering::SeqCst);
    let tools_before_open = tool_calls.load(std::sync::atomic::Ordering::SeqCst);
    let open_err = crate::mcp_gateway::StreamableHttpMcpSession::open(
        cfg.clone(),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .err()
    .expect("open breaker must reject new session immediately");
    assert_eq!(open_err.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(open_err.error_code.as_deref(), Some("MCP_CIRCUIT_OPEN"));
    assert!(open_err.execution_outcome_known);
    assert_eq!(
        init_calls.load(std::sync::atomic::Ordering::SeqCst),
        inits_before_open,
        "open breaker must make 0 initialize calls"
    );
    assert_eq!(
        tool_calls.load(std::sync::atomic::Ordering::SeqCst),
        tools_before_open,
        "open breaker must make 0 tools/call wire calls"
    );

    // Wait past cooldown -> HalfOpen probe: initialize=200 alone MUST NOT close breaker;
    // failing tools/call=503 MUST re-open it!
    tokio::time::sleep(Duration::from_millis(140)).await;
    let mut half_open_sess = crate::mcp_gateway::StreamableHttpMcpSession::open(
        cfg.clone(),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("HalfOpen probe initialize admitted");
    let snap_mid_probe = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
        .snapshot_for_endpoint(&endpoint_url);
    assert_eq!(
        snap_mid_probe.state, "half_open",
        "initialize=200 alone must NOT close HalfOpen breaker before tools/call succeeds"
    );
    let _ = half_open_sess
        .call_tool(
            "query_ontology",
            &json!({ "query": { "type": "Opportunity" } }),
            &crate::mcp_identity::McpIdentity::Service(None),
            &trace,
        )
        .await
        .expect_err("HalfOpen probe tools/call 503 fails");
    half_open_sess
        .teardown(&crate::mcp_identity::McpIdentity::Service(None), &trace)
        .await;
    let snap_reopened = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
        .snapshot_for_endpoint(&endpoint_url);
    assert_eq!(snap_reopened.state, "open");
    assert_eq!(snap_reopened.open_transitions, 2);

    // Recover tools/call -> wait past cooldown -> probe succeeds -> Closed!
    fail_tools.store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(140)).await;
    let mut recover_sess = crate::mcp_gateway::StreamableHttpMcpSession::open(
        cfg.clone(),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("recovery probe session opens");
    let ok = recover_sess
        .call_tool(
            "query_ontology",
            &json!({ "query": { "type": "Opportunity" } }),
            &crate::mcp_identity::McpIdentity::Service(None),
            &trace,
        )
        .await
        .expect("recovery tools/call succeeds");
    assert_eq!(ok.result["items"], json!([]));
    recover_sess
        .teardown(&crate::mcp_identity::McpIdentity::Service(None), &trace)
        .await;
    let snap_closed = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
        .snapshot_for_endpoint(&endpoint_url);
    assert_eq!(snap_closed.state, "closed");
    assert_eq!(snap_closed.consecutive_failures, 0);

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);
    server_handle.abort();
}

#[tokio::test]
async fn wave1_a3_stalled_error_response_body_enforces_remaining_deadline() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    async fn spawn_stalled_header_server(
        raw_response_headers: &'static str,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stalled server");
        let addr = listener.local_addr().expect("stalled addr");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = socket.read(&mut buf).await;
                    let _ = socket.write_all(raw_response_headers.as_bytes()).await;
                    let _ = socket.flush().await;
                    // Hold socket open without sending the declared Content-Length body!
                    tokio::time::sleep(Duration::from_secs(30)).await;
                });
            }
        });
        (addr, handle)
    }

    // 1. HttpMcpGatewayClient::call with stalled HTTP 429 body returns promptly within 1s deadline
    //    and falls back to deterministic HTTP 429 + Retry-After header classification!
    let (addr_429, handle_429) = spawn_stalled_header_server(
        "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nRetry-After: 5\r\nContent-Length: 1024\r\n\r\n",
    )
    .await;
    let gw_client = crate::mcp_gateway::HttpMcpGatewayClient::new().expect("gw client");
    let gw_cfg_429 = crate::mcp_gateway::McpGatewayConfig {
        endpoint: format!("http://{addr_429}"),
        timeout_seconds: 1,
        allowed_servers: vec!["foundry".to_string()],
    };
    let t0 = std::time::Instant::now();
    let err_429 = gw_client
        .call(
            &gw_cfg_429,
            crate::mcp_gateway::McpCallRequest {
                server: "foundry".to_string(),
                tool: "query_ontology".to_string(),
                args: json!({ "query": { "type": "Account" } }),
                ..Default::default()
            },
        )
        .await
        .expect_err("stalled 429 body must still return deterministic 429 error");
    assert!(
        t0.elapsed() < Duration::from_secs(3),
        "HttpMcpGatewayClient stalled 429 body must not hang past timeout_seconds (took {:?})",
        t0.elapsed()
    );
    assert_eq!(err_429.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(err_429.error_code.as_deref(), Some("RATE_LIMITED"));
    assert_eq!(err_429.retry_after_ms, Some(5_000));
    assert!(err_429.execution_outcome_known);

    // 2. HttpMcpGatewayClient::call with stalled HTTP 503 body returns promptly within 1s deadline
    //    and stays ambiguous (execution_outcome_known == false)!
    let (addr_503, handle_503) = spawn_stalled_header_server(
        "HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 1024\r\n\r\n",
    )
    .await;
    let gw_cfg_503 = crate::mcp_gateway::McpGatewayConfig {
        endpoint: format!("http://{addr_503}"),
        timeout_seconds: 1,
        allowed_servers: vec!["foundry".to_string()],
    };
    let t1 = std::time::Instant::now();
    let err_503 = gw_client
        .call(
            &gw_cfg_503,
            crate::mcp_gateway::McpCallRequest {
                server: "foundry".to_string(),
                tool: "apply_ontology_action".to_string(),
                args: json!({ "action": "AdvanceStage" }),
                ..Default::default()
            },
        )
        .await
        .expect_err("stalled 503 body must return error promptly");
    assert!(
        t1.elapsed() < Duration::from_secs(3),
        "HttpMcpGatewayClient stalled 503 body must not hang past timeout_seconds (took {:?})",
        t1.elapsed()
    );
    assert!(!err_503.execution_outcome_known);

    // 3. Streamable HTTP MCP path with stalled HTTP 429 body ALSO respects remaining deadline!
    let endpoint_429 = format!("http://{addr_429}/mcp");
    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_429);
    let stream_cfg = crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config(&json!({
        "endpoint": endpoint_429,
        "timeout_seconds": 1
    }))
    .expect("valid stream cfg");
    let t2 = std::time::Instant::now();
    let stream_err = crate::mcp_gateway::call_streamable_http_mcp_tool(
        stream_cfg,
        "query_ontology",
        &json!({ "query": { "type": "Account" } }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &crate::mcp_gateway::StreamableHttpMcpTraceContext::default(),
    )
    .await
    .expect_err("stalled streamable_http 429 body must return deterministic 429 promptly");
    assert!(
        t2.elapsed() < Duration::from_secs(3),
        "streamable_http stalled 429 body must not hang past timeout_seconds (took {:?})",
        t2.elapsed()
    );
    assert_eq!(stream_err.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(stream_err.error_code.as_deref(), Some("RATE_LIMITED"));
    assert_eq!(stream_err.retry_after_ms, Some(5_000));
    assert!(stream_err.execution_outcome_known);

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_429);
    handle_429.abort();
    handle_503.abort();
}

#[tokio::test]
async fn wave1_a3_round2_semantic_sync_follows_next_cursor_and_rejects_truncated_pagination_and_eval_sets()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mode = Arc::new(tokio::sync::Mutex::new("two_page_empty_first".to_string()));
    let mode_clone = Arc::clone(&mode);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind round2 sync/eval mock");
    let addr = listener.local_addr().expect("addr");
    let endpoint_url = format!("http://{addr}/mcp");

    let router = Router::new().route(
        "/mcp",
        post(move |Json(payload): Json<Value>| {
            let mode_clone = Arc::clone(&mode_clone);
            async move {
                let method = payload
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = payload.get("id").cloned().unwrap_or(json!(1));
                match method {
                    "initialize" => (
                        StatusCode::OK,
                        [("mcp-session-id", "round2-sync-sess-1")],
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-06-18",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "round2-mock", "version": "1.0.0" }
                            }
                        })),
                    )
                        .into_response(),
                    "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        let current_mode = mode_clone.lock().await.clone();
                        let cursor = payload["params"]["arguments"]["query"]["cursor"]
                            .as_str()
                            .map(ToString::to_string);
                        let structured = match current_mode.as_str() {
                            "two_page_empty_first" => {
                                if cursor.is_none() {
                                    // Page 1: empty items with hasMore:true + nextCursor:"pg2" (no `cursor` field!)
                                    json!({
                                        "releaseId": "rel-r2-v1",
                                        "items": [],
                                        "hasMore": true,
                                        "nextCursor": "pg2"
                                    })
                                } else {
                                    assert_eq!(cursor.as_deref(), Some("pg2"));
                                    json!({
                                        "releaseId": "rel-r2-v1",
                                        "items": [
                                            {
                                                "ref": { "type": "Opportunity", "id": "opp-pg2" },
                                                "revision": 7,
                                                "properties": { "name": "Page 2 Deal", "stage": "Negotiation" }
                                            }
                                        ],
                                        "hasMore": false
                                    })
                                }
                            }
                            "truncated_no_cursor" => {
                                json!({
                                    "releaseId": "rel-r2-v2",
                                    "items": [],
                                    "hasMore": true,
                                    "truncated": true
                                })
                            }
                            _ => json!({ "items": [], "hasMore": false }),
                        };
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "structuredContent": structured,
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
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_test_team(app.clone(), None, "A3 Round2 Team", "a3-round2-team").await;
    let mcp_srv: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "a3-round2-foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": endpoint_url,
                    "timeout_seconds": 5,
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
                "source_uri": format!("mcp://a3-round2-foundry/{}", mcp_srv.id),
                "display_name": "A3 Round2 Source",
                "owner_type": "team",
                "owner_id": team.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Page 1 returns `items: [], hasMore: true, nextCursor: "pg2"` -> sync MUST follow `nextCursor`
    //    to page 2 and project `opp-pg2`!
    let (sync_ok_status, sync_ok) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "mcp_server_id": mcp_srv.id,
                "object_type": "Opportunity",
                "where": {},
                "max_pages": 3,
                "mark_missing_stale": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        sync_ok_status,
        StatusCode::OK,
        "2-page nextCursor sync failed: {sync_ok}"
    );
    assert_eq!(sync_ok["pages_fetched"], json!(2));
    assert_eq!(sync_ok["created_count"], json!(1));
    assert_eq!(sync_ok["has_more"], json!(false));

    let before_source = state
        .get_semantic_source(source.id)
        .await
        .expect("source before");
    let before_objects = state.list_semantic_objects().await.expect("objects before");
    let before_snapshot: Vec<(Uuid, String, String, chrono::DateTime<Utc>)> = before_objects
        .iter()
        .filter(|o| o.source_id == Some(source.id))
        .map(|o| (o.id, o.status.clone(), o.freshness.clone(), o.updated_at))
        .collect();
    assert_eq!(before_snapshot.len(), 1);
    assert_eq!(before_snapshot[0].1, "active");
    assert_eq!(before_snapshot[0].2, "current");

    // 2. When max_pages=1 leaves `nextCursor: "pg2"` unconsumed, sync MUST fail closed (409)
    //    WITHOUT marking existing projections stale or advancing freshness/last_ingested_at!
    tokio::time::sleep(Duration::from_millis(20)).await;
    let (trunc_cursor_status, trunc_cursor_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "mcp_server_id": mcp_srv.id,
                "object_type": "Opportunity",
                "where": {},
                "max_pages": 1,
                "mark_missing_stale": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        trunc_cursor_status,
        StatusCode::CONFLICT,
        "unconsumed nextCursor sync must fail closed: {trunc_cursor_body}"
    );
    assert_eq!(trunc_cursor_body["code"], json!("TRUNCATED_SYNC_RESULT"));

    // 3. When upstream returns `hasMore: true, truncated: true` with NO cursor, sync MUST also fail closed!
    *mode.lock().await = "truncated_no_cursor".to_string();
    let (trunc_nocursor_status, trunc_nocursor_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "mcp_server_id": mcp_srv.id,
                "object_type": "Opportunity",
                "where": {},
                "mark_missing_stale": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        trunc_nocursor_status,
        StatusCode::CONFLICT,
        "truncated no-cursor sync must fail closed: {trunc_nocursor_body}"
    );
    assert_eq!(trunc_nocursor_body["code"], json!("TRUNCATED_SYNC_RESULT"));

    let after_source = state
        .get_semantic_source(source.id)
        .await
        .expect("source after");
    assert_eq!(
        after_source.last_ingested_at, before_source.last_ingested_at,
        "truncated sync must NOT advance last_ingested_at"
    );
    assert_eq!(
        after_source.freshness, before_source.freshness,
        "truncated sync must NOT mutate source freshness"
    );
    let after_objects = state.list_semantic_objects().await.expect("objects after");
    let after_snapshot: Vec<(Uuid, String, String, chrono::DateTime<Utc>)> = after_objects
        .iter()
        .filter(|o| o.source_id == Some(source.id))
        .map(|o| (o.id, o.status.clone(), o.freshness.clone(), o.updated_at))
        .collect();
    assert_eq!(
        after_snapshot, before_snapshot,
        "truncated sync must leave existing projected objects untouched"
    );

    // 4. `fetch_foundry_evaluation_cases_from_set` MUST reject truncated/hasMore/nextCursor responses
    //    instead of accepting incomplete items as complete trial evidence!
    *mode.lock().await = "two_page_empty_first".to_string();
    let eval_err = crate::eval_foundry_trial::fetch_foundry_evaluation_cases_from_set(
        &state,
        mcp_srv.id,
        Some("Opportunity"),
        None,
        None,
        None,
        20,
    )
    .await
    .expect_err("eval case fetch must reject hasMore:true / nextCursor:pg2 incomplete page");
    assert_eq!(eval_err.status, StatusCode::CONFLICT);
    assert!(eval_err.execution_outcome_known);
    assert_eq!(
        eval_err.error_code.as_deref(),
        Some("TRUNCATED_EVAL_SET_RESULT")
    );

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);
    server_handle.abort();
}

#[tokio::test]
async fn wave1_a3_round2_deterministic_428_431_and_non_retryable_429_wire_behavior() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mode = Arc::new(tokio::sync::Mutex::new("http_428".to_string()));
    let tool_wire_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mode_c = Arc::clone(&mode);
    let calls_c = Arc::clone(&tool_wire_calls);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind round2 error mock");
    let addr = listener.local_addr().expect("addr");
    let endpoint_url = format!("http://{addr}/mcp");

    let router = Router::new().route(
        "/mcp",
        post(move |Json(payload): Json<Value>| {
            let mode_c = Arc::clone(&mode_c);
            let calls_c = Arc::clone(&calls_c);
            async move {
                let method = payload
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = payload.get("id").cloned().unwrap_or(json!(1));
                match method {
                    "initialize" => (
                        StatusCode::OK,
                        [("mcp-session-id", "round2-err-sess-1")],
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-06-18",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "round2-err-mock", "version": "1.0.0" }
                            }
                        })),
                    )
                        .into_response(),
                    "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        calls_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let current = mode_c.lock().await.clone();
                        match current.as_str() {
                            "http_428" => StatusCode::PRECONDITION_REQUIRED.into_response(),
                            "http_431" => {
                                StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE.into_response()
                            }
                            "http_408" => StatusCode::REQUEST_TIMEOUT.into_response(),
                            "http_429_non_retryable" => (
                                StatusCode::TOO_MANY_REQUESTS,
                                Json(json!({
                                    "error": {
                                        "code": "RATE_LIMITED",
                                        "message": "monthly quota exhausted",
                                        "retryable": false,
                                        "retryAfterMs": 10
                                    }
                                })),
                            )
                                .into_response(),
                            _ => StatusCode::OK.into_response(),
                        }
                    }
                    _ => StatusCode::BAD_REQUEST.into_response(),
                }
            }
        }),
    );
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);

    let cfg = crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config(&json!({
        "endpoint": endpoint_url,
        "timeout_seconds": 3,
        "pinned_ontology": "OperationForge",
        "circuit_breaker": {
            "failure_threshold": 2,
            "open_cooldown_ms": 200,
            "half_open_max_probes": 1
        }
    }))
    .expect("valid cfg");
    let trace = crate::mcp_gateway::StreamableHttpMcpTraceContext::default();

    // 1. Empty-body 428 and 431 MUST be deterministic (execution_outcome_known == true, NOT OutcomeUnknown)
    //    and MUST NOT trip the Warm MCP circuit breaker!
    for (m, expected_status) in [
        ("http_428", StatusCode::PRECONDITION_REQUIRED),
        ("http_431", StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE),
    ] {
        *mode.lock().await = m.to_string();
        let err = crate::mcp_gateway::call_streamable_http_mcp_tool(
            cfg.clone(),
            "apply_ontology_action",
            &json!({ "action": "AdvanceStage" }),
            &crate::mcp_identity::McpIdentity::Service(None),
            &trace,
        )
        .await
        .expect_err("deterministic 4xx must error");
        assert_eq!(err.status, expected_status);
        assert!(
            err.execution_outcome_known,
            "empty-body {expected_status} must NOT route to OutcomeUnknown"
        );
        assert!(!err.execution_retry_safe);
    }
    let snap_after_4xx = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
        .snapshot_for_endpoint(&endpoint_url);
    assert_eq!(snap_after_4xx.state, "closed");
    assert_eq!(snap_after_4xx.consecutive_failures, 0);

    // 2. HTTP 429 RATE_LIMITED with explicit `retryable: false` + `retryAfterMs: 10`:
    //    MUST make EXACTLY 1 wire call (0 auto-retries!) and preserve top-level `retryable: false`!
    *mode.lock().await = "http_429_non_retryable".to_string();
    let calls_before = tool_wire_calls.load(std::sync::atomic::Ordering::SeqCst);
    let err_429 = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "query_ontology",
        &json!({ "query": { "type": "Opportunity" } }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect_err("429 retryable:false must return error");
    assert_eq!(
        tool_wire_calls.load(std::sync::atomic::Ordering::SeqCst),
        calls_before + 1,
        "429 with explicit retryable:false must execute 0 auto-retries"
    );
    assert_eq!(err_429.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(err_429.execution_outcome_known);
    assert!(!err_429.execution_retry_safe);
    assert_eq!(err_429.error_code.as_deref(), Some("RATE_LIMITED"));
    assert_eq!(err_429.retry_after_ms, Some(10));
    let payload_429 = err_429.to_tool_error_payload();
    assert_eq!(payload_429["retryable"], json!(false));
    assert_eq!(payload_429["details"]["retryable"], json!(false));

    // Also test via StreamableHttpMcpSession::call_tool path (used by foundry_bridge)!
    let calls_before_sess = tool_wire_calls.load(std::sync::atomic::Ordering::SeqCst);
    let mut sess = crate::mcp_gateway::StreamableHttpMcpSession::open(
        cfg.clone(),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect("open session");
    let sess_err_429 = sess
        .call_tool(
            "query_ontology",
            &json!({ "query": { "type": "Opportunity" } }),
            &crate::mcp_identity::McpIdentity::Service(None),
            &trace,
        )
        .await
        .expect_err("session 429 retryable:false must return error");
    sess.teardown(&crate::mcp_identity::McpIdentity::Service(None), &trace)
        .await;
    assert_eq!(
        tool_wire_calls.load(std::sync::atomic::Ordering::SeqCst),
        calls_before_sess + 1,
        "session call_tool on 429 retryable:false must execute 0 auto-retries"
    );
    assert!(!sess_err_429.execution_retry_safe);
    assert_eq!(
        sess_err_429.to_tool_error_payload()["retryable"],
        json!(false)
    );

    // 3. HTTP 408 Request Timeout MUST STILL remain Ambiguous (execution_outcome_known == false)
    //    and count as an infrastructure failure toward tripping the circuit breaker!
    *mode.lock().await = "http_408".to_string();
    let err_408 = crate::mcp_gateway::call_streamable_http_mcp_tool(
        cfg.clone(),
        "apply_ontology_action",
        &json!({ "action": "AdvanceStage" }),
        &crate::mcp_identity::McpIdentity::Service(None),
        &trace,
    )
    .await
    .expect_err("408 must fail");
    assert!(
        !err_408.execution_outcome_known,
        "408 Request Timeout must remain OutcomeUnknown"
    );
    let snap_after_408 = crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker()
        .snapshot_for_endpoint(&endpoint_url);
    assert_eq!(snap_after_408.consecutive_failures, 1);

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);
    server_handle.abort();
}

#[tokio::test]
async fn wave1_a3_round3_null_alias_never_masks_has_more_or_next_cursor_in_sync_and_eval() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let mode = Arc::new(tokio::sync::Mutex::new("initial".to_string()));
    let mode_clone = Arc::clone(&mode);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind round3 null-alias mock");
    let addr = listener.local_addr().expect("addr");
    let endpoint_url = format!("http://{addr}/mcp");

    let router = Router::new().route(
        "/mcp",
        post(move |Json(payload): Json<Value>| {
            let mode_clone = Arc::clone(&mode_clone);
            async move {
                let method = payload
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let id = payload.get("id").cloned().unwrap_or(json!(1));
                match method {
                    "initialize" => (
                        StatusCode::OK,
                        [("mcp-session-id", "round3-null-alias-sess")],
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-06-18",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "round3-mock", "version": "1.0.0" }
                            }
                        })),
                    )
                        .into_response(),
                    "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                    "tools/call" => {
                        let current_mode = mode_clone.lock().await.clone();
                        let structured = match current_mode.as_str() {
                            "initial" => json!({
                                "releaseId": "rel-r3-v1",
                                "items": [
                                    {
                                        "ref": { "type": "Opportunity", "id": "opp-r3-1" },
                                        "revision": 1,
                                        "properties": { "name": "Round 3 Deal", "stage": "Qualified" }
                                    }
                                ],
                                "hasMore": false
                            }),
                            "null_has_more_alias" => json!({
                                "releaseId": "rel-r3-v2",
                                "items": [],
                                "hasMore": null,
                                "has_more": true
                            }),
                            "null_next_cursor_alias" => json!({
                                "releaseId": "rel-r3-v3",
                                "items": [
                                    {
                                        "ref": { "type": "Opportunity", "id": "one" },
                                        "revision": 2,
                                        "properties": { "name": "Partial Deal", "stage": "Discovery" }
                                    }
                                ],
                                "nextCursor": null,
                                "next_cursor": "pg2"
                            }),
                            _ => json!({ "items": [], "hasMore": false }),
                        };
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "structuredContent": structured,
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
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let team = create_test_team(app.clone(), None, "A3 Round3 Team", "a3-round3-team").await;
    let mcp_srv: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "a3-round3-foundry",
                "transport": "streamable_http",
                "config": {
                    "endpoint": endpoint_url,
                    "timeout_seconds": 5,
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
                "source_uri": format!("mcp://a3-round3-foundry/{}", mcp_srv.id),
                "display_name": "A3 Round3 Source",
                "owner_type": "team",
                "owner_id": team.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Seed 1 active projected object.
    let (sync1_status, sync1) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "mcp_server_id": mcp_srv.id,
                "object_type": "Opportunity",
                "where": {},
                "mark_missing_stale": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sync1_status, StatusCode::OK, "initial sync failed: {sync1}");

    let before_source = state
        .get_semantic_source(source.id)
        .await
        .expect("before source");
    let before_objects = state.list_semantic_objects().await.expect("before objects");
    let before_snapshot: Vec<(Uuid, String, String, chrono::DateTime<Utc>)> = before_objects
        .iter()
        .filter(|o| o.source_id == Some(source.id))
        .map(|o| (o.id, o.status.clone(), o.freshness.clone(), o.updated_at))
        .collect();
    assert_eq!(before_snapshot.len(), 1);

    // 2. `{ items: [], hasMore: null, has_more: true }` MUST fail closed in foundry_bridge sync
    //    WITHOUT marking existing projections stale or advancing freshness/last_ingested_at!
    tokio::time::sleep(Duration::from_millis(20)).await;
    *mode.lock().await = "null_has_more_alias".to_string();
    let (sync2_status, sync2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/semantic-sources/{}/sync-foundry", source.id),
            json!({
                "mcp_server_id": mcp_srv.id,
                "object_type": "Opportunity",
                "where": {},
                "mark_missing_stale": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        sync2_status,
        StatusCode::CONFLICT,
        "hasMore:null + has_more:true must fail closed in sync-foundry: {sync2}"
    );
    assert_eq!(sync2["code"], json!("TRUNCATED_SYNC_RESULT"));

    let after_source = state
        .get_semantic_source(source.id)
        .await
        .expect("after source");
    assert_eq!(
        after_source.last_ingested_at,
        before_source.last_ingested_at
    );
    assert_eq!(after_source.freshness, before_source.freshness);
    let after_objects = state.list_semantic_objects().await.expect("after objects");
    let after_snapshot: Vec<(Uuid, String, String, chrono::DateTime<Utc>)> = after_objects
        .iter()
        .filter(|o| o.source_id == Some(source.id))
        .map(|o| (o.id, o.status.clone(), o.freshness.clone(), o.updated_at))
        .collect();
    assert_eq!(after_snapshot, before_snapshot);

    // 3. `{ items: [{ id: "one" }], nextCursor: null, next_cursor: "pg2" }` MUST be rejected
    //    by eval_foundry_trial (not accepted as complete)!
    *mode.lock().await = "null_next_cursor_alias".to_string();
    let eval_err = crate::eval_foundry_trial::fetch_foundry_evaluation_cases_from_set(
        &state,
        mcp_srv.id,
        Some("Opportunity"),
        None,
        None,
        None,
        20,
    )
    .await
    .expect_err("nextCursor:null + next_cursor:pg2 must be rejected by eval_foundry_trial");
    assert_eq!(eval_err.status, StatusCode::CONFLICT);
    assert!(eval_err.execution_outcome_known);
    assert_eq!(
        eval_err.error_code.as_deref(),
        Some("TRUNCATED_EVAL_SET_RESULT")
    );

    crate::mcp_circuit_breaker::global_warm_mcp_circuit_breaker().reset_endpoint(&endpoint_url);
    server_handle.abort();
}
