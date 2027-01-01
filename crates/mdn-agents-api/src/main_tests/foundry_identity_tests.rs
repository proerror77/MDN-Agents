//! Check the HTTP identity independently of the request's trace fields.
use super::*;
use axum::{http::HeaderMap, response::IntoResponse, routing::get};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::sync::atomic::AtomicU16;

fn vector() -> Value {
    serde_json::from_str(include_str!(
        "../../../../contracts/on-behalf-of/mdn-on-behalf-of-v1.json"
    ))
    .unwrap()
}

struct TestVault {
    _env: Vec<EnvVarGuard>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for TestVault {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn vault() -> TestVault {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let vault = Router::new().route(
        "/v1/secret/data/integration",
        get(|| async {
            let v = vector();
            Json(json!({"data":{"data":{"bearer":v["token"],"signing":v["privateKeyPem"]}}}))
        }),
    );
    let handle = tokio::spawn(async move { axum::serve(listener, vault).await.unwrap() });
    TestVault {
        handle,
        _env: vec![
            EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1"),
            EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1"),
            EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault"),
            EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &format!("http://{addr}")),
            EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret"),
            EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "test-vault"),
        ],
    }
}

pub(super) async fn configure(state: &AppState, team: &str, mode: &str, config: &mut Value) {
    for key in ["bearer", "signing"] {
        state
            .create_secret_record(CreateSecretRecord {
                name: format!("integration-{key}"),
                path: "integration".into(),
                key: key.into(),
                scope_type: "team".into(),
                scope_id: Some(Uuid::parse_str(team).unwrap()),
                value: None,
            })
            .await
            .unwrap();
    }
    config["auth_secret_ref"] = json!("vault:integration#bearer");
    config["on_behalf_of"] = json!({
        "signing_key_ref":"vault:integration#signing","key_id":vector()["keyId"],"without_person":mode
    });
}

#[derive(Default)]
pub(super) struct ObservedCalls {
    requests: Mutex<Vec<(String, Option<String>, String)>>,
    next_error: AtomicU16,
}

pub(super) async fn respond(
    State(foundry): State<Arc<LabellingFoundry>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    let v = vector();
    assert!(
        headers
            .get("authorization")
            .is_some_and(|h| h == &format!("Bearer {}", v["token"].as_str().unwrap()))
    );
    let sub = headers.get("x-foundry-on-behalf-of").map(|header| {
        let raw = header.to_str().unwrap();
        let part = raw.split('.').nth(1).unwrap();
        let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).unwrap()).unwrap();
        assert!(
            (1..=60).contains(&(claims["exp"].as_i64().unwrap() - claims["iat"].as_i64().unwrap()))
        );
        claims["sub"].as_str().unwrap().to_string()
    });
    let method = body["method"].as_str().unwrap();
    let op = body["params"]["name"].as_str().unwrap_or(method);
    let sid = if method == "initialize" {
        Uuid::new_v4().to_string()
    } else {
        headers
            .get("mcp-session-id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string()
    };
    foundry
        .identity
        .requests
        .lock()
        .unwrap()
        .push((op.to_owned(), sub, sid.clone()));
    if op == "query_ontology" {
        let code = foundry.identity.next_error.swap(0, Ordering::SeqCst);
        if code == 404 {
            return (StatusCode::NOT_FOUND, "expired").into_response();
        }
        if code == 429 {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                [("retry-after", "0")],
                "limited",
            )
                .into_response();
        }
        if code == 401 || code == 403 {
            let name = if code == 401 {
                "invalid_on_behalf_of"
            } else {
                "on_behalf_of_not_allowed"
            };
            return (
                StatusCode::from_u16(code).unwrap(),
                Json(json!({"code":name,"error":"refused"})),
            )
                .into_response();
        }
    }
    let init = method == "initialize";
    let mut response = labelling_foundry(State(foundry), Json(body))
        .await
        .into_response();
    if init {
        response
            .headers_mut()
            .insert("mcp-session-id", sid.parse().unwrap());
    }
    response
}

fn query() -> Value {
    read(label("INTERNAL", &[]))
}

async fn same_agent(session: &StaffSession, person: Option<&str>) -> Uuid {
    let agent = session
        .state
        .get_session(session.id)
        .await
        .unwrap()
        .agent_id;
    let mut headers = vec![("x-mdn-agents-roles", "admin")];
    if let Some(person) = person {
        headers.push(("x-mdn-agents-subject", person));
    }
    let next: Session = request_json(
        session.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({"agent_id":agent,"title":"Review"}),
            &headers,
        ),
    )
    .await;
    next.id
}

async fn call(session: &StaffSession, id: Uuid, subject: &str) -> (StatusCode, Value) {
    post_as(
        subject,
        &session.app,
        "/api/tools/mcp.call/execute",
        json!({
            "session_id":id,"args":{"server":"foundry","tool":"query_ontology","args":query()}
        }),
    )
    .await
}

#[tokio::test]
async fn foundry_sessions_are_per_person_and_clearance_uses_the_service() {
    Box::pin(check_wire_identity(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_foundry_sessions_are_per_person() {
    Box::pin(check_wire_identity(postgres_staff_state().await)).await;
}

async fn check_wire_identity(state: AppState) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = StaffSession::with_state(
        Setup {
            on_behalf_of: Some("refuse"),
            ..Setup::default()
        },
        state,
    )
    .await;
    if matches!(&session.state.store, StoreBackend::Postgres(_)) {
        activate_postgres_strict(&session).await;
    }
    let other = same_agent(&session, Some("other")).await;
    let (first, second) = tokio::join!(
        session.call("query_ontology", query()),
        call(&session, other, "other")
    );
    for (status, body) in [first, second] {
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    session
        .foundry
        .identity
        .next_error
        .store(404, Ordering::SeqCst);
    let (status, body) = session.call("query_ontology", query()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    session
        .foundry
        .identity
        .next_error
        .store(429, Ordering::SeqCst);
    let (status, body) = session.call("query_ontology", query()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let requests = session.foundry.identity.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|(op, _, _)| op == "query_ontology")
            .count(),
        6
    );
    let mut subjects = std::collections::BTreeMap::new();
    for (op, person, sid) in requests.iter() {
        if op == "initialize" {
            assert!(subjects.insert(sid, person).is_none());
        } else {
            assert_eq!(subjects.get(sid), Some(&person), "identity changed on {op}");
        }
        if op == "ontology_check_model_clearance" {
            assert!(person.is_none());
        }
        if op == "query_ontology" {
            assert!(person.is_some());
        }
    }
    assert!(
        requests
            .iter()
            .any(|(op, _, _)| op == "ontology_check_model_clearance")
    );
    for (person, count) in [("staff-admin", 2), ("other", 1)] {
        assert_eq!(
            subjects
                .values()
                .filter(|p| p.as_deref() == Some(person))
                .count(),
            count
        );
    }
}

#[tokio::test]
async fn approval_does_not_replace_the_requester_with_the_approver() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = StaffSession::start(Setup {
        on_behalf_of: Some("refuse"),
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    let tool = session.approve("query_ontology", query()).await;
    assert_eq!(tool.status, "completed");
    let stored = session.stored().await;
    let events = session.state.list_events(session.id).await.unwrap();
    let audits = session
        .state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.event_type == "mcp.identity.selected"
                && e.payload["acts_for"] == "staff-admin"
                && e.actor_id == Some(tool.id))
    );
    assert!(audits.iter().any(|a| a.action == "mcp.identity.selected"
        && a.details["acts_for"] == "staff-admin"
        && a.resource_id == Some(tool.id)));
    assert!(!stored.contains("PRIVATE KEY"));
    assert!(!stored.contains("eyJhbGciOi"));
    let requests = session.foundry.identity.requests.lock().unwrap();
    let actual: Vec<_> = requests
        .iter()
        .filter(|(op, _, _)| op == "query_ontology")
        .map(|(_, p, _)| p.as_deref())
        .collect();
    assert_eq!(actual, [Some("staff-admin")]);
}

#[tokio::test]
async fn a_missing_person_uses_only_the_configured_policy() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    for policy in ["refuse", "service"] {
        let session = StaffSession::start(Setup {
            on_behalf_of: Some(policy),
            model_clearance: "off",
            ..Setup::default()
        })
        .await;
        let unowned = same_agent(&session, None).await;
        let (status, body) = call(&session, unowned, "operator").await;
        let requests = session.foundry.identity.requests.lock().unwrap();
        if policy == "refuse" {
            assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
            assert_eq!(body["code"], "on_behalf_of_person_required");
            assert!(requests.is_empty());
        } else {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert!(requests.iter().any(|(op, _, _)| op == "query_ontology"));
            assert!(requests.iter().all(|(_, p, _)| p.is_none()));
        }
    }
}

#[tokio::test]
async fn delegation_refusals_keep_their_codes_and_do_not_open_the_circuit() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = StaffSession::start(Setup {
        on_behalf_of: Some("refuse"),
        model_clearance: "off",
        ..Setup::default()
    })
    .await;
    for code in [401, 403, 401, 403, 401, 403] {
        session
            .foundry
            .identity
            .next_error
            .store(code, Ordering::SeqCst);
        let (status, body) = session.call("query_ontology", query()).await;
        assert_eq!(status.as_u16(), code, "{body}");
        assert_eq!(
            body["code"],
            if code == 401 {
                "invalid_on_behalf_of"
            } else {
                "on_behalf_of_not_allowed"
            }
        );
    }
    assert_eq!(
        session.call("query_ontology", query()).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn a_detached_session_remains_unowned_and_records_the_refusal() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = StaffSession::start(Setup {
        on_behalf_of: Some("refuse"),
        model_clearance: "off",
        ..Setup::default()
    })
    .await;
    let (status, body) = call(&session, session.id, "second-admin").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["code"], "on_behalf_of_person_required");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("lost") && e.contains("new session"))
    );
    assert_eq!(
        session.call("query_ontology", query()).await.0,
        StatusCode::FORBIDDEN
    );
    assert!(session.foundry.identity.requests.lock().unwrap().is_empty());
    let events = session.state.list_events(session.id).await.unwrap();
    let audits = session
        .state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap();
    assert!(events.iter().any(|e| e.event_type == "mcp.identity.refused"
        && e.payload["code"] == "on_behalf_of_person_required"));
    assert!(audits.iter().any(|a| a.action == "mcp.identity.refused"
        && a.details["code"] == "on_behalf_of_person_required"));
}

#[tokio::test]
async fn signed_calls_require_a_bounded_subject() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = StaffSession::start(Setup {
        on_behalf_of: Some("refuse"),
        model_clearance: "off",
        ..Setup::default()
    })
    .await;
    let long = "p".repeat(201);
    let id = same_agent(&session, Some(&long)).await;
    let (status, body) = call(&session, id, &long).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body["error"].as_str().is_some_and(|e| e.contains("200")));
    assert!(session.foundry.identity.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_saved_person_cannot_be_signed_without_authenticated_ingress() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = StaffSession::start(Setup {
        on_behalf_of: Some("refuse"),
        model_clearance: "off",
        ..Setup::default()
    })
    .await;
    let _dev = EnvVarGuard::remove("MDN_AGENTS_INSECURE_DEV_AUTH");
    let _ingress = EnvVarGuard::remove("MDN_AGENTS_TRUSTED_INGRESS_TOKEN");
    let v = vector();
    let cfg = crate::mcp_gateway::StreamableHttpMcpServerConfig::from_config(&json!({
        "endpoint":"http://127.0.0.1/mcp","auth_secret_ref":"vault:integration#bearer",
        "on_behalf_of":{"key_id":v["keyId"],"signing_key_ref":"vault:integration#signing"}
    }))
    .unwrap();
    let secrets = crate::ResolvedMcpRuntimeSecrets {
        resolved_count: 2,
        bearer_token: Some(crate::secrets::SecretValue::from_plaintext(
            v["token"].as_str().unwrap(),
        )),
        signing_key: Some(crate::secrets::SecretValue::from_plaintext(
            v["privateKeyPem"].as_str().unwrap(),
        )),
    };
    let result = crate::mcp_identity::McpIdentity::for_session(
        &session.state,
        session.id,
        None,
        &cfg,
        &secrets,
    )
    .await;
    let Err(err) = result else {
        panic!("the issuer needs authenticated ingress")
    };
    assert!(err.message.contains("MDN_AGENTS_TRUSTED_INGRESS_TOKEN"));
    assert!(session.foundry.identity.requests.lock().unwrap().is_empty());
}
