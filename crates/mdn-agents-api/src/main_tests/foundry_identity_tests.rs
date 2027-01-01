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
    opening_error: Mutex<Option<(&'static str, u16)>>,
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
    let failure = if op == "query_ontology" {
        Some(foundry.identity.next_error.swap(0, Ordering::SeqCst))
    } else {
        let mut error = foundry.identity.opening_error.lock().unwrap();
        error
            .take_if(|(phase, _)| *phase == op)
            .map(|(_, code)| code)
    };
    if let Some(code) = failure {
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
    if op == "query_ontology" && body["params"]["arguments"]["query"]["where"]["id"] == "emp-7" {
        return Json(json!({"jsonrpc":"2.0","id":body["id"],"result":{"structuredContent":{
            "release":"staff-1","items":[{"ref":{"type":"Employee","id":"emp-7"},"revision":7,"properties":{}}]
        }}})).into_response();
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

async fn staff_server(session: &StaffSession) -> McpServerRecord {
    session
        .state
        .mcp_server_for_session_tool(session.id, "foundry", "query_ontology")
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn standalone_checks_use_the_service_and_tool_checks_use_the_starter() {
    Box::pin(check_live_identity(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_standalone_checks_use_the_service_and_tool_checks_use_the_starter() {
    Box::pin(check_live_identity(postgres_staff_state().await)).await;
}

async fn check_live_identity(state: AppState) {
    use crate::tests::session_creator_tests::{ALICE, BOB, created, send};
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = StaffSession::with_state(
        Setup {
            on_behalf_of: Some("refuse"),
            model_clearance: "off",
            ..Setup::default()
        },
        state,
    )
    .await;
    let app = &session.app;
    let state = &session.state;
    let server = staff_server(&session).await;
    let team = state.get_team(server.team_id).await.unwrap();
    for user in ["alice", "bob"] {
        create(
            app,
            &format!("/api/organizations/{}/memberships", team.organization_id),
            json!({"user_id":user,"team_id":server.team_id,"role":"operator"}),
        )
        .await;
    }
    let source = create(app,"/api/semantic-sources",json!({
        "source_type":"mcp_source","source_uri":format!("mcp://foundry/Staff/Employee/{}",server.id),
        "display_name":"Staff","owner_type":"team","owner_id":server.team_id,
        "metadata":{"mcp_server_id":server.id,"default_semantic_scopes":{"domain_scope":"staff"}},
        "provenance":{"mcp_server_id":server.id,"pinned_ontology":"Staff"}
    })).await;
    let object = create(app,"/api/semantic-objects",json!({
        "source_id":source["id"],"object_type":"business_object","object_key":"Staff:Employee:emp-7",
        "title":"Employee","summary":"Projected employee","semantic_scopes":{"domain_scope":"staff"},
        "trust_level":"source_attested","freshness":"current",
        "content":{"foundry_ref":{"type":"Employee","id":"emp-7"}},
        "provenance":{"projection":"mdn_foundry_streamable_http","mcp_server_id":server.id,
            "pinned_ontology":"Staff","foundry_object_type":"Employee","foundry_object_id":"emp-7",
            "source_revision":"7","release_id":"staff-1","observed_at":Utc::now(),
            "valid_until":Utc::now()+chrono::Duration::minutes(30)}
    })).await;
    let agent = state.get_session(session.id).await.unwrap().agent_id;
    let definition = create(app,"/api/workflow-definitions",json!({
        "name":"Check staff","entrypoint":"review","release_state":"released","default_agent_id":agent,
        "handoff_rules":{"root_task_grant":{
            "semantic_scopes":{"domain_scope":"staff"},
            "memory_scope":{"mode":"snapshot_only","allowed_object_ids":[object["id"]],"max_objects":1,"minimum_trust_level":"verified"},
            "tool_scope":{"read":["mcp.call"],"write":[],"external_write":[]},
            "connector_scope":{"mode":"read_only","allowed_connector_ids":["foundry"],"allowed_tool_names":["query_ontology"]}
        }}
    })).await;
    let run = created(
        app,
        "/api/workflow-runs",
        json!({"workflow_definition_id":definition["id"]}),
        ALICE,
    )
    .await;
    let id: Uuid = serde_json::from_value(run["primary_session_id"].clone()).unwrap();
    let check = json!({"mcp_server_id":server.id,"session_id":id,"action_name":"CheckStaff",
        "dependency_object_ids":[object["id"]],"verify_live_foundry":true});
    for cleared in [false, true] {
        if cleared {
            created(
                app,
                &format!("/api/sessions/{id}/messages"),
                json!({"message":"Review again"}),
                BOB,
            )
            .await;
        }
        assert_eq!(
            state.get_session(id).await.unwrap().acts_for.as_deref(),
            (!cleared).then_some("alice")
        );
        let before = state.list_events(id).await.unwrap().len();
        let (status, result) = send(
            app,
            "POST",
            "/api/foundry/pre-action-check",
            check.clone(),
            BOB,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["live_verified_object_count"], 1);
        let requests = std::mem::take(&mut *session.foundry.identity.requests.lock().unwrap());
        assert!(requests.iter().any(|(op, _, _)| op == "query_ontology"));
        assert!(
            requests.iter().all(|(_, person, _)| person.is_none()),
            "{requests:?}"
        );
        assert!(
            !state.list_events(id).await.unwrap()[before..]
                .iter()
                .any(|e| e.event_type.starts_with("mcp.identity."))
        );
        if !cleared {
            assert!(
                !state
                    .list_audit_logs(Some(id))
                    .await
                    .unwrap()
                    .iter()
                    .any(|a| a.action.starts_with("mcp.identity."))
            );
            let packet = created(
                app,
                &format!("/api/sessions/{id}/context-packet"),
                json!({}),
                ALICE,
            )
            .await;
            assert_eq!(packet["retrieved_objects"][0]["id"], object["id"]);
            let mut grant = state
                .get_task_grant(serde_json::from_value(run["root_task_grant_id"].clone()).unwrap())
                .await
                .unwrap();
            grant.parent_grant_id = Some(grant.id);
            grant.id = Uuid::new_v4();
            grant.context_packet_id = Some(serde_json::from_value(packet["id"].clone()).unwrap());
            let grant = state.create_task_grant(grant).await.unwrap();
            let result = created(
                app,
                "/api/tools/mcp.call/execute",
                json!({
                    "session_id":id,"task_grant_id":grant.id,
                    "args":{"server":"foundry","tool":"query_ontology","args":query(),
                        "dependency_object_ids":[object["id"]],"verify_live_foundry":true}
                }),
                ALICE,
            )
            .await;
            let requests = std::mem::take(&mut *session.foundry.identity.requests.lock().unwrap());
            assert_eq!(
                requests
                    .iter()
                    .filter(|(op, _, _)| op == "query_ontology")
                    .count(),
                2,
                "{result} {requests:?}"
            );
            assert!(
                requests
                    .iter()
                    .all(|(_, person, _)| person.as_deref() == Some("alice"))
            );
        }
    }
}

#[tokio::test]
async fn approved_calls_stop_on_a_cold_delegation_refusal() {
    Box::pin(check_opening_errors(false)).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_approved_calls_stop_on_a_cold_delegation_refusal() {
    Box::pin(check_opening_errors(true)).await;
}

async fn check_opening_errors(postgres: bool) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let _backoff = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_RETRY_BACKOFF_BASE_MS", "10");
    for (phase, code) in [
        ("initialize", 503),
        ("initialize", 401),
        ("initialize", 403),
        ("notifications/initialized", 401),
        ("notifications/initialized", 403),
    ] {
        let state = if postgres {
            postgres_staff_state().await
        } else {
            test_state_with_worker(Arc::new(InlineExecutionWorker))
        };
        let session = StaffSession::with_state(
            Setup {
                on_behalf_of: Some("service"),
                model_clearance: "off",
                approval_required: &["query_ontology"],
                ..Setup::default()
            },
            state,
        )
        .await;
        let foundry = &session.foundry;
        if code == 503 {
            foundry.fail_initialize.store(true, Ordering::SeqCst);
        } else {
            *foundry.identity.opening_error.lock().unwrap() = Some((phase, code));
        }
        let call = session.approve("query_ontology", query()).await;
        let jobs = session
            .state
            .execution_queue
            .list_for_session(session.id)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 1);
        let job = &jobs[0];
        assert_eq!(job.attempt_count, 1);
        assert_eq!(foundry.calls("query_ontology"), 0);
        let events = session.state.list_events(session.id).await.unwrap();
        let queued = events
            .iter()
            .any(|e| e.event_type == "execution.retry_queued");
        if code == 503 {
            assert_eq!(job.status, ExecutionJobStatus::Queued);
            assert!(queued);
            let delay = job.available_at.unwrap() - Utc::now();
            tokio::time::sleep(
                delay.to_std().unwrap_or_default() + std::time::Duration::from_millis(5),
            )
            .await;
            let done = Box::pin(crate::execution::run_execution_job(
                &session.state,
                job.id,
                "retry-worker",
            ))
            .await
            .unwrap();
            assert_eq!(done.status, ExecutionJobStatus::Completed);
            assert_eq!(done.attempt_count, 2);
            assert_eq!(foundry.calls("query_ontology"), 1);
            continue;
        }
        assert_eq!(job.status, ExecutionJobStatus::Failed, "{phase} {code}");
        assert_eq!(call.status, "failed");
        let expected = if code == 401 {
            "invalid_on_behalf_of"
        } else {
            "on_behalf_of_not_allowed"
        };
        assert_eq!(call.error.unwrap()["code"], expected);
        assert!(!queued);
        let count = foundry.identity.requests.lock().unwrap().len();
        let (status, body) = post_as(
            "another-admin",
            &session.app,
            &format!("/api/sessions/{}/messages", session.id),
            json!({"message":"Review"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(
            session
                .state
                .get_session(session.id)
                .await
                .unwrap()
                .acts_for
                .is_none()
        );
        let _ = Box::pin(crate::execution::run_execution_job(
            &session.state,
            job.id,
            "late-worker",
        ))
        .await;
        assert_eq!(foundry.identity.requests.lock().unwrap().len(), count);
        assert_eq!(
            session
                .state
                .execution_queue
                .list_for_session(session.id)
                .await
                .unwrap()[0]
                .attempt_count,
            1
        );
    }
}

// Keep the bearer and the same HTTP fixture, with no delegation setting.
async fn bearer_only(setup: Setup) -> StaffSession {
    let session = StaffSession::start(Setup {
        on_behalf_of: Some("refuse"),
        ..setup
    })
    .await;
    let mut server = staff_server(&session).await;
    server
        .config
        .as_object_mut()
        .unwrap()
        .remove("on_behalf_of");
    session
        .state
        .update_mcp_server(
            server.team_id,
            server.id,
            UpdateMcpServerRecord {
                config: Some(server.config),
                transport: None,
                tool_allowlist: None,
            },
        )
        .await
        .unwrap();
    session
}

#[tokio::test]
async fn without_delegation_clearance_precedes_secret_resolution() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = bearer_only(Setup::default()).await;
    let _unavailable = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "unavailable");
    let (status, body) = session.call("query_ontology", query()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"], "Foundry model clearance check failed");
    assert_eq!(
        session.violations().await,
        [("oag_model_clearance_missing".into(), true)]
    );
    assert!(session.foundry.identity.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn without_delegation_approved_calls_keep_the_clearance_failure() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = bearer_only(Setup {
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    let _unavailable = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "unavailable");
    let call = session.approve("query_ontology", query()).await;
    assert_eq!(call.status, "failed");
    assert_eq!(
        call.error.unwrap()["error"],
        "Foundry model clearance check failed"
    );
    assert_eq!(
        session.violations().await,
        [("oag_model_clearance_missing".into(), true)]
    );
    assert_eq!(
        session
            .state
            .execution_queue
            .list_for_session(session.id)
            .await
            .unwrap()[0]
            .status,
        ExecutionJobStatus::Failed
    );
    assert!(session.foundry.identity.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn without_a_signed_header_http_refusals_keep_their_standard_codes() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let session = bearer_only(Setup {
        model_clearance: "off",
        ..Setup::default()
    })
    .await;
    for (status, code) in [(401, "UNAUTHORIZED"), (403, "FORBIDDEN")] {
        session
            .foundry
            .identity
            .next_error
            .store(status, Ordering::SeqCst);
        let (http, body) = session.call("query_ontology", query()).await;
        assert_eq!(http, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["code"], code);
        let events = session.state.list_events(session.id).await.unwrap();
        let event = events
            .iter()
            .rev()
            .find(|e| e.event_type == "tool.error")
            .unwrap();
        let audits = session
            .state
            .list_audit_logs(Some(session.id))
            .await
            .unwrap();
        let audit = audits
            .iter()
            .find(|a| a.action == "tool.failed" && a.resource_id == event.actor_id)
            .unwrap();
        assert_eq!(event.payload["content"]["code"], code);
        assert!(event.payload["content"]["details"].is_object());
        assert_eq!(audit.details["error"], event.payload["content"]);
    }
    assert!(
        session
            .foundry
            .identity
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(_, person, _)| person.is_none())
    );
}

async fn legacy_session(approved: bool) -> (StaffSession, Arc<RecordingMcpGatewayClient>) {
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let gateway = Arc::new(RecordingMcpGatewayClient::default());
    state.mcp_gateway_config = Some(McpGatewayConfig {
        endpoint: "http://mcp.test".into(),
        timeout_seconds: 5,
        allowed_servers: vec!["foundry".into(), "another".into()],
    });
    state.mcp_gateway_client = gateway.clone();
    let session = StaffSession::with_state(
        Setup {
            on_behalf_of: Some("refuse"),
            model_clearance: "off",
            approval_required: if approved { &["query_ontology"] } else { &[] },
            ..Setup::default()
        },
        state,
    )
    .await;
    (session, gateway)
}

#[tokio::test]
async fn delegation_needs_streamable_http_on_create_patch_and_rollout() {
    use crate::tests::session_creator_tests::{ADMIN, send};
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let (session, _) = legacy_session(false).await;
    let server = staff_server(&session).await;
    let path = format!("/api/teams/{}/mcp-servers", server.team_id);
    let item = format!("{path}/{}", server.id);
    let mut outcomes = Vec::new();
    for (method, url, body) in [
        (
            "POST",
            path,
            json!({"name":"another","transport":"http+json","config":server.config,"tool_allowlist":["query_ontology"]}),
        ),
        (
            "POST",
            format!("{item}/rollouts"),
            json!({"transport":"http+json","reason":"Change transport"}),
        ),
        ("PATCH", item, json!({"transport":"http+json"})),
    ] {
        let (status, result) = send(&session.app, method, &url, body, ADMIN).await;
        outcomes.push((
            status,
            result["error"].as_str().unwrap_or_default().to_owned(),
        ));
    }
    for (status, message) in &outcomes {
        assert_eq!(*status, StatusCode::BAD_REQUEST, "{outcomes:?}");
        assert!(
            message.contains("on_behalf_of") && message.contains("streamable_http"),
            "{outcomes:?}"
        );
    }
    assert_eq!(staff_server(&session).await.transport, "streamable_http");
}

async fn check_legacy_dispatch(approved: bool) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _vault = vault().await;
    let (session, gateway) = legacy_session(approved).await;
    // Simulate a record stored before the transport constraint.
    let server = staff_server(&session).await;
    let StoreBackend::Memory(inner) = &session.state.store else {
        unreachable!()
    };
    inner
        .write()
        .await
        .mcp_servers
        .get_mut(&server.id)
        .unwrap()
        .transport = "http+json".into();
    if approved {
        let call = session.approve("query_ontology", query()).await;
        assert!(gateway.requests.lock().await.is_empty());
        assert_eq!(call.status, "failed");
        assert!(
            call.error.unwrap()["error"]
                .as_str()
                .unwrap()
                .contains("on_behalf_of")
        );
    } else {
        let (status, body) = session.call("query_ontology", query()).await;
        assert!(gateway.requests.lock().await.is_empty());
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body["error"].as_str().unwrap().contains("on_behalf_of"));
    }
}

#[tokio::test]
async fn legacy_gateway_cannot_receive_delegated_calls() {
    Box::pin(check_legacy_dispatch(false)).await;
}

#[tokio::test]
async fn legacy_gateway_cannot_receive_approved_delegated_calls() {
    Box::pin(check_legacy_dispatch(true)).await;
}
