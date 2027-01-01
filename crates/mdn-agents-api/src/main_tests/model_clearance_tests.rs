//! A Foundry result enters a session only if the model of its agent may see it (issue #207).

use super::*;
use axum::routing::post;

#[path = "foundry_identity_tests.rs"]
mod foundry_identity_tests;
use std::sync::atomic::{AtomicBool, Ordering};

/// The mock Foundry returns this text in each result and in each error.
const SALARY: &str = "salary-9000";

/// A Foundry that clears one model. It records the tools that MDN-Agents calls.
#[derive(Default)]
struct LabellingFoundry {
    calls: Mutex<Vec<String>>,
    clearance_answer: Mutex<Option<Value>>,
    identity: foundry_identity_tests::ObservedCalls,
    fail_initialize: AtomicBool,
    fail_check: AtomicBool,
}

impl LabellingFoundry {
    fn calls(&self, tool: &str) -> usize {
        let calls = self.calls.lock().expect("calls");
        calls.iter().filter(|called| *called == tool).count()
    }
}

/// `args.label` is the label of the result. `args.fail` makes the tool report an error.
async fn labelling_foundry(
    State(foundry): State<Arc<LabellingFoundry>>,
    Json(request): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if request["method"] == "initialize" {
        foundry
            .calls
            .lock()
            .expect("calls")
            .push("initialize".into());
        if foundry.fail_initialize.swap(false, Ordering::SeqCst) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"message": SALARY})),
            );
        }
    }
    let tool = request["params"]["name"].as_str().unwrap_or_default();
    let args = &request["params"]["arguments"];
    let mut result = match tool {
        "" => json!({
            "protocolVersion": "2025-06-18",
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "foundry", "version": "1.0.0" }
        }),
        "ontology_check_model_clearance" if args["provider"] == "check-error" => json!({
            "isError": true,
            "content": [{"type": "text", "text": format!("unavailable: {SALARY}")}],
            "structuredContent": {"code":"CONFLICT","nextCursor":SALARY}
        }),
        // A list entry cannot override a negative answer for the requested model.
        "ontology_check_model_clearance" if args["provider"] == "denied" => json!({
            "structuredContent": {
                "cleared": false, "allowed": false,
                "clearedModels": [{
                    "provider": "denied", "model": "mock-1",
                    "clearance": {"sensitivity": "INTERNAL", "compartments": []}
                }]
            }
        }),
        // The compartments of a clearance have no fixed order.
        "ontology_check_model_clearance" => json!({
            "structuredContent": {
                "cleared": args["provider"] == "anthropic",
                "clearedModels": [{
                    "provider": "anthropic",
                    "model": "mock-1",
                    "clearance": { "sensitivity": "CONFIDENTIAL", "compartments": ["HR", "Finance"] }
                }]
            }
        }),
        _ if args["fail"] == true => json!({
            "isError": true,
            "structuredContent": { "code": "CONFLICT", "nextCursor": SALARY },
            "content": [{ "type": "text", "text": format!("emp-7 has {SALARY}") }]
        }),
        _ => json!({
            "structuredContent": {
                "ontology": args["ontology"].as_str().unwrap_or("Staff"),
                "items": [{ "id": "emp-7", "note": SALARY }]
            }
        }),
    };
    if tool == "ontology_check_model_clearance"
        && let Some(answer) = foundry.clearance_answer.lock().expect("answer").as_ref()
    {
        result = json!({"structuredContent":answer});
    }
    if !tool.is_empty() {
        foundry.calls.lock().expect("calls").push(tool.to_string());
    }
    if tool == "ontology_check_model_clearance" && foundry.fail_check.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"message": SALARY})),
        );
    }
    if let Some(label) = args.get("label") {
        result["_meta"] = json!({ "mdn.foundry/classification": label });
    }
    (
        StatusCode::OK,
        Json(json!({ "jsonrpc": "2.0", "id": request["id"], "result": result })),
    )
}

struct Setup {
    on_behalf_of: Option<&'static str>,
    model_clearance: &'static str,
    /// The provider of the agent as Foundry knows it. `None`: MDN-Agents does not know it either.
    provider: Option<&'static str>,
    server_tools: &'static [&'static str],
    pinned_ontology: Option<&'static str>,
    approval_required: &'static [&'static str],
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            on_behalf_of: None,
            model_clearance: "strict",
            provider: Some("anthropic"),
            server_tools: &[
                "query_ontology",
                "apply_ontology_action",
                "ontology_check_model_clearance",
            ],
            pinned_ontology: Some("Staff"),
            approval_required: &[],
        }
    }
}

async fn post_as(subject: &str, app: &Router, uri: &str, body: Value) -> (StatusCode, Value) {
    let headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", subject),
    ];
    request_value(
        app.clone(),
        json_request_with_headers("POST", uri, body, &headers),
    )
    .await
}

async fn create(app: &Router, uri: &str, body: Value) -> Value {
    let (status, created) = post_as("staff-admin", app, uri, body).await;
    assert_eq!(status, StatusCode::OK, "{uri}: {created}");
    created
}

/// A session whose agent runs on the model `mock-1` and reads the ontology `Staff`.
struct StaffSession {
    app: Router,
    state: AppState,
    foundry: Arc<LabellingFoundry>,
    server: tokio::task::JoinHandle<()>,
    id: Uuid,
    approval_answers: Mutex<Vec<Value>>,
}

impl Drop for StaffSession {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl StaffSession {
    async fn start(setup: Setup) -> Self {
        Self::with_state(
            setup,
            test_state_with_worker(Arc::new(InlineExecutionWorker)),
        )
        .await
    }

    async fn with_state(setup: Setup, state: AppState) -> Self {
        let foundry = Arc::new(LabellingFoundry::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind foundry");
        let address = listener.local_addr().expect("foundry address");
        // A recycled local port must not reuse an earlier mock's warm MCP session.
        let path = format!("/mcp/{}", Uuid::new_v4());
        let router = Router::new()
            .route(
                &path,
                if setup.on_behalf_of.is_some() {
                    post(foundry_identity_tests::respond)
                } else {
                    post(labelling_foundry)
                },
            )
            .with_state(foundry.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("serve foundry");
        });

        let mut policy = serde_json::to_value(PolicyConfig::default()).expect("policy json");
        policy["oag_policy"]["model_clearance"] = json!(setup.model_clearance);
        let policy = serde_json::from_value(policy).expect("policy");
        state
            .activate_runtime_policy(Uuid::new_v4(), policy, 100)
            .await;
        if let Some(provider) = setup.provider {
            state
                .create_provider(CreateProviderRecord {
                    provider_type: "mock".to_string(),
                    name: "staff-llm".to_string(),
                    base_url: None,
                    default_model: None,
                    config: json!({ "clearance_provider": provider }),
                })
                .await
                .expect("provider");
        }

        let app = build_router(state.clone());
        let organization = create(
            &app,
            "/api/organizations",
            json!({ "name": "Staff", "slug": format!("staff-{}", Uuid::new_v4().simple()) }),
        )
        .await;
        let team = create(
            &app,
            &format!(
                "/api/organizations/{}/teams",
                organization["id"].as_str().expect("organization id")
            ),
            json!({ "name": "Staff", "slug": format!("staff-{}", Uuid::new_v4().simple()) }),
        )
        .await;
        let team_id = team["id"].as_str().expect("team id");
        create(
            &app,
            &format!("/api/teams/{team_id}/provider-access"),
            json!({ "provider_name": "staff-llm", "model_allowlist": ["mock-1"] }),
        )
        .await;
        let mut config = json!({ "endpoint": format!("http://{address}{path}") });
        if let Some(mode) = setup.on_behalf_of {
            foundry_identity_tests::configure(&state, team_id, mode, &mut config).await;
        }
        if let Some(ontology) = setup.pinned_ontology {
            config["pinned_ontology"] = json!(ontology);
        }
        create(
            &app,
            &format!("/api/teams/{team_id}/mcp-servers"),
            json!({
                "name": "foundry",
                "transport": "streamable_http",
                "config": config,
                "tool_allowlist": setup.server_tools
            }),
        )
        .await;
        let agent = create(
            &app,
            "/api/agents",
            json!({
                "name": "Staff agent",
                "team_id": team_id,
                "provider": "staff-llm",
                "model": "mock-1",
                "tools": ["mcp.call"],
                "tool_policy": { "approval_required": setup.approval_required },
                "semantic_scopes": { "domain_scope": "staff" }
            }),
        )
        .await;
        let session = create(
            &app,
            "/api/sessions",
            json!({ "agent_id": agent["id"], "title": "Staff session" }),
        )
        .await;
        let id = Uuid::parse_str(session["id"].as_str().expect("session id")).expect("uuid");
        Self {
            app,
            state,
            foundry,
            server,
            id,
            approval_answers: Mutex::default(),
        }
    }

    async fn call(&self, tool: &str, args: Value) -> (StatusCode, Value) {
        let call = json!({
            "session_id": self.id,
            "args": { "server": "foundry", "tool": tool, "args": args }
        });
        post_as(
            "staff-admin",
            &self.app,
            "/api/tools/mcp.call/execute",
            call,
        )
        .await
    }

    /// Requests a call that needs an approval, approves it and returns the finished call.
    async fn approve(&self, tool: &str, args: Value) -> ToolCall {
        let (status, body) = self.call(tool, args).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "approval_required", "{body}");
        let approval_id =
            Uuid::parse_str(body["approval_id"].as_str().expect("approval id")).expect("uuid");
        let approve = format!("/api/approvals/{approval_id}/approve");
        let (_, answer) = post_as("staff-approver", &self.app, &approve, json!({})).await;
        self.approval_answers
            .lock()
            .expect("approval answers")
            .push(answer);
        let approval = self
            .state
            .get_approval(approval_id)
            .await
            .expect("approval");
        self.state
            .get_tool_call(approval.tool_call_id.expect("tool call id"))
            .await
            .expect("tool call")
    }

    /// Everything that the session stores, and the context that its model gets.
    async fn stored(&self) -> String {
        let answers = self
            .approval_answers
            .lock()
            .expect("approval answers")
            .clone();
        let stored = json!({
            "approval_answers": answers,
            "execution_jobs": self.state.execution_queue.list_for_session(self.id).await.expect("jobs"),
            "events": self.state.list_events(self.id).await.expect("events"),
            "tool_calls": self.state.list_tool_calls(Some(self.id)).await.expect("tool calls"),
            "audit_logs": self.state.list_audit_logs(Some(self.id)).await.expect("audit logs"),
            "context": build_harness_context(&self.state, self.id, None, None)
                .await
                .expect("context"),
        });
        stored.to_string()
    }

    /// Code and enforcement of each recorded violation.
    async fn violations(&self) -> Vec<(String, bool)> {
        let events = self.state.list_events(self.id).await.expect("events");
        let audits = self
            .state
            .list_audit_logs(Some(self.id))
            .await
            .expect("audit");
        let violations: Vec<_> = events
            .iter()
            .filter(|event| event.event_type == "oag.policy_violation")
            .collect();
        let logged: Vec<_> = audits
            .iter()
            .filter(|row| row.action == "oag.policy_violation")
            .collect();
        assert_eq!(violations.len(), logged.len());
        for event in &violations {
            assert!(
                logged
                    .iter()
                    .any(|row| row.resource_id == event.actor_id && row.details == event.payload)
            );
        }
        violations
            .into_iter()
            .map(|event| {
                let code = event.payload["code"].as_str().expect("code");
                let enforced = event.payload["enforced"].as_bool().expect("enforced");
                (code.to_string(), enforced)
            })
            .collect()
    }
}

fn label(sensitivity: &str, compartments: &[&str]) -> Value {
    json!({ "sensitivity": sensitivity, "compartments": compartments })
}

fn read(label: Value) -> Value {
    json!({ "type": "Employee", "label": label })
}

fn failing_read(label: Value) -> Value {
    json!({ "type": "Employee", "label": label, "fail": true })
}

#[tokio::test]
async fn a_result_enters_the_session_only_if_the_model_may_see_it() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let session = StaffSession::start(Setup::default()).await;
    for covered in [
        label("INTERNAL", &[]),
        label("CONFIDENTIAL", &["Finance", "HR"]),
    ] {
        let (status, body) = session.call("query_ontology", read(covered.clone())).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["classification"], covered, "{body}");
        assert_eq!(body["result"]["items"][0]["note"], SALARY, "{body}");
        assert_eq!(body.get("withheld"), None, "{body}");
    }
    assert!(session.stored().await.contains(SALARY));
    assert!(session.violations().await.is_empty());

    let above = "oag_result_above_model_clearance";
    let unknown = "oag_result_label_missing";
    for (args, stored_label, code) in [
        (
            read(label("RESTRICTED", &["HR"])),
            label("RESTRICTED", &["HR"]),
            above,
        ),
        (
            read(label("CONFIDENTIAL", &["Legal"])),
            label("CONFIDENTIAL", &["Legal"]),
            above,
        ),
        // The contract requires sorted compartments.
        (
            read(label("CONFIDENTIAL", &["HR", "Finance"])),
            Value::Null,
            unknown,
        ),
        (json!({ "type": "Employee" }), Value::Null, unknown),
    ] {
        let session = StaffSession::start(Setup::default()).await;
        let (status, body) = session.call("query_ontology", args).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "called", "{body}");
        assert_eq!(body["classification"], stored_label, "{body}");
        assert_eq!(body["result"], Value::Null, "{body}");
        let notice = body["withheld"].as_str().expect("notice");
        assert!(notice.contains("anthropic/mock-1"), "{notice}");
        assert!(!session.stored().await.contains(SALARY));
        assert_eq!(session.violations().await, [(code.to_string(), true)]);
    }
}

#[tokio::test]
async fn the_text_of_an_error_needs_the_same_clearance() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup::default()).await;

    let restricted = label("RESTRICTED", &[]);
    let (status, body) = session
        .call("query_ontology", failing_read(restricted.clone()))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "CONFLICT", "{body}");
    assert_eq!(body["details"]["classification"], restricted, "{body}");
    assert!(!body.to_string().contains(SALARY), "{body}");
    assert!(!session.stored().await.contains(SALARY));

    let confidential = label("CONFIDENTIAL", &["HR"]);
    let (status, body) = session
        .call("query_ontology", failing_read(confidential.clone()))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["details"]["classification"], confidential, "{body}");
    let error = body["error"].as_str().expect("error");
    assert!(error.contains(SALARY), "{error}");
}

#[tokio::test]
async fn a_call_does_not_run_if_the_model_has_no_clearance() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    for setup in [
        Setup {
            provider: Some("openai"),
            ..Setup::default()
        },
        // The provider is not registered, so the model can be any model of the environment.
        Setup {
            provider: None,
            ..Setup::default()
        },
        // The server does not let MDN-Agents ask for the clearance.
        Setup {
            server_tools: &["query_ontology"],
            ..Setup::default()
        },
    ] {
        let session = StaffSession::start(setup).await;
        let (status, body) = session
            .call("query_ontology", read(label("INTERNAL", &[])))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        let error = body["error"].as_str().expect("error");
        assert!(error.contains("clearance"), "{error}");
        assert_eq!(session.foundry.calls("query_ontology"), 0);
        assert_eq!(
            session.violations().await,
            [("oag_model_clearance_missing".to_string(), true)]
        );
    }
}

#[tokio::test]
async fn audit_records_what_strict_would_do() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let session = StaffSession::start(Setup {
        model_clearance: "audit",
        ..Setup::default()
    })
    .await;
    let (status, body) = session
        .call("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(session.violations().await.is_empty());

    let (status, body) = session
        .call("query_ontology", read(label("RESTRICTED", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["items"][0]["note"], SALARY, "{body}");
    let (status, body) = session
        .call("query_ontology", failing_read(label("RESTRICTED", &[])))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body.to_string().contains(SALARY), "{body}");
    let above = ("oag_result_above_model_clearance".to_string(), false);
    assert_eq!(session.violations().await, [above.clone(), above]);

    let session = StaffSession::start(Setup {
        model_clearance: "audit",
        provider: Some("openai"),
        ..Setup::default()
    })
    .await;
    let (status, body) = session
        .call("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["items"][0]["note"], SALARY, "{body}");
    assert_eq!(
        session.violations().await,
        [("oag_model_clearance_missing".to_string(), false)]
    );
}

#[tokio::test]
async fn without_the_switch_a_result_only_gets_its_label() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    // An older server refuses the field, so a client that copies the policy must not get it.
    let default_policy = serde_json::to_value(PolicyConfig::default()).expect("policy json");
    assert_eq!(default_policy["oag_policy"].get("model_clearance"), None);
    {
        let _oag_mode = EnvVarGuard::set("MDN_AGENTS_OAG_MODE", "strict");
        let effective = PolicyConfig::default().effective_oag_policy();
        assert_eq!(effective.mode, crate::policy::OagMode::Strict);
        assert_eq!(effective.model_clearance, crate::policy::OagMode::Off);
    }

    let session = StaffSession::start(Setup {
        model_clearance: "off",
        ..Setup::default()
    })
    .await;
    let restricted = label("RESTRICTED", &["Legal"]);
    let (status, body) = session
        .call("query_ontology", read(restricted.clone()))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["classification"], restricted, "{body}");
    assert_eq!(body["result"]["items"][0]["note"], SALARY, "{body}");
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
    assert!(session.violations().await.is_empty());
}

#[tokio::test]
async fn an_approved_call_follows_the_model_clearance() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let session = StaffSession::start(Setup {
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    let restricted = label("RESTRICTED", &[]);
    let withheld = session
        .approve("query_ontology", read(restricted.clone()))
        .await;
    assert_eq!(withheld.status, "completed", "{withheld:?}");
    let result = withheld.result.expect("result");
    assert_eq!(result["classification"], restricted, "{result}");
    assert_eq!(result["result"], Value::Null, "{result}");
    assert!(result["withheld"].is_string(), "{result}");
    let failed = session
        .approve("query_ontology", failing_read(restricted))
        .await;
    assert_eq!(failed.status, "failed", "{failed:?}");
    assert_eq!(session.foundry.calls("query_ontology"), 2);
    assert!(!session.stored().await.contains(SALARY));
    let visible = session
        .approve("query_ontology", read(label("CONFIDENTIAL", &["HR"])))
        .await;
    let result = visible.result.expect("result");
    assert_eq!(result["result"]["items"][0]["note"], SALARY, "{result}");

    let session = StaffSession::start(Setup {
        provider: Some("openai"),
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    let refused = session
        .approve("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(refused.status, "failed", "{refused:?}");
    let error = refused.error.expect("error").to_string();
    assert!(error.contains("clearance"), "{error}");
    assert_eq!(session.foundry.calls("query_ontology"), 0);
}

#[tokio::test]
async fn a_withheld_read_does_not_allow_an_action() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup::default()).await;
    let promote = json!({
        "action": "Promote",
        "requestId": "promote-emp-7",
        "input": { "employeeId": "emp-7" },
        "label": label("INTERNAL", &[])
    });

    let (status, body) = session
        .call("query_ontology", read(label("RESTRICTED", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = session.call("apply_ontology_action", promote.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let error = body["error"].as_str().expect("error");
    assert!(error.contains("ontology_read_result_empty"), "{error}");
    assert_eq!(session.foundry.calls("apply_ontology_action"), 0);

    let (status, body) = session
        .call("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = session.call("apply_ontology_action", promote).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(session.foundry.calls("apply_ontology_action"), 1);
}

#[tokio::test]
async fn a_server_without_a_pinned_ontology_cannot_send_labelled_data() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup {
        pinned_ontology: None,
        ..Setup::default()
    })
    .await;

    // Servers other than Foundry have no labels, and Foundry does not know their data.
    let (status, body) = session
        .call("query_ontology", json!({ "type": "Employee" }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["items"][0]["note"], SALARY, "{body}");
    assert!(session.violations().await.is_empty());

    let (status, body) = session
        .call("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"], Value::Null, "{body}");
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
    assert_eq!(
        session.violations().await,
        [("oag_model_clearance_missing".to_string(), true)]
    );
}

#[tokio::test]
async fn a_clearance_error_does_not_copy_foundry_text_to_an_event_or_audit() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup {
        provider: Some("check-error"),
        ..Setup::default()
    })
    .await;
    let (status, body) = session
        .call("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(session.foundry.calls("query_ontology"), 0);
    assert!(!session.stored().await.contains(SALARY));
    assert!(!body.to_string().contains(SALARY));
    assert_eq!(
        session.violations().await,
        [("oag_model_clearance_missing".to_owned(), true)]
    );

    let approved = StaffSession::start(Setup {
        provider: Some("check-error"),
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    let call = approved
        .approve("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(call.status, "waiting_approval");
    assert_eq!(
        approved
            .state
            .execution_queue
            .list_for_session(approved.id)
            .await
            .unwrap()[0]
            .status,
        ExecutionJobStatus::Queued
    );
    assert_eq!(approved.foundry.calls("query_ontology"), 0);
    assert!(!approved.stored().await.contains(SALARY));
}

#[tokio::test]
async fn a_denial_or_missing_permission_finishes_an_approved_call_without_dispatch() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    for setup in [
        Setup {
            server_tools: &["query_ontology"],
            ..Setup::default()
        },
        Setup {
            provider: Some("denied"),
            ..Setup::default()
        },
    ] {
        let session = StaffSession::start(Setup {
            approval_required: &["query_ontology"],
            ..setup
        })
        .await;
        let call = session
            .approve("query_ontology", read(label("INTERNAL", &[])))
            .await;
        assert_eq!(session.foundry.calls("query_ontology"), 0);
        assert_eq!(call.status, "failed", "{call:?}");
        let events = session.state.list_events(session.id).await.unwrap();
        let failure = events
            .iter()
            .find(|event| event.event_type == "execution.failed")
            .unwrap();
        let details = &failure.payload["mcp_binding"];
        assert_eq!(details["pinned_ontology"], "Staff");
        assert_eq!(details.get("pinned_organization_id"), Some(&Value::Null));
        let jobs = session
            .state
            .execution_queue
            .list_for_session(session.id)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].status, ExecutionJobStatus::Failed);
        assert_eq!(jobs[0].attempt_count, 1);
    }
}

#[tokio::test]
async fn a_label_requires_a_string_sensitivity_for_data_and_error_text() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup::default()).await;
    let invalid = json!({"sensitivity":{"INTERNAL":null},"compartments":[]});
    let (status, body) = session.call("query_ontology", read(invalid.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.get("classification"), Some(&Value::Null));
    assert_eq!(body.get("result"), Some(&Value::Null));
    assert!(!body.to_string().contains(SALARY));
    let (status, body) = session.call("query_ontology", failing_read(invalid)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(!body.to_string().contains(SALARY));
    assert!(!session.stored().await.contains(SALARY));
    assert_eq!(
        session.violations().await,
        vec![("oag_result_label_missing".to_string(), true); 2]
    );
}

fn grant(model: &str, clearance: Value) -> Value {
    json!({"cleared":true, "clearedModels":[{
        "provider":"anthropic", "model":model, "clearance":clearance
    }]})
}

#[tokio::test]
async fn a_positive_answer_needs_a_matching_model_and_a_valid_grant() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let names = (0..101).map(|i| format!("c{i}")).collect::<Vec<_>>();
    for answer in [
        grant("another-model", label("INTERNAL", &[])),
        grant(
            "mock-1",
            json!({"sensitivity":{"INTERNAL":null},"compartments":[]}),
        ),
        grant("mock-1", label("INTERNAL", &["bad value"])),
        grant("mock-1", label("INTERNAL", &[""])),
        grant("mock-1", label("INTERNAL", &[&"x".repeat(81)])),
        grant(
            "mock-1",
            json!({"sensitivity":"INTERNAL","compartments":names}),
        ),
    ] {
        let session = StaffSession::start(Setup::default()).await;
        *session.foundry.clearance_answer.lock().unwrap() = Some(answer.clone());
        let (status, body) = session
            .call("query_ontology", read(label("INTERNAL", &[])))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{answer}: {body}");
        assert_eq!(session.foundry.calls("query_ontology"), 0);
        assert_eq!(
            session.violations().await,
            [("oag_model_clearance_missing".to_string(), true)]
        );
    }
}

#[tokio::test]
async fn a_malformed_grant_is_a_terminal_refusal_after_approval() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup {
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    *session.foundry.clearance_answer.lock().unwrap() =
        Some(grant("mock-1", label("INTERNAL", &["bad value"])));
    let call = session
        .approve("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(call.status, "failed");
    let jobs = session
        .state
        .execution_queue
        .list_for_session(session.id)
        .await
        .unwrap();
    assert_eq!(jobs[0].status, ExecutionJobStatus::Failed);
    assert_eq!(session.foundry.calls("query_ontology"), 0);
    assert!(!session.stored().await.contains(SALARY));
    assert_eq!(
        session.violations().await,
        [("oag_model_clearance_missing".to_string(), true)]
    );
}

#[tokio::test]
async fn recovering_a_prepared_failure_does_not_repeat_the_approved_read() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _attempts = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_MAX_ATTEMPTS", "3");
    let mut session = StaffSession::start(Setup {
        model_clearance: "off",
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    session.state.execution_queue = ExecutionQueue::memory_expiring_first_failure_tail();
    session.app = build_router(session.state.clone());

    let call = session
        .approve("query_ontology", failing_read(label("RESTRICTED", &[])))
        .await;
    assert_eq!(call.status, "failed");
    assert_eq!(session.foundry.calls("query_ontology"), 1);
    let jobs = session
        .state
        .execution_queue
        .list_for_session(session.id)
        .await
        .unwrap();
    let [job] = jobs.as_slice() else {
        panic!("expected one job")
    };
    assert_eq!(job.status, ExecutionJobStatus::Finalizing);
    assert_eq!(job.finalization_details["stage"], "failure_pending");
    assert!(job.attempt_count < job.max_attempts);
    assert!(
        job.lease_expires_at
            .is_some_and(|lease| lease <= Utc::now())
    );

    let recovered = Box::pin(crate::execution::run_execution_job(
        &session.state,
        job.id,
        "recovery-worker",
    ))
    .await
    .unwrap();
    assert_eq!(recovered.status, ExecutionJobStatus::Failed);
    assert_eq!(recovered.attempt_count, 1);
    assert!(recovered.claim_generation > job.claim_generation);
    let current = session.state.execution_queue.get(job.id).await.unwrap();
    assert_eq!(current.finalization_details["stage"], "failure_published");
    let events = session.state.list_events(session.id).await.unwrap();
    assert!(
        events
            .iter()
            .any(|e| execution_failure_event_matches_job(e, &current))
    );
    assert!(
        !events
            .iter()
            .any(|e| e.event_type == "execution.retry_queued")
    );
    assert_eq!(session.foundry.calls("query_ontology"), 1);
    // The expired and the new claims each left a failure. Only the new one
    // can use the tool outcome, even if the outcome precedes the cursor.
    let outcome = events
        .iter()
        .find(|e| e.event_type == "tool.error")
        .unwrap();
    let failures: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "execution.failed")
        .collect();
    assert_eq!(failures.len(), 2);
    assert!(outcome.seq < failures[0].seq && failures[0].seq < failures[1].seq);
    assert!(!execution_failure_event_matches_job(failures[0], &current));
    assert!(execution_failure_event_matches_job(failures[1], &current));
    session.enable_strict().await;
    *session.foundry.clearance_answer.lock().unwrap() =
        Some(grant("mock-1", label("RESTRICTED", &[])));
    let whole = session.resume_prompt().await;
    assert!(
        whole.contains("withheld") && whole.contains(SALARY),
        "{whole}"
    );
    let next = session.resume_prompt_after(failures[0].seq).await;
    assert!(
        next.contains(SALARY) && !next.contains("withheld"),
        "{next}"
    );
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 2);
}

#[tokio::test]
async fn recovering_a_prepared_initialization_failure_keeps_its_unpinned_binding() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _attempts = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_MAX_ATTEMPTS", "1");
    let mut session = StaffSession::start(Setup {
        model_clearance: "off",
        pinned_ontology: None,
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    session.state.execution_queue = ExecutionQueue::memory_expiring_first_failure_tail();
    session.app = build_router(session.state.clone());
    session
        .foundry
        .fail_initialize
        .store(true, Ordering::SeqCst);
    let call = session
        .approve("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(call.status, "failed");
    let queue = &session.state.execution_queue;
    let job = queue.list_for_session(session.id).await.unwrap().remove(0);
    assert_eq!(job.finalization_details["stage"], "failure_pending");
    let recovered = Box::pin(crate::execution::run_execution_job(
        &session.state,
        job.id,
        "second-worker",
    ))
    .await
    .unwrap();
    assert_eq!(recovered.status, ExecutionJobStatus::Failed);
    assert!(recovered.claim_generation > job.claim_generation);
    assert_eq!(session.foundry.calls("query_ontology"), 0);
    let events = session.state.list_events(session.id).await.unwrap();
    assert!(!events.iter().any(|e| e.event_type == "tool.error"));
    let failure = events
        .iter()
        .find(|e| execution_failure_event_matches_job(e, &recovered))
        .unwrap();
    assert_eq!(
        failure.payload["mcp_binding"].get("pinned_ontology"),
        Some(&Value::Null)
    );
    assert_eq!(
        failure.payload["mcp_binding"].get("pinned_organization_id"),
        Some(&Value::Null)
    );
    session.enable_strict().await;
    let context = build_harness_context(
        &session.state,
        session.id,
        Some(failure.seq),
        Some(failure.seq),
    )
    .await
    .unwrap();
    assert!(
        json!(context.recent_execution_failed)
            .to_string()
            .contains(SALARY)
    );
    assert!(
        session
            .resume_prompt_after(failure.seq - 1)
            .await
            .contains(SALARY)
    );
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
}

#[tokio::test]
async fn retry_the_clearance_check_before_dispatching_an_approved_call_once() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _backoff = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_RETRY_BACKOFF_BASE_MS", "10");
    let session = StaffSession::start(Setup {
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    session
        .foundry
        .fail_initialize
        .store(true, Ordering::SeqCst);
    let call = session
        .approve("query_ontology", read(label("INTERNAL", &[])))
        .await;
    let jobs = session
        .state
        .execution_queue
        .list_for_session(session.id)
        .await
        .unwrap();
    let job = &jobs[0];
    assert_eq!(job.status, ExecutionJobStatus::Queued);
    assert_eq!(job.attempt_count, 1);
    assert_eq!(session.foundry.calls("query_ontology"), 0);
    assert!(!session.stored().await.contains(SALARY));
    let delay = job.available_at.expect("backoff") - Utc::now();
    tokio::time::sleep(delay.to_std().unwrap_or_default() + std::time::Duration::from_millis(5))
        .await;
    let finished = Box::pin(crate::execution::run_execution_job(
        &session.state,
        job.id,
        "retry-worker",
    ))
    .await
    .expect("retry");
    assert_eq!(finished.status, ExecutionJobStatus::Completed);
    assert_eq!(finished.attempt_count, 2);
    assert_eq!(
        session.state.get_tool_call(call.id).await.unwrap().status,
        "completed"
    );
    assert_eq!(session.foundry.calls("initialize"), 2);
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 1);
    assert_eq!(session.foundry.calls("query_ontology"), 1);
}

#[tokio::test]
async fn an_unavailable_clearance_check_does_not_open_the_business_circuit() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _threshold = EnvVarGuard::set("MDN_AGENTS_MCP_CIRCUIT_FAILURE_THRESHOLD", "1");
    let session = StaffSession::start(Setup {
        model_clearance: "audit",
        ..Setup::default()
    })
    .await;
    session.foundry.fail_check.store(true, Ordering::SeqCst);
    let (status, body) = session
        .call("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["items"][0]["note"], SALARY);
    assert_eq!(session.foundry.calls("query_ontology"), 1);
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 1);
    assert_eq!(
        session.violations().await,
        [("oag_model_clearance_missing".to_string(), false)]
    );
}

#[tokio::test]
async fn an_unlabelled_generic_error_keeps_its_original_details() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup {
        pinned_ontology: None,
        ..Setup::default()
    })
    .await;
    let (status, body) = session
        .call("query_ontology", json!({"type":"Employee","fail":true}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(body.to_string().contains(SALARY));
    assert!(body["details"].get("classification").is_none(), "{body}");
}

impl StaffSession {
    async fn context(&self) -> HarnessContext {
        build_harness_context(&self.state, self.id, None, None)
            .await
            .expect("context")
    }

    async fn resume_prompt(&self) -> String {
        self.resume_prompt_after(0).await
    }

    async fn resume_prompt_after(&self, after_seq: i64) -> String {
        let events = collect_inbound_delta_events(&self.state, self.id, after_seq, None)
            .await
            .expect("resume events");
        format_resume_delta_prompt(&events)
    }

    async fn enable_strict(&self) {
        let mut policy = serde_json::to_value(PolicyConfig::default()).expect("policy");
        policy["oag_policy"]["model_clearance"] = json!("strict");
        self.state
            .activate_runtime_policy(
                Uuid::new_v4(),
                serde_json::from_value(policy).expect("policy"),
                100,
            )
            .await;
    }
}

#[tokio::test]
async fn strict_rechecks_prior_labels_and_unknown_results_without_changing_history() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    for mode in ["off", "audit"] {
        let session = StaffSession::start(Setup {
            model_clearance: mode,
            ..Setup::default()
        })
        .await;
        let restricted = label("RESTRICTED", &["HR"]);
        for args in [read(restricted.clone()), json!({"type":"Employee"})] {
            let (status, body) = session.call("query_ontology", args).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["result"]["items"][0]["note"], SALARY);
        }
        let before = session.foundry.calls("ontology_check_model_clearance");
        let ordinary = session.context().await;
        assert_eq!(ordinary.recent_tool_results.len(), 2);
        assert!(
            ordinary
                .recent_tool_results
                .iter()
                .all(|r| r.to_string().contains(SALARY))
        );
        assert_eq!(
            session.foundry.calls("ontology_check_model_clearance"),
            before
        );

        session.enable_strict().await;
        let context = session.context().await;
        assert!(!json!(context).to_string().contains(SALARY), "{mode}");
        assert_eq!(context.recent_tool_results.len(), 2);
        assert!(
            context
                .recent_tool_results
                .iter()
                .any(|r| r["content"]["classification"] == restricted)
        );
        for result in &context.recent_tool_results {
            assert!(result["content"]["result"].is_null());
            assert!(result["content"]["withheld"].is_string());
        }
        assert_eq!(
            session.foundry.calls("ontology_check_model_clearance"),
            before + 1
        );
        let history = session.state.list_events(session.id).await.expect("events");
        assert_eq!(
            history
                .iter()
                .filter(|e| e.event_type == "tool.result" && e.payload.to_string().contains(SALARY))
                .count(),
            2
        );
    }
}

#[tokio::test]
async fn an_approved_result_follows_the_current_clearance_on_each_turn() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let session = StaffSession::start(Setup {
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    let data = label("CONFIDENTIAL", &["HR"]);
    let call = session.approve("query_ontology", read(data.clone())).await;
    assert!(call.result.expect("result").to_string().contains(SALARY));
    assert!(json!(session.context().await).to_string().contains(SALARY));
    for answer in [
        json!({"cleared": true, "clearedModels":[{"provider":"anthropic","model":"mock-1","clearance":label("INTERNAL",&[])}]}),
        json!({"cleared": false, "clearedModels":[]}),
    ] {
        *session.foundry.clearance_answer.lock().expect("answer") = Some(answer);
        let context = session.context().await;
        assert!(!json!(context).to_string().contains(SALARY));
        assert_eq!(
            context.recent_tool_results[0]["content"]["classification"],
            data
        );
        assert!(context.recent_tool_results[0]["content"]["withheld"].is_string());
    }
    *session.foundry.clearance_answer.lock().expect("answer") = None;
    assert!(json!(session.context().await).to_string().contains(SALARY));
    assert_eq!(session.foundry.calls("query_ontology"), 1);
}

#[tokio::test]
async fn workflow_resume_rechecks_stored_foundry_data_under_the_current_policy() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let session = StaffSession::start(Setup {
        model_clearance: "off",
        ..Setup::default()
    })
    .await;
    let (status, body) = session
        .call("query_ontology", read(label("RESTRICTED", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(session.resume_prompt().await.contains(SALARY));
    session.enable_strict().await;
    let prompt = session.resume_prompt().await;
    assert!(!prompt.contains(SALARY));
    assert!(prompt.contains("withheld") && prompt.contains("RESTRICTED"));
}

#[tokio::test]
async fn withholding_an_approved_action_keeps_evidence_that_it_ran_on_turn_and_resume() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup {
        model_clearance: "off",
        approval_required: &["apply_ontology_action"],
        ..Setup::default()
    })
    .await;
    let (status, body) = session
        .call("query_ontology", read(label("RESTRICTED", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let action = session
        .approve(
            "apply_ontology_action",
            json!({
                "action":"Promote", "requestId":"promote-emp-7", "input":{"employeeId":"emp-7"}
            }),
        )
        .await;
    assert_eq!(action.status, "completed");
    assert!(action.result.expect("result").to_string().contains(SALARY));
    assert_eq!(session.context().await.approved_tool_result_count, 1);
    assert!(session.resume_prompt().await.contains(SALARY));

    session.enable_strict().await;
    let context = session.context().await;
    assert_eq!(context.approved_tool_result_count, 1);
    assert!(!json!(context).to_string().contains(SALARY));
    let approved = context
        .recent_tool_results
        .iter()
        .find(|r| r["tool_call_id"] == json!(action.id))
        .expect("approved result");
    let content = &approved["content"];
    assert_eq!(content["status"], "called");
    assert_eq!(content["approval"], "approved");
    assert_eq!(content["transport"], "streamable_http");
    assert_eq!(content["pinned_ontology"], "Staff");
    assert!(content.get("pinned_organization_id").is_some());
    assert!(content.get("approval_commit_token_id").is_none());
    assert!(content.get("target_binding").is_none());
    assert_eq!(content["result"], Value::Null);
    let notice = content["withheld"].as_str().expect("notice");
    assert!(notice.starts_with("The call ran, but its result is withheld"));
    let prompt = session.resume_prompt().await;
    assert!(!prompt.contains(SALARY));
    assert!(prompt.contains(r#""approval": "approved""#));
    assert!(prompt.contains(r#""status": "called""#));
    assert!(prompt.contains(notice));
    assert_eq!(session.foundry.calls("apply_ontology_action"), 1);
}

#[tokio::test]
async fn a_stored_result_distinguishes_a_failed_clearance_check_from_a_refusal() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    for (provider, reason) in [
        ("check-error", "clearance check failed"),
        ("denied", "no confirmed clearance"),
    ] {
        let session = StaffSession::start(Setup {
            model_clearance: "off",
            provider: Some(provider),
            ..Setup::default()
        })
        .await;
        let (status, body) = session
            .call("query_ontology", read(label("INTERNAL", &[])))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        session.enable_strict().await;
        let context = session.context().await;
        assert!(!json!(context).to_string().contains(SALARY));
        let notice = context.recent_tool_results[0]["content"]["withheld"]
            .as_str()
            .unwrap();
        assert!(notice.contains(reason), "{notice}");
    }
}

impl StaffSession {
    async fn change_pin(&self, pin: Option<&str>) {
        let server = self
            .state
            .mcp_server_for_session_tool(self.id, "foundry", "query_ontology")
            .await
            .unwrap()
            .unwrap();
        let mut config = server.config;
        if let Some(name) = pin {
            config["pinned_ontology"] = json!(name);
        } else {
            config.as_object_mut().unwrap().remove("pinned_ontology");
        }
        self.state
            .update_mcp_server(
                server.team_id,
                server.id,
                UpdateMcpServerRecord {
                    config: Some(config),
                    transport: None,
                    tool_allowlist: None,
                },
            )
            .await
            .unwrap();
    }

    async fn failed_call_outputs(&self, call: &ToolCall) -> [String; 2] {
        let failure = self
            .state
            .list_events(self.id)
            .await
            .unwrap()
            .into_iter()
            .find(|e| {
                e.event_type == "execution.failed" && e.payload["tool_call_id"] == json!(call.id)
            })
            .unwrap();
        let context =
            build_harness_context(&self.state, self.id, Some(failure.seq), Some(failure.seq))
                .await
                .unwrap();
        let payload = &context.recent_execution_failed[0]["payload"];
        assert_eq!(payload["status"], "failed");
        let prompt = self.resume_prompt().await;
        assert!(prompt.contains(r#""status": "failed""#));
        for key in ["execution_job_id", "tool_call_id", "approval_id"] {
            assert_eq!(payload[key], failure.payload[key]);
            assert!(prompt.contains(payload[key].as_str().unwrap()));
        }
        [json!(context).to_string(), prompt]
    }
}

#[tokio::test]
async fn removing_a_pin_does_not_release_a_previous_failure() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup {
        model_clearance: "off",
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    let call = session
        .approve("query_ontology", failing_read(label("INTERNAL", &[])))
        .await;
    assert_eq!(call.status, "failed");
    for output in session.failed_call_outputs(&call).await {
        assert!(output.contains(SALARY));
    }
    session.change_pin(None).await;
    session.enable_strict().await;
    for output in session.failed_call_outputs(&call).await {
        assert!(!output.contains(SALARY));
        assert!(output.contains("withheld"));
    }
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);

    session.change_pin(Some("Staff")).await;
    for output in session.failed_call_outputs(&call).await {
        assert!(output.contains(SALARY), "matching binding and clearance");
    }
    *session.foundry.clearance_answer.lock().unwrap() = Some(json!({"cleared":false}));
    for output in session.failed_call_outputs(&call).await {
        assert!(!output.contains(SALARY));
    }
}

#[tokio::test]
async fn a_new_pin_cannot_clear_historical_data_from_another_ontology() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    for pinned_ontology in [Some("Benefits"), None] {
        let session = StaffSession::start(Setup {
            model_clearance: "off",
            pinned_ontology,
            ..Setup::default()
        })
        .await;
        let mut args = read(label("INTERNAL", &[]));
        args["ontology"] = json!("Benefits");
        let (status, result) = session.call("query_ontology", args).await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["result"]["ontology"], "Benefits");
        assert_eq!(result["pinned_ontology"], json!(pinned_ontology));
        assert!(session.resume_prompt().await.contains(SALARY));
        session.change_pin(Some("Staff")).await;
        session.enable_strict().await;
        for output in [
            json!(session.context().await).to_string(),
            session.resume_prompt().await,
        ] {
            assert!(!output.contains(SALARY), "{pinned_ontology:?}");
            assert!(output.contains("withheld"));
        }
        assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
    }
}

#[tokio::test]
async fn declined_approvals_keep_the_local_reason_without_claiming_execution() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    for decision in ["rejected", "expired"] {
        let session = StaffSession::start(Setup {
            model_clearance: "off",
            approval_required: &["query_ontology"],
            ..Setup::default()
        })
        .await;
        let (status, body) = session
            .call("query_ontology", read(label("INTERNAL", &[])))
            .await;
        assert_eq!(status, StatusCode::OK);
        let id = Uuid::parse_str(body["approval_id"].as_str().unwrap()).unwrap();
        let (approval, call, _) = session
            .state
            .decline_approval_and_tool_call(id, decision, "system")
            .await
            .unwrap();
        assert_eq!(call.unwrap().status, "denied");
        session.enable_strict().await;
        let context = session.context().await;
        let receipt = &context.recent_tool_results[0]["content"];
        assert_eq!(receipt["status"], "denied");
        assert_eq!(receipt["approval"], decision);
        assert_eq!(receipt["reason"], json!(approval.reason));
        assert!(receipt.get("withheld").is_none());
        let prompt = session.resume_prompt().await;
        let (_, encoded) = prompt.split_once('\n').unwrap();
        let entries: Vec<Value> = serde_json::from_str(encoded).unwrap();
        let result = entries
            .iter()
            .find(|entry| entry["content"]["approval"] == decision)
            .unwrap();
        assert_eq!(result["succeeded"], false);
        assert_eq!(result["content"]["status"], "denied");
        assert!(prompt.contains(&receipt["reason"].to_string()));
        assert!(prompt.contains(decision));
        assert!(!prompt.contains("The call ran"));
        assert_eq!(session.foundry.calls("query_ontology"), 0);
        assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
    }
}

#[tokio::test]
async fn ordinary_failures_record_null_pins_and_keep_their_text() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup {
        model_clearance: "off",
        pinned_ontology: None,
        approval_required: &["query_ontology"],
        ..Setup::default()
    })
    .await;
    let call = session
        .approve("query_ontology", json!({"type":"Employee","fail":true}))
        .await;
    assert_eq!(call.status, "failed");
    session.enable_strict().await;
    for output in session.failed_call_outputs(&call).await {
        assert!(output.contains(SALARY));
    }
    let details = &call.error.as_ref().unwrap()["details"];
    for key in ["pinned_ontology", "pinned_organization_id"] {
        assert_eq!(details.get(key), Some(&Value::Null));
    }
    // A legacy event has no binding. The shared tool row cannot supply one.
    let StoreBackend::Memory(store) = &session.state.store else {
        unreachable!()
    };
    {
        let mut store = store.write().await;
        let error = store
            .events
            .get_mut(&session.id)
            .unwrap()
            .iter_mut()
            .find(|e| e.event_type == "tool.error")
            .unwrap();
        error.payload["content"]
            .as_object_mut()
            .unwrap()
            .remove("details");
    }
    for output in session.failed_call_outputs(&call).await {
        assert!(!output.contains(SALARY));
    }
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
}

#[tokio::test]
async fn stored_data_without_a_label_needs_no_clearance_request() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = StaffSession::start(Setup {
        model_clearance: "off",
        ..Setup::default()
    })
    .await;
    let (status, result) = session
        .call("query_ontology", json!({"type":"Employee"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert!(result.to_string().contains(SALARY));
    session.enable_strict().await;
    for output in [
        json!(session.context().await).to_string(),
        session.resume_prompt().await,
    ] {
        assert!(!output.contains(SALARY));
        assert!(output.contains("withheld"));
    }
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
}

/// Leave the first error on the shared tool row. The last attempt runs through
/// the worker, including the real MCP request and its durable outcome writers.
async fn approved_retry_with_stale_row() -> (StaffSession, ToolCall, Uuid) {
    let session = StaffSession::with_state(
        Setup {
            model_clearance: "off",
            approval_required: &["query_ontology"],
            ..Setup::default()
        },
        test_state_with_worker(Arc::new(QueueBackedExecutionWorker)),
    )
    .await;
    let call = session
        .approve("query_ontology", failing_read(label("RESTRICTED", &[])))
        .await;
    let queue = &session.state.execution_queue;
    let id = queue.list_for_session(session.id).await.unwrap()[0].id;
    queue.start(id, "first-worker").await.unwrap();
    let stale = json!({"error":"earlier error","details":{
        "pinned_ontology":"Staff","pinned_organization_id":null,
        "classification":label("INTERNAL",&[])
    }});
    session
        .state
        .update_tool_call_status(call.id, "failed", None, Some(stale))
        .await
        .unwrap();
    let retry = queue.retry_or_fail(id, "earlier error").await.unwrap();
    assert_eq!(retry.status, ExecutionJobStatus::Queued);
    (session, call, id)
}

async fn check_stale_row_replay(session: &StaffSession, call: &ToolCall) {
    let row = session.state.get_tool_call(call.id).await.unwrap();
    assert_eq!(
        row.error.unwrap()["details"]["classification"],
        label("INTERNAL", &[])
    );
    session.enable_strict().await;
    *session.foundry.clearance_answer.lock().unwrap() =
        Some(grant("mock-1", label("INTERNAL", &[])));
    let outputs = session.failed_call_outputs(call).await;
    assert_eq!(
        outputs.each_ref().map(|s| s.contains(SALARY)),
        [false, false]
    );
    assert!(outputs.iter().all(|s| s.contains("withheld")));
}

#[tokio::test]
async fn a_failure_before_dispatch_cannot_use_the_previous_attempts_label() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _limit = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_MAX_ATTEMPTS", "2");
    let _backoff = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_RETRY_BACKOFF_BASE_MS", "0");
    let (session, call, id) = approved_retry_with_stale_row().await;
    session
        .foundry
        .fail_initialize
        .store(true, Ordering::SeqCst);
    let _ = Box::pin(crate::execution::run_execution_job(
        &session.state,
        id,
        "last-worker",
    ))
    .await;
    let job = session.state.execution_queue.get(id).await.unwrap();
    assert_eq!(job.status, ExecutionJobStatus::Failed);
    assert_eq!(job.attempt_count, 2);
    assert!(job.last_error.as_deref().unwrap().contains(SALARY));
    assert_eq!(session.foundry.calls("query_ontology"), 0);
    let events = session.state.list_events(session.id).await.unwrap();
    assert!(!events.iter().any(|e| e.event_type == "tool.error"));
    let failure = events
        .iter()
        .find(|e| execution_failure_event_matches_job(e, &job))
        .unwrap();
    assert_eq!(failure.payload["mcp_binding"]["pinned_ontology"], "Staff");
    assert!(failure.payload["mcp_binding"]["classification"].is_null());
    check_stale_row_replay(&session, &call).await;
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
}

#[tokio::test]
async fn recovery_uses_the_label_from_the_error_event_when_the_row_write_stopped() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _limit = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_MAX_ATTEMPTS", "2");
    let _backoff = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_RETRY_BACKOFF_BASE_MS", "0");
    let (session, call, id) = approved_retry_with_stale_row().await;
    let state = &session.state;
    let StoreBackend::Memory(store) = &state.store else {
        unreachable!()
    };
    store.write().await.interrupt_error_projection = Some(call.id);
    let err = Box::pin(crate::execution::run_execution_job(
        state,
        id,
        "last-worker",
    ))
    .await
    .unwrap_err();
    assert_eq!(err.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(store.read().await.interrupt_error_projection, None);
    let job = state.execution_queue.get(id).await.unwrap();
    assert_eq!(job.status, ExecutionJobStatus::Executing);
    assert_eq!(job.attempt_count, 2);
    let events = state.list_events(session.id).await.unwrap();
    let error = events
        .iter()
        .find(|e| e.event_type == "tool.error")
        .unwrap();
    assert_eq!(
        error.payload["content"]["details"]["classification"],
        label("RESTRICTED", &[])
    );
    state
        .execution_queue
        .renew_started(id, "last-worker", job.claim_generation, 1)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let recovered = Box::pin(
        crate::execution::recover_expired_execution_with_durable_outcome(
            state,
            &job,
            "recovery-worker",
        ),
    )
    .await
    .unwrap();
    assert_eq!(recovered.status, ExecutionJobStatus::Failed);
    assert!(recovered.claim_generation > job.claim_generation);
    assert!(recovered.last_error.as_deref().unwrap().contains(SALARY));
    check_stale_row_replay(&session, &call).await;
    *session.foundry.clearance_answer.lock().unwrap() =
        Some(grant("mock-1", label("RESTRICTED", &[])));
    for output in session.failed_call_outputs(&call).await {
        assert!(output.contains(SALARY));
    }
    assert_eq!(session.foundry.calls("query_ontology"), 1);
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 4);
}

async fn postgres_staff_state() -> AppState {
    let mut state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    // Keep this policy revision separate from the other PostgreSQL tests.
    state.tenant_id = Uuid::new_v4();
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, 'Staff', $2)")
        .bind(state.tenant_id)
        .bind(format!("staff-{}", state.tenant_id.simple()))
        .execute(pool)
        .await
        .unwrap();
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state
}

async fn postgres_staff_session(pinned_ontology: Option<&'static str>) -> StaffSession {
    StaffSession::with_state(
        Setup {
            model_clearance: "off",
            pinned_ontology,
            approval_required: &["query_ontology"],
            ..Setup::default()
        },
        postgres_staff_state().await,
    )
    .await
}

async fn activate_postgres_strict(session: &StaffSession) {
    let mut policy = serde_json::to_value(PolicyConfig::default()).unwrap();
    policy["oag_policy"]["model_clearance"] = json!("strict");
    let revision = create(
        &session.app,
        "/api/policy/revisions",
        json!({"name":"strict-replay","body":policy}),
    )
    .await;
    let id = revision["id"].as_str().unwrap();
    for action in ["gate", "activate"] {
        create(
            &session.app,
            &format!("/api/policy/revisions/{id}/{action}"),
            json!({}),
        )
        .await;
    }
    assert_eq!(
        session
            .state
            .policy_for_session(session.id)
            .await
            .unwrap()
            .effective_oag_policy()
            .model_clearance,
        crate::policy::OagMode::Strict
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_an_approved_failure_keeps_its_binding_after_a_pin_change() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let session = postgres_staff_session(Some("Staff")).await;
    let call = session
        .approve("query_ontology", failing_read(label("INTERNAL", &[])))
        .await;
    assert_eq!(call.status, "failed");
    let error = call.error.as_ref().unwrap();
    assert_eq!(error["details"]["pinned_ontology"], "Staff");
    assert_eq!(error["details"]["classification"], label("INTERNAL", &[]));
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
    activate_postgres_strict(&session).await;
    for output in session.failed_call_outputs(&call).await {
        assert!(output.contains(SALARY));
    }
    // One check for the session turn, another for workflow resume.
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 2);
    session.change_pin(Some("Benefits")).await;
    for output in session.failed_call_outputs(&call).await {
        assert!(!output.contains(SALARY));
        assert!(output.contains("withheld"));
    }
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 2);
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_a_failure_without_a_tool_error_uses_the_finalizing_jobs_binding() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _limit = EnvVarGuard::set("MDN_AGENTS_EXECUTION_JOB_MAX_ATTEMPTS", "1");
    let session = postgres_staff_session(None).await;
    session
        .foundry
        .fail_initialize
        .store(true, Ordering::SeqCst);
    let call = session
        .approve("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(call.status, "failed");
    let jobs = session
        .state
        .execution_queue
        .list_for_session(session.id)
        .await
        .unwrap();
    let job = &jobs[0];
    assert_eq!(job.status, ExecutionJobStatus::Failed);
    assert_eq!(
        job.finalization_details["mcp_binding"].get("pinned_ontology"),
        Some(&Value::Null)
    );
    assert!(job.last_error.as_deref().unwrap().contains(SALARY));
    let events = session.state.list_events(session.id).await.unwrap();
    assert!(!events.iter().any(|event| event.event_type == "tool.error"));
    let failure = events
        .iter()
        .find(|e| execution_failure_event_matches_job(e, job))
        .unwrap();
    assert!(failure.payload.get("mcp_binding").is_none());
    // Overwrite the shared projection only after real PostgreSQL finalization.
    // Its stale pin would reverse both decisions if replay relied on that row.
    let stale = json!({"error":"earlier error","details":{
        "pinned_ontology":"Staff","pinned_organization_id":null,
        "classification":label("INTERNAL",&[])
    }});
    session
        .state
        .update_tool_call_status(call.id, "failed", None, Some(stale.clone()))
        .await
        .unwrap();
    assert_eq!(
        session.state.get_tool_call(call.id).await.unwrap().error,
        Some(stale)
    );
    activate_postgres_strict(&session).await;
    for output in session.failed_call_outputs(&call).await {
        assert!(output.contains(SALARY));
    }
    session.change_pin(Some("Staff")).await;
    for output in session.failed_call_outputs(&call).await {
        assert!(!output.contains(SALARY));
        assert!(output.contains("withheld"));
    }
    assert_eq!(session.foundry.calls("query_ontology"), 0);
    assert_eq!(session.foundry.calls("ontology_check_model_clearance"), 0);
}

async fn check_direct_foundry_tools(state: AppState) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let mut staff = StaffSession::with_state(
        Setup {
            model_clearance: "off",
            server_tools: &["query_ontology", "apply_ontology_action", "restricted_read"],
            ..Setup::default()
        },
        state,
    )
    .await;
    let server = staff
        .state
        .mcp_server_for_session_tool(staff.id, "foundry", "query_ontology")
        .await
        .unwrap()
        .unwrap();
    let agent = create(&staff.app, "/api/agents", json!({
        "name":"Bound reader", "team_id":server.team_id, "provider":"staff-llm", "model":"mock-1",
        "tools":["mcp.call"], "mcp_server_ids":[server.id],
        "tool_policy":{"approval_required":["apply_ontology_action"],"blocked_tools":["restricted_read"]},
        "semantic_scopes":{"domain_scope":"staff"}
    })).await;
    let direct = create(
        &staff.app,
        "/api/sessions",
        json!({"agent_id":agent["id"],"mcp_server_id":server.id}),
    )
    .await;
    staff.id = serde_json::from_value(direct["id"].clone()).unwrap();
    // A manual call can arrive before the first provider turn has bound a packet.
    let (_, initial) = active_task_grant_for_session(&staff.state, staff.id)
        .await
        .unwrap()
        .unwrap();
    assert!(initial.context_packet_id.is_none());
    let (status, body) = staff
        .call("query_ontology", read(label("INTERNAL", &[])))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["items"][0]["note"], SALARY, "{body}");
    assert_eq!(staff.foundry.calls("query_ontology"), 1);
    let context = staff.context().await;
    let grant = context.task_grant_id.expect("direct Foundry session grant");
    assert!(context.provider_tool_names.iter().any(|t| t == "mcp.call"));
    assert_eq!(grant, initial.id);
    assert_eq!(
        staff
            .state
            .get_task_grant(grant)
            .await
            .unwrap()
            .tool_calls_used,
        1
    );
    let (status, body) = staff.call("restricted_read", json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(staff.foundry.calls("restricted_read"), 0);
    let (status, body) = post_as(
        "staff-admin",
        &staff.app,
        "/api/tools/mcp.call/execute",
        json!({
            "session_id":staff.id,"args":{"server":"unbound","tool":"query_ontology","args":{}}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(staff.foundry.calls("query_ontology"), 1);
    let (status, body) = staff
        .call(
            "apply_ontology_action",
            json!({
                "action":"Promote","requestId":"promote-emp-7","input":{"employeeId":"emp-7"}
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "approval_required", "{body}");
    assert_eq!(staff.foundry.calls("apply_ontology_action"), 0);
    let calls = staff.state.list_tool_calls(Some(staff.id)).await.unwrap();
    assert!(calls.iter().all(|call| call.task_grant_id == Some(grant)));
    assert!(calls.iter().any(|call| call.status == "waiting_approval"));
}

#[tokio::test]
async fn direct_foundry_calls_follow_the_version_and_wait_for_write_approval() {
    Box::pin(check_direct_foundry_tools(test_state_with_worker(
        Arc::new(InlineExecutionWorker),
    )))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_direct_foundry_calls_follow_the_version_and_wait_for_write_approval() {
    Box::pin(check_direct_foundry_tools(postgres_staff_state().await)).await;
}
