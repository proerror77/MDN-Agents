//! Two writers see the same team server. A loopback peer controls when the slow one resumes.
use super::session_creator_tests::{ADMIN, created, send};
use super::*;
use axum::routing::{get, post};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Notify;

#[derive(Default)]
struct Peer {
    hold: AtomicBool,
    reached: Notify,
    resume: Notify,
    probes: AtomicUsize,
    rollbacks: Mutex<Vec<Value>>,
}

impl Peer {
    async fn reply(&self) {
        if self.hold.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.resume.notified().await;
        }
    }

    async fn health(State(peer): State<Arc<Self>>) -> StatusCode {
        peer.probes.fetch_add(1, Ordering::SeqCst);
        peer.reply().await;
        StatusCode::OK
    }

    async fn list(State(peer): State<Arc<Self>>, Json(request): Json<Value>) -> Json<Value> {
        let result = match request["method"].as_str().unwrap() {
            "initialize" => json!({"protocolVersion":"2025-06-18","capabilities":{"tools":{}},
                "serverInfo":{"name":"controlled","version":"1"}}),
            "notifications/initialized" => json!({}),
            "tools/list" => {
                peer.reply().await;
                json!({"tools":[{"name":"search","annotations":{"readOnlyHint":true}},
                                {"name":"lookup","annotations":{"readOnlyHint":true}}]})
            }
            other => panic!("unexpected request {other}"),
        };
        Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result}))
    }

    async fn rollback(State(peer): State<Arc<Self>>, Json(request): Json<Value>) -> Json<Value> {
        peer.rollbacks.lock().unwrap().push(request);
        peer.reply().await;
        Json(json!({"status":"rolled_back"}))
    }
}

struct Fixture {
    state: AppState,
    app: Router,
    team: Uuid,
    peer: Arc<Peer>,
    url: String,
    handle: tokio::task::JoinHandle<()>,
    _env: Vec<EnvVarGuard>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl Fixture {
    async fn start(state: AppState) -> Self {
        let app = build_router(state.clone());
        let slug = Uuid::new_v4().simple().to_string();
        let org = created(
            &app,
            "/api/organizations",
            json!({"name":"Connector org","slug":format!("org-{slug}")}),
            ADMIN,
        )
        .await;
        let team = created(
            &app,
            &format!("/api/organizations/{}/teams", org["id"].as_str().unwrap()),
            json!({"name":"Connectors","slug":format!("team-{slug}")}),
            ADMIN,
        )
        .await;
        let team = serde_json::from_value(team["id"].clone()).unwrap();
        let peer = Arc::new(Peer::default());
        let routes = Router::new()
            .route("/health",get(Peer::health))
            .route("/mcp",post(Peer::list))
            .route("/rollback",post(Peer::rollback))
            .route("/v1/secret/data/connector",get(|| async {
                Json(json!({"data":{"data":{"token":"test-bearer","key":"test-signing-material"}}}))
            }))
            .with_state(peer.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
        let _env = vec![
            EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1"),
            EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault"),
            EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &url),
            EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret"),
            EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "test"),
            EnvVarGuard::remove("MDN_AGENTS_MCP_ROLLOUT_CONTROLLER_URL"),
            EnvVarGuard::remove("MDN_AGENTS_MCP_ROLLOUT_CONTROLLER_REQUIRED"),
            EnvVarGuard::remove("MDN_AGENTS_MCP_ROLLOUT_ROLLBACK_CONTROLLER_TOKEN"),
            EnvVarGuard::set(
                "MDN_AGENTS_MCP_ROLLOUT_ROLLBACK_CONTROLLER_URL",
                &format!("{url}/rollback"),
            ),
        ];
        Self {
            state,
            app,
            team,
            peer,
            url,
            handle,
            _env,
        }
    }

    fn base(&self) -> String {
        format!("/api/teams/{}/mcp-servers", self.team)
    }

    async fn server(&self, name: &str, delegated: bool) -> McpServerRecord {
        let mut config = json!({"endpoint":format!("{}/mcp",self.url),"health_url":format!("{}/health",self.url),
            "health_check":{"interval_seconds":3600,"enabled":true},"pinned_ontology":"Staff"});
        if delegated {
            for key in ["token", "key"] {
                self.state
                    .create_secret_record(CreateSecretRecord {
                        name: format!("connector-{}-{key}", self.team),
                        path: "connector".into(),
                        key: key.into(),
                        scope_type: "team".into(),
                        scope_id: Some(self.team),
                        value: None,
                    })
                    .await
                    .unwrap();
            }
            config["auth_secret_ref"] = json!("vault:connector#token");
            config["on_behalf_of"] = json!({"without_person":"service","key_id":"test","signing_key_ref":"vault:connector#key"});
        }
        let server=created(&self.app,&self.base(),json!({
            "name":name,"transport":"streamable_http","config":config,"tool_allowlist":["search","lookup"]
        }),ADMIN).await;
        serde_json::from_value(server).unwrap()
    }

    async fn read(&self, id: Uuid) -> McpServerRecord {
        self.state.get_mcp_server(self.team, id).await.unwrap()
    }

    async fn patch(&self, id: Uuid, suffix: &str, body: Value) {
        let (status, answer) = send(
            &self.app,
            "PATCH",
            &format!("{}/{id}{suffix}", self.base()),
            body,
            ADMIN,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        send(
            &self.app,
            "POST",
            &format!("{}/{path}", self.base()),
            body,
            ADMIN,
        )
        .await
    }

    async fn run(&self, path: &str) -> Value {
        let (status, body) = self.post(path, json!({})).await;
        assert_eq!(status, StatusCode::OK, "{path} {body}");
        body
    }

    async fn held<T>(&self, pending: impl Future<Output = T>, edit: impl Future<Output = ()>) -> T {
        self.peer.hold.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(pending, async {
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                self.peer.reached.notified(),
            )
            .await
            .expect("peer did not receive the request");
            edit.await;
            self.peer.resume.notify_one();
        });
        result
    }

    async fn no_success(&self, id: Uuid, action: &str) {
        assert!(
            !self
                .state
                .list_audit_logs(None)
                .await
                .unwrap()
                .iter()
                .any(|row| row.resource_id == Some(id) && row.action == action)
        );
    }

    async fn request_rollout(&self, id: Uuid) -> Uuid {
        let (status, body) = self
            .post(
                &format!("{id}/rollouts"),
                json!({
                    "tool_allowlist":["lookup"],"status":"active",
                    "activate_after":Utc::now()-chrono::Duration::minutes(2)
                }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        serde_json::from_value(body["rollout"]["id"].clone()).unwrap()
    }

    // The normalized PATCH has already been prepared from this snapshot.
    async fn save(
        &self,
        before: &McpServerRecord,
        config: Value,
    ) -> Result<McpServerRecord, AppError> {
        self.state
            .update_mcp_server(
                before,
                McpServerChange::Edit(UpdateMcpServerRecord {
                    config: Some(config),
                    transport: None,
                    tool_allowlist: None,
                }),
            )
            .await
    }
}

fn conflict((status, body): (StatusCode, Value)) {
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "mcp_server_changed");
    let message = body["error"].as_str().unwrap();
    assert!(
        message.contains("again") && message.contains("repeat"),
        "{message}"
    );
}

macro_rules! both_stores {
    ($memory:ident, $postgres:ident, $test:ident $(, $arg:expr)*) => {
        #[tokio::test]
        async fn $memory() {
            let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
            let fixture = Fixture::start(test_state_with_worker(Arc::new(InlineExecutionWorker))).await;
            Box::pin($test(&fixture $(, $arg)*)).await;
        }
        #[tokio::test]
        #[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
        async fn $postgres() {
            let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
            let fixture = Fixture::start(workflow_store_postgres_tests::postgres_workflow_store_state().await).await;
            Box::pin($test(&fixture $(, $arg)*)).await;
        }
    }
}

async fn health_change(f: &Fixture, field: &str) {
    let other = f.server("Second", false).await;
    let s = f.server("First", field == "policy").await;
    let (suffix, body) = match field {
        "policy" => {
            let mut config = s.config.clone();
            config["on_behalf_of"]["without_person"] = json!("refuse");
            ("", json!({"config":config}))
        }
        "transport" => ("", json!({"transport":"http+json"})),
        "allowlist" => ("", json!({"tool_allowlist":["search"]})),
        "disabled" => ("/status", json!({"status":"disabled"})),
        _ => unreachable!(),
    };
    let run = f
        .held(f.run("health/run-due"), f.patch(s.id, suffix, body))
        .await;
    let after = f.read(s.id).await;
    match field {
        "policy" => assert_eq!(after.config["on_behalf_of"]["without_person"], "refuse"),
        "transport" => assert_eq!(after.transport, "http+json"),
        "allowlist" => assert_eq!(after.tool_allowlist, ["search"]),
        "disabled" => assert_eq!(after.status, "disabled"),
        _ => unreachable!(),
    }
    assert!(
        after.config["health_check"]
            .get("last_checked_at")
            .is_none()
    );
    assert_eq!(run["skipped_count"], 1);
    assert_eq!(run["due_count"], 1);
    assert_eq!(run["results"][0]["server_id"], json!(other.id));
    assert_eq!(run["conflicts"][0]["server_id"], json!(s.id));
    assert_eq!(run["conflicts"][0]["code"], "mcp_server_changed");
    let retry = f.run("health/run-due").await;
    assert_eq!(retry["due_count"], 1);
    assert!(f.read(s.id).await.config["health_check"]["last_checked_at"].is_string());
    if field == "policy" {
        assert_eq!(f.peer.probes.load(Ordering::SeqCst), 3);
    }
}
both_stores!(
    health_policy,
    postgres_health_policy,
    health_change,
    "policy"
);
both_stores!(
    health_transport,
    postgres_health_transport,
    health_change,
    "transport"
);
both_stores!(
    health_allowlist,
    postgres_health_allowlist,
    health_change,
    "allowlist"
);
both_stores!(
    health_disabled,
    postgres_health_disabled,
    health_change,
    "disabled"
);

async fn overlapping_probes(f: &Fixture) {
    let s = f.server("First", false).await;
    // The second run saves its result while the first is still waiting.
    let mut latest = Value::Null;
    let first = f
        .held(f.run("health/run-due"), async {
            let second = f.run("health/run-due").await;
            assert_eq!(second["healthy_count"], 1);
            latest = f.read(s.id).await.config["health_check"].clone();
        })
        .await;
    assert_eq!(first["healthy_count"], 1);
    assert!(first.get("conflicts").is_none());
    assert_eq!(f.read(s.id).await.config["health_check"], latest);
}
both_stores!(late_probe, postgres_late_probe, overlapping_probes);

async fn empty_schedule(f: &Fixture) {
    // Adding an empty section changes the record but supplies no probe result.
    let s = f.server("First", false).await;
    let mut config = s.config.clone();
    config.as_object_mut().unwrap().remove("health_check");
    let before = f.save(&s, config.clone()).await.unwrap();
    config["health_check"] = json!({});
    f.patch(s.id, "", json!({"config":config})).await;
    let err = f.save(&before, before.config.clone()).await.unwrap_err();
    assert_eq!(err.error_code.as_deref(), Some("mcp_server_changed"));
    assert_eq!(f.read(s.id).await.config["health_check"], json!({}));
}
both_stores!(
    empty_health_section,
    postgres_empty_health_section,
    empty_schedule
);

async fn health_and_patch(f: &Fixture) {
    let before = f.server("First", false).await;
    let run = f.held(f.run("health/run-due"), async {}).await;
    assert_eq!(run["healthy_count"], 1, "{run}");
    let mut checked = f.read(before.id).await;
    let health = checked.config["health_check"].clone();
    let fields = checked.config["health_check"].as_object_mut().unwrap();
    assert!(fields.remove("last_checked_at").unwrap().is_string());
    assert_eq!(fields.remove("last_healthy"), Some(json!(true)));
    assert_eq!(fields.remove("last_status"), Some(json!("healthy")));
    assert_eq!(fields.remove("last_issues"), Some(json!([])));
    assert_eq!(json!(checked), json!(before));
    let mut prepared = before.config.clone();
    prepared["pinned_ontology"] = json!("Products");
    let saved = f.save(&before, prepared).await.unwrap();
    assert_eq!(saved.config["pinned_ontology"], "Products");
    assert_eq!(saved.config["health_check"], health);
    // An explicit replacement of health_check still resets the result.
    let mut config = saved.config;
    config["health_check"] = json!({"interval_seconds":1800});
    f.patch(before.id, "", json!({"config":config})).await;
    assert_eq!(
        f.read(before.id).await.config["health_check"],
        json!({"interval_seconds":1800})
    );
}
both_stores!(
    health_during_patch,
    postgres_health_during_patch,
    health_and_patch
);

async fn discovery(f: &Fixture) {
    let s = f.server("First", false).await;
    conflict(
        f.held(
            f.post(&format!("{}/discover", s.id), json!({})),
            f.patch(s.id, "", json!({"tool_allowlist":["search"]})),
        )
        .await,
    );
    let after = f.read(s.id).await;
    assert_eq!(after.tool_allowlist, ["search"]);
    assert!(after.config.get("discovered_tools").is_none());
    f.no_success(s.id, "mcp.server_tools_discovered").await;
}
both_stores!(held_discovery, postgres_held_discovery, discovery);

async fn writers(f: &Fixture, concurrent: bool) {
    let s = f.server("First", false).await;
    let edit = |name: &str| {
        let mut config = s.config.clone();
        config["pinned_ontology"] = json!(name);
        f.save(&s, config)
    };
    let (a, b) = if concurrent {
        tokio::join!(edit("A"), edit("B"))
    } else {
        (edit("A").await, edit("B").await)
    };
    let (winner, conflict) = match (a, b) {
        (Ok(a), Err(b)) => (a, b),
        (Err(a), Ok(b)) if concurrent => (b, a),
        other => panic!("expected one winner, got {other:?}"),
    };
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(conflict.error_code.as_deref(), Some("mcp_server_changed"));
    assert_eq!(json!(f.read(s.id).await), json!(winner));
}

both_stores!(stale_writer, postgres_stale_writer, writers, false);
both_stores!(
    concurrent_writers,
    postgres_concurrent_writers,
    writers,
    true
);

async fn rollout_request(f: &Fixture) {
    let s = f.server("First", false).await;
    conflict(
        f.held(
            f.post(&format!("{}/rollouts", s.id), json!({"status":"active"})),
            f.patch(s.id, "", json!({"tool_allowlist":["search"]})),
        )
        .await,
    );
    assert!(f.read(s.id).await.config.get("pending_rollout").is_none());
    f.no_success(s.id, "mcp.server_rollout_requested").await;
}
both_stores!(held_request, postgres_held_request, rollout_request);

async fn apply(f: &Fixture) {
    let s = f.server("First", false).await;
    let rollout = f.request_rollout(s.id).await;
    let response = f
        .held(
            f.post(&format!("{}/rollouts/{rollout}/apply", s.id), json!({})),
            f.patch(s.id, "/status", json!({"status":"disabled"})),
        )
        .await;
    let after = f.read(s.id).await;
    assert_eq!(after.status, "disabled");
    conflict(response);
    assert_eq!(after.config["pending_rollout"]["id"], json!(rollout));
    assert_eq!(after.tool_allowlist, s.tool_allowlist);
    f.no_success(s.id, "mcp.server_rollout_applied").await;
}
both_stores!(held_apply, postgres_held_apply, apply);

async fn rollback(f: &Fixture) {
    let s = f.server("First", false).await;
    let rollout = f.request_rollout(s.id).await;
    let path = format!("{}/rollouts/{rollout}", s.id);
    f.run(&format!("{path}/apply")).await;
    let url = format!("{path}/rollback");
    let mut config = s.config.clone();
    config["pinned_ontology"] = json!("Products");
    conflict(
        f.held(
            f.post(&url, json!({})),
            f.patch(
                s.id,
                "",
                json!({"config":config,"tool_allowlist":["search"]}),
            ),
        )
        .await,
    );
    let after = f.read(s.id).await;
    assert_eq!(after.config["pinned_ontology"], "Products");
    assert_eq!(after.config["last_rollout"]["status"], "applied");
    f.no_success(s.id, "mcp.server_rollout_rolled_back").await;
    let retry = f.run(&url).await;
    assert_eq!(retry["server"]["config"]["pinned_ontology"], "Staff");
    let requests = f.peer.rollbacks.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["rollout"]["id"], json!(rollout));
    assert_eq!(requests[0]["rollout"], requests[1]["rollout"]);
    assert_eq!(requests[0]["tool_allowlist"], json!(["lookup"]));
    assert_eq!(requests[1]["tool_allowlist"], json!(["search"]));
    assert_ne!(requests[0]["requested_at"], requests[1]["requested_at"]);
}
both_stores!(held_rollback, postgres_held_rollback, rollback);

async fn scheduled(f: &Fixture, expire: bool) {
    // The store visits the most recently created server first.
    let second = f.server("Second", false).await;
    let first = f.server("First", false).await;
    f.request_rollout(first.id).await;
    f.request_rollout(second.id).await;
    let changed = if expire {
        let pending = f.read(second.id).await;
        let mut config = pending.config.clone();
        config["pending_rollout"]["activation_window"]["activate_before"] =
            json!(Utc::now() - chrono::Duration::minutes(1));
        f.save(&pending, config).await.unwrap();
        second.id
    } else {
        first.id
    };
    let mut replacement = first.config.clone();
    replacement["pinned_ontology"] = json!("Products");
    let run = f
        .held(
            f.run("rollouts/run-due"),
            f.patch(
                changed,
                "",
                json!({"config":replacement,"tool_allowlist":["search"]}),
            ),
        )
        .await;
    let after = f.read(changed).await;
    assert_eq!(after.config["pinned_ontology"], "Products");
    assert_eq!(after.tool_allowlist, ["search"]);
    assert_eq!(
        after.config["pending_rollout"]["status"], "pending",
        "{run}"
    );
    assert_eq!(run["applied_count"], 1);
    assert_eq!(run["failed_count"], 0);
    assert_eq!(run["expired_count"], 0);
    assert_eq!(run["skipped_count"], 1);
    let skipped = &run["results"][usize::from(expire)];
    assert_eq!(skipped["server_id"], json!(changed));
    assert_eq!(skipped["status"], "skipped");
    assert_eq!(skipped["code"], "mcp_server_changed");
    f.no_success(changed, "mcp.server_rollout_expired").await;
    f.no_success(changed, "mcp.server_rollout_applied").await;
    let retry = f.run("rollouts/run-due").await;
    assert_eq!(
        retry[if expire {
            "expired_count"
        } else {
            "applied_count"
        }],
        1
    );
}
both_stores!(due_conflict, postgres_due_conflict, scheduled, false);
both_stores!(expiry_conflict, postgres_expiry_conflict, scheduled, true);
