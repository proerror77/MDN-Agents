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
    unhealthy: AtomicBool,
    rollbacks: Mutex<Vec<Value>>,
}

impl Peer {
    async fn listen() -> (Arc<Self>, String, tokio::task::JoinHandle<()>) {
        let peer = Arc::new(Peer::default());
        let routes = Router::new()
            .route("/health",get(Peer::health))
            .route("/mcp",post(Peer::list))
            .route("/rollback",post(Peer::rollback))
            .route("/approve",post(Peer::approve))
            .route("/v1/secret/data/connector",get(|| async {
                Json(json!({"data":{"data":{"token":"test-bearer","key":"test-signing-material"}}}))
            }))
            .with_state(peer.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
        (peer, url, handle)
    }

    fn checks(&self) -> usize {
        self.probes.load(Ordering::SeqCst)
    }

    async fn reply(&self) {
        if self.hold.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.resume.notified().await;
        }
    }

    async fn health(State(peer): State<Arc<Self>>) -> StatusCode {
        peer.probes.fetch_add(1, Ordering::SeqCst);
        peer.reply().await;
        if peer.unhealthy.load(Ordering::SeqCst) {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::OK
        }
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

    async fn approve(State(peer): State<Arc<Self>>) -> Json<Value> {
        peer.reply().await;
        Json(json!({"status":"approved"}))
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
    other: Arc<Peer>,
    other_url: String,
    handles: [tokio::task::JoinHandle<()>; 2],
    _env: Vec<EnvVarGuard>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for handle in &self.handles {
            handle.abort();
        }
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
        let (peer, url, handle) = Peer::listen().await;
        let (other, other_url, other_handle) = Peer::listen().await;
        let _env = vec![
            EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1"),
            EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault"),
            EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &url),
            EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret"),
            EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "test"),
            EnvVarGuard::remove("MDN_AGENTS_MCP_ROLLOUT_CONTROLLER_URL"),
            EnvVarGuard::remove("MDN_AGENTS_MCP_ROLLOUT_CONTROLLER_TOKEN"),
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
            other,
            other_url,
            handles: [handle, other_handle],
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

    async fn remove(&self, id: Uuid) {
        match &self.state.store {
            StoreBackend::Memory(inner) => {
                inner.write().await.mcp_servers.remove(&id).unwrap();
            }
            StoreBackend::Postgres(pool) => {
                let deleted = sqlx::query("DELETE FROM mcp_servers WHERE team_id=$1 AND id=$2")
                    .bind(self.team)
                    .bind(id)
                    .execute(pool)
                    .await
                    .unwrap();
                assert_eq!(deleted.rows_affected(), 1);
            }
        }
    }

    // PATCH and expiry can reach the write without waiting for a peer.
    async fn during_write<T>(
        &self,
        id: Uuid,
        write: impl Future<Output = T>,
        edit: impl Future<Output = ()>,
    ) -> T {
        let gate = Arc::new(tokio::sync::Barrier::new(2));
        let request = crate::store_governance::MCP_WRITE_GATE.scope((id, gate.clone()), write);
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(request, async {
                gate.wait().await;
                edit.await;
                gate.wait().await;
            })
        })
        .await
        .expect("request did not reach the store");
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
        self.request_target(id, json!({"tool_allowlist":["lookup"]}))
            .await
    }

    async fn request_target(&self, id: Uuid, mut target: Value) -> Uuid {
        target["activate_after"] = json!(Utc::now() - chrono::Duration::minutes(2));
        let (status, body) = self.post(&format!("{id}/rollouts"), target).await;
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
    assert_eq!(saved.config["health_check"], before.config["health_check"]);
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
    if expire {
        // This edit finished before the second server's turn, so expire its latest record.
        assert_eq!(run["applied_count"], 1);
        assert_eq!(run["expired_count"], 1);
        assert_eq!(run["skipped_count"], 0);
        assert_eq!(run["failed_count"], 0);
        assert_eq!(after.config["last_rollout"]["status"], "expired");
        assert!(after.config.get("pending_rollout").is_none());
        return;
    }
    assert_eq!(
        after.config["pending_rollout"]["status"], "pending",
        "{run}"
    );
    assert_eq!(run["applied_count"], 1);
    assert_eq!(run["failed_count"], 0);
    assert_eq!(run["expired_count"], 0);
    assert_eq!(run["skipped_count"], 1);
    let skipped = &run["results"][0];
    assert_eq!(skipped["server_id"], json!(changed));
    assert_eq!(skipped["status"], "skipped");
    assert_eq!(skipped["code"], "mcp_server_changed");
    f.no_success(changed, "mcp.server_rollout_expired").await;
    f.no_success(changed, "mcp.server_rollout_applied").await;
    let retry = f.run("rollouts/run-due").await;
    assert_eq!(retry["applied_count"], 1);
}
both_stores!(due_conflict, postgres_due_conflict, scheduled, false);
both_stores!(
    expiry_after_patch,
    postgres_expiry_after_patch,
    scheduled,
    true
);

fn at_address(config: &Value, url: &str) -> Value {
    let mut config = config.clone();
    config["endpoint"] = json!(format!("{url}/mcp"));
    config["health_url"] = json!(format!("{url}/health"));
    config
}

async fn next_turn(f: &Fixture, rollout: bool) {
    let second = f.server("Second", false).await;
    let first = f.server("First", false).await;
    f.patch(
        second.id,
        "",
        json!({"config":at_address(&second.config,&f.other_url)}),
    )
    .await;
    let route = if rollout {
        f.request_rollout(first.id).await;
        f.request_rollout(second.id).await;
        "rollouts/run-due"
    } else {
        "health/run-due"
    };
    f.other.probes.store(0, Ordering::SeqCst);
    f.peer.probes.store(0, Ordering::SeqCst);
    let run = f
        .held(
            f.run(route),
            f.patch(second.id, "", json!({"config":second.config})),
        )
        .await;
    assert_eq!(f.other.checks(), 0, "contacted the old address");
    assert_eq!(f.peer.checks(), 2);
    assert_eq!(run["results"][1]["server_id"], json!(second.id));
    assert_eq!(run["skipped_count"], 0);
    if rollout {
        assert_eq!(run["applied_count"], 2);
        assert_eq!(run["results"][1]["status"], "applied");
        assert_eq!(f.read(second.id).await.tool_allowlist, ["lookup"]);
    } else {
        assert_eq!(run["healthy_count"], 2);
    }
    let next = f.run(route).await;
    assert_eq!(next["skipped_count"], 2);
    assert_eq!(f.other.checks(), 0);
    assert_eq!(f.peer.checks(), 2);
}
both_stores!(fresh_preflight, postgres_fresh_preflight, next_turn, true);
both_stores!(fresh_health, postgres_fresh_health, next_turn, false);

async fn approval_changed(f: &Fixture) {
    let s = f.server("Second", false).await;
    f.patch(
        s.id,
        "",
        json!({"config":at_address(&s.config,&f.other_url)}),
    )
    .await;
    let id = f.request_rollout(s.id).await;
    f.other.probes.store(0, Ordering::SeqCst);
    let _controller = EnvVarGuard::set(
        "MDN_AGENTS_MCP_ROLLOUT_CONTROLLER_URL",
        &format!("{}/approve", f.url),
    );
    let run = f
        .held(
            f.run("rollouts/run-due"),
            f.patch(s.id, "", json!({"config":s.config})),
        )
        .await;
    assert_eq!((f.other.checks(), f.peer.checks()), (0, 0));
    assert_eq!(run["skipped_count"], 1);
    assert_eq!(run["failed_count"], 0);
    assert_eq!(run["results"][0]["code"], "mcp_server_changed");
    assert_eq!(
        run["results"][0]["controller_execution"]["status"],
        "approved"
    );
    assert_eq!(
        f.read(s.id).await.config["pending_rollout"]["id"],
        json!(id)
    );
    f.no_success(s.id, "mcp.server_rollout_applied").await;
    // New health evidence alone leaves this allowlist-only approval valid.
    let retry = f
        .held(f.run("rollouts/run-due"), async {
            assert_eq!(f.run("health/run-due").await["healthy_count"], 1);
        })
        .await;
    assert_eq!(retry["controller_execution_count"], 1);
    assert_eq!(retry["applied_count"], 1);
    assert_eq!((f.other.checks(), f.peer.checks()), (0, 2));
    assert_eq!(
        f.read(s.id).await.config["health_check"]["last_healthy"],
        true
    );
}
both_stores!(held_approval, postgres_held_approval, approval_changed);

async fn read_failure(f: &Fixture, rollout: bool) {
    let last = f.server("Last", false).await;
    let gone = f.server("Gone", false).await;
    let first = f.server("First", false).await;
    let path = if rollout {
        for id in [first.id, gone.id, last.id] {
            f.request_rollout(id).await;
        }
        "rollouts/run-due"
    } else {
        "health/run-due"
    };
    f.peer.probes.store(0, Ordering::SeqCst);
    let run = f.held(f.run(path), f.remove(gone.id)).await;
    assert_eq!(f.peer.checks(), 2);
    assert_eq!(run["results"][1]["status"], "failed");
    assert_eq!(run["results"][1]["server_id"], json!(gone.id));
    assert_eq!(run["results"][2]["server_id"], json!(last.id));
    if rollout {
        assert_eq!(run["failed_count"], 1);
        assert_eq!(run["applied_count"], 2);
    } else {
        assert_eq!(run["unhealthy_count"], 1);
        assert_eq!(run["healthy_count"], 2);
    }
}
both_stores!(
    missing_rollout_row,
    postgres_missing_rollout_row,
    read_failure,
    true
);
both_stores!(
    missing_health_row,
    postgres_missing_health_row,
    read_failure,
    false
);

async fn restored_evidence(f: &Fixture) {
    let original = f.server("Original", false).await;
    let target = at_address(&original.config, &f.other_url);
    let id = f
        .request_target(original.id, json!({"config":target}))
        .await;
    let path = format!("{}/rollouts/{id}", original.id);
    f.run(&format!("{path}/apply")).await;
    f.peer.unhealthy.store(true, Ordering::SeqCst);
    let rollback = f
        .held(f.run(&format!("{path}/rollback")), async {
            assert_eq!(f.run("health/run-due").await["healthy_count"], 1);
            assert_eq!(
                f.read(original.id).await.config["health_check"]["last_healthy"],
                true
            );
        })
        .await;
    assert_eq!(rollback["preflight_health"]["healthy"], false);
    let restored = f.read(original.id).await;
    assert_eq!(restored.config["endpoint"], original.config["endpoint"]);
    assert_eq!(
        restored.config["health_check"],
        original.config["health_check"]
    );
    assert!(mcp_server_health_check_is_due(&restored, Utc::now()));
    assert_eq!(f.run("health/run-due").await["unhealthy_count"], 1);
    assert_eq!(
        f.read(original.id).await.config["health_check"]["last_healthy"],
        false
    );
}
both_stores!(rollback_probe, postgres_rollback_probe, restored_evidence);

async fn apply_new_address(f: &Fixture) {
    let s = f.server("First", false).await;
    f.patch(
        s.id,
        "",
        json!({"config":at_address(&s.config,&f.other_url)}),
    )
    .await;
    let mut target = s.config.clone();
    target.as_object_mut().unwrap().remove("health_check");
    let id = f.request_target(s.id, json!({"config":target})).await;
    f.held(f.run(&format!("{}/rollouts/{id}/apply", s.id)), async {
        assert_eq!(f.run("health/run-due").await["healthy_count"], 1);
    })
    .await;
    let applied = f.read(s.id).await;
    assert_eq!(applied.config["endpoint"], s.config["endpoint"]);
    assert!(applied.config.get("health_check").is_none());
}
both_stores!(apply_probe, postgres_apply_probe, apply_new_address);

async fn patch_address(f: &Fixture) {
    let before = f.server("First", false).await;
    let prepared = at_address(&before.config, &f.other_url);
    assert_eq!(f.run("health/run-due").await["healthy_count"], 1);
    let saved = f.save(&before, prepared).await.unwrap();
    assert_eq!(saved.config["health_check"], before.config["health_check"]);
    assert!(mcp_server_health_check_is_due(&saved, Utc::now()));
    assert_eq!(f.run("health/run-due").await["healthy_count"], 1);
    assert_eq!(f.other.checks(), 1);
}
both_stores!(patch_probe, postgres_patch_probe, patch_address);

async fn first_legacy_probe(f: &Fixture, section: Value) {
    let s = f.server("Gateway", false).await;
    f.patch(
        s.id,
        "",
        json!({"transport":"http+json","config":{
            "health_check_interval_seconds":3600,"health_check":section
        }}),
    )
    .await;
    let before = f.read(s.id).await;
    assert_eq!(before.config["health_check"], section);
    assert_eq!(f.run("health/run-due").await["due_count"], 1);
    let result = f.read(s.id).await.config["health_check"].clone();
    assert!(result["last_checked_at"].is_string());
    let edited = f
        .state
        .update_mcp_server(
            &before,
            McpServerChange::Edit(UpdateMcpServerRecord {
                transport: None,
                config: None,
                tool_allowlist: Some(vec!["lookup".into()]),
            }),
        )
        .await
        .unwrap();
    assert_eq!(edited.tool_allowlist, ["lookup"]);
    assert_eq!(edited.config["health_check"], result);
}
both_stores!(
    null_section,
    postgres_null_section,
    first_legacy_probe,
    Value::Null
);
both_stores!(
    false_section,
    postgres_false_section,
    first_legacy_probe,
    json!(false)
);
both_stores!(
    array_section,
    postgres_array_section,
    first_legacy_probe,
    json!([])
);

async fn probe_during_activation(f: &Fixture, disabled: bool) {
    let server = f.server("Connector", false).await;
    let (target, issue) = if disabled {
        f.patch(server.id, "/status", json!({"status":"disabled"}))
            .await;
        (json!({"status":"active"}), "MCP server status is disabled")
    } else {
        f.patch(server.id, "", json!({"tool_allowlist":[]})).await;
        (
            json!({"tool_allowlist":["lookup"]}),
            "MCP server tool allowlist is empty",
        )
    };
    let rollout = f.request_target(server.id, target).await;
    let path = format!("{}/rollouts/{rollout}/apply", server.id);
    let applied = f
        .held(f.run(&path), async {
            let probe = f.run("health/run-due").await;
            assert_eq!(probe["unhealthy_count"], 1);
            let checked = f.read(server.id).await;
            assert_eq!(
                checked.config["health_check"]["last_issues"],
                json!([issue])
            );
        })
        .await;

    assert_eq!(applied["preflight_health"]["healthy"], true);
    let active = f.read(server.id).await;
    assert_eq!(active.status, "active");
    assert!(!active.tool_allowlist.is_empty());
    assert_eq!(active.config["health_check"], server.config["health_check"]);
    assert!(mcp_server_health_check_is_due(&active, Utc::now()));
    assert_eq!(f.run("health/run-due").await["healthy_count"], 1);
}
both_stores!(
    activate_after_probe,
    postgres_activate_after_probe,
    probe_during_activation,
    true
);
both_stores!(
    add_first_tool_after_probe,
    postgres_add_first_tool_after_probe,
    probe_during_activation,
    false
);

async fn nonempty_allowlist(f: &Fixture) {
    let s = f.server("Connector", false).await;
    // A rollout between two nonempty lists still describes the same check.
    let rollout = f.request_rollout(s.id).await;
    let mut success = Value::Null;
    f.held(
        f.run(&format!("{}/rollouts/{rollout}/apply", s.id)),
        async {
            assert_eq!(f.run("health/run-due").await["healthy_count"], 1);
            success = f.read(s.id).await.config["health_check"].clone();
        },
    )
    .await;
    let applied = f.read(s.id).await;
    assert_eq!(applied.tool_allowlist, ["lookup"]);
    assert_eq!(applied.config["health_check"], success);
    assert_eq!(success["last_healthy"], true);
    assert!(!mcp_server_health_check_is_due(&applied, Utc::now()));
}
both_stores!(
    narrow_after_probe,
    postgres_narrow_after_probe,
    nonempty_allowlist
);

async fn transport_only(f: &Fixture, reset: bool) {
    let s = f.server("Connector", false).await;
    assert_eq!(f.run("health/run-due").await["healthy_count"], 1);
    let mut config = f.read(s.id).await.config;
    assert_eq!(config["health_check"]["last_healthy"], true);
    config["health_check"]["last_checked_at"] = json!(Utc::now() - chrono::Duration::minutes(65));
    f.patch(s.id, "", json!({"config":config})).await;

    let mut latest = Value::Null;
    f.during_write(
        s.id,
        f.patch(s.id, "", json!({"transport":"http+json"})),
        async {
            if reset {
                f.patch(s.id, "", json!({"config":s.config})).await;
            } else {
                f.peer.unhealthy.store(true, Ordering::SeqCst);
                assert_eq!(f.run("health/run-due").await["unhealthy_count"], 1);
            }
            latest = f.read(s.id).await.config;
            assert_eq!(
                latest["health_check"]["last_healthy"],
                if reset { Value::Null } else { json!(false) }
            );
        },
    )
    .await;
    let saved = f.read(s.id).await;
    assert_eq!(saved.transport, "http+json");
    assert_eq!(saved.config, latest);
}
both_stores!(
    transport_after_failure,
    postgres_transport_after_failure,
    transport_only,
    false
);
both_stores!(
    transport_after_reset,
    postgres_transport_after_reset,
    transport_only,
    true
);

async fn switch_to_streamable(f: &Fixture) {
    let s = f.server("Connector", false).await;
    let endpoint = format!("{}/mcp", f.url);
    f.patch(
        s.id,
        "",
        json!({"transport":"http+json","config":{
            "endpoint":endpoint,"auth_secret_ref":"vault:missing#token"
        }}),
    )
    .await;
    let transport = json!({"transport":"streamable_http"});
    let (status, body) = send(
        &f.app,
        "PATCH",
        &format!("{}/{}", f.base(), s.id),
        transport.clone(),
        ADMIN,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body["error"].as_str().unwrap().contains("not registered"));
    assert_eq!(f.read(s.id).await.transport, "http+json");

    f.patch(s.id, "", json!({"config":{"endpoint":endpoint}}))
        .await;
    assert!(f.read(s.id).await.config.get("timeout_seconds").is_none());
    f.patch(s.id, "", transport).await;
    let switched = f.read(s.id).await;
    assert_eq!(switched.transport, "streamable_http");
    assert_eq!(switched.config["discovery_mode"], "all");
    assert_eq!(switched.config["timeout_seconds"], 15);
}
both_stores!(
    streamable_defaults,
    postgres_streamable_defaults,
    switch_to_streamable
);

async fn write_failure(f: &Fixture, expiry: bool) {
    let second = f.server("Second", false).await;
    let first = f.server("First", false).await;
    let run = if expiry {
        f.request_rollout(first.id).await;
        f.request_rollout(second.id).await;
        let pending = f.read(first.id).await;
        let mut config = pending.config.clone();
        config["pending_rollout"]["activation_window"]["activate_before"] =
            json!(Utc::now() - chrono::Duration::minutes(1));
        f.save(&pending, config).await.unwrap();
        f.during_write(first.id, f.run("rollouts/run-due"), f.remove(first.id))
            .await
    } else {
        f.held(f.run("health/run-due"), f.remove(first.id)).await
    };
    assert_eq!(run["results"][0]["server_id"], json!(first.id));
    assert_eq!(run["results"][0]["status"], "failed");
    assert_eq!(run["results"][1]["server_id"], json!(second.id));
    let stored = f.read(second.id).await;
    if expiry {
        assert_eq!(run["failed_count"], 1);
        assert_eq!(run["expired_count"], 0);
        assert_eq!(run["applied_count"], 1);
        assert_eq!(stored.tool_allowlist, ["lookup"]);
        f.no_success(first.id, "mcp.server_rollout_expired").await;
    } else {
        assert_eq!(run["unhealthy_count"], 1);
        assert_eq!(run["healthy_count"], 1);
        assert_eq!(stored.config["health_check"]["last_healthy"], true);
    }
}
both_stores!(
    missing_at_health_write,
    postgres_missing_at_health_write,
    write_failure,
    false
);
both_stores!(
    missing_at_expiry_write,
    postgres_missing_at_expiry_write,
    write_failure,
    true
);
