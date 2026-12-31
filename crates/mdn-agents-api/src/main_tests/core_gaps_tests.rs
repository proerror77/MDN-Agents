use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use super::*;
use axum::routing::post as axum_post;

/// Helper to create a minimal organization + team for core-gaps API tests.
async fn create_core_gaps_team(
    app: Router,
    state: &AppState,
    tenant_id: Option<Uuid>,
    name: &str,
    slug: &str,
) -> Team {
    let mut org_builder = Request::builder()
        .method("POST")
        .uri("/api/organizations")
        .header("content-type", "application/json")
        .header("x-mdn-agents-roles", "admin");
    if let Some(tid) = tenant_id {
        org_builder = org_builder.header("x-mdn-agents-tenant-id", tid.to_string());
    }
    let org: Organization = request_json(
        app.clone(),
        org_builder
            .body(Body::from(
                json!({
                    "name": format!("{name} Org"),
                    "slug": format!("{slug}-org-{}", Uuid::new_v4().simple())
                })
                .to_string(),
            ))
            .expect("org req"),
    )
    .await;

    let mut team_builder = Request::builder()
        .method("POST")
        .uri(format!("/api/organizations/{}/teams", org.id))
        .header("content-type", "application/json")
        .header("x-mdn-agents-roles", "admin");
    if let Some(tid) = tenant_id {
        team_builder = team_builder.header("x-mdn-agents-tenant-id", tid.to_string());
    }
    let team: Team = request_json(
        app,
        team_builder
            .body(Body::from(
                json!({
                    "name": name,
                    "slug": format!("{slug}-team-{}", Uuid::new_v4().simple())
                })
                .to_string(),
            ))
            .expect("team req"),
    )
    .await;

    if let Some(tid) = tenant_id {
        let mut s = state.clone();
        s.tenant_id = tid;
        crate::scope_request_tenant_id(tid, async {
            s.create_provider_access(
                team.id,
                CreateProviderAccess {
                    provider_name: "mock".to_string(),
                    model_allowlist: vec!["mock-1".to_string()],
                },
            )
            .await
        })
        .await
        .expect("grant mock provider access");
    } else {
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
    }
    team
}

// ============================================================================
// Deliverable #2: Shared Cross-Repo FDE Mode & Evolve Provenance Contract
// ============================================================================

#[test]
fn the_built_in_tools_contract_names_the_tools_of_this_server() {
    const CONTRACT_JSON: &str =
        include_str!("../../../../contracts/agent-tools/mdn-built-in-tools-v1.json");
    let contract: Value = serde_json::from_str(CONTRACT_JSON).expect("built-in tools contract");
    let names: BTreeSet<String> = tool_descriptors()
        .into_iter()
        .map(|descriptor| descriptor.name.to_string())
        .chain(default_provider_tool_names())
        .collect();
    assert_eq!(contract["tools"], json!(names));
}

#[test]
fn fde_modes_contract_registry_matches_rust_implementation() {
    const CONTRACT_JSON: &str =
        include_str!("../../../../contracts/fde-modes/mdn-fde-modes-v1.json");
    let contract: Value = serde_json::from_str(CONTRACT_JSON).expect("parse mdn-fde-modes-v1.json");

    assert_eq!(contract["contract"], json!("mdn-fde-modes-v1"));
    assert_eq!(
        contract["registry_version"],
        json!(FDE_MODES_REGISTRY_VERSION)
    );
    assert_eq!(contract["digest_contract"], json!("mdn-jcs-v1"));
    assert_eq!(contract["default_mode"], json!("exploration"));
    assert_eq!(contract["agent_profile"], json!(FOUNDRY_FDE_AGENT_PROFILE));

    let contract_mode_ids: Vec<&str> = contract["canonical_mode_ids"]
        .as_array()
        .expect("canonical_mode_ids array")
        .iter()
        .map(|v| v.as_str().expect("mode id string"))
        .collect();
    assert!(
        contract_mode_ids.contains(&"evolve"),
        "shared contract must include canonical evolve mode"
    );
    for rust_mode_id in CANONICAL_FDE_MODE_IDS {
        assert!(
            contract_mode_ids.contains(rust_mode_id),
            "Rust FDE mode '{rust_mode_id}' missing from mdn-fde-modes-v1.json"
        );
    }
    for contract_mode_id in &contract_mode_ids {
        assert!(
            CANONICAL_FDE_MODE_IDS.contains(contract_mode_id),
            "contract mode '{contract_mode_id}' drifted from fde_modes.rs"
        );
    }

    let contract_artifact_kinds: Vec<&str> = contract["canonical_artifact_kinds"]
        .as_array()
        .expect("canonical_artifact_kinds array")
        .iter()
        .map(|v| v.as_str().expect("artifact kind string"))
        .collect();
    assert!(
        contract_artifact_kinds.contains(&"workflow_revision"),
        "shared contract must include canonical workflow_revision artifact kind"
    );
    for rust_kind in CANONICAL_FDE_ARTIFACT_KINDS {
        assert!(
            contract_artifact_kinds.contains(rust_kind),
            "Rust artifact kind '{rust_kind}' missing from mdn-fde-modes-v1.json"
        );
    }
    for contract_kind in &contract_artifact_kinds {
        assert!(
            CANONICAL_FDE_ARTIFACT_KINDS.contains(contract_kind),
            "contract artifact kind '{contract_kind}' drifted from fde_modes.rs"
        );
    }

    let contract_verif: Vec<&str> = contract["canonical_verification_statuses"]
        .as_array()
        .expect("canonical_verification_statuses array")
        .iter()
        .map(|v| v.as_str().expect("verification status string"))
        .collect();
    assert_eq!(contract_verif, CANONICAL_VERIFICATION_STATUSES);

    // Every mode currently in Rust `canonical_fde_modes()` must match the contract entry 1:1.
    let contract_modes = contract["modes"].as_array().expect("modes array");
    assert_eq!(contract_modes.len(), contract_mode_ids.len());
    for rust_mode in canonical_fde_modes() {
        let entry = contract_modes
            .iter()
            .find(|m| m["id"].as_str() == Some(rust_mode.id.as_str()))
            .unwrap_or_else(|| panic!("missing contract mode entry for {}", rust_mode.id));
        assert_eq!(entry["label"], json!(rust_mode.label));
        assert_eq!(entry["status"], json!(rust_mode.status));
        assert_eq!(
            entry["default_artifact_kind"],
            json!(rust_mode.default_artifact_kind)
        );
        assert_eq!(
            entry["allowed_artifact_kinds"],
            json!(rust_mode.allowed_artifact_kinds)
        );
        assert_eq!(entry["sandbox_only"], json!(rust_mode.sandbox_only));
        assert_eq!(
            entry["allowed_tool_scopes"],
            json!(rust_mode.allowed_tool_scopes)
        );
        assert_eq!(
            entry["safety_boundaries"]["mutates_production"],
            json!(rust_mode.safety_boundaries.mutates_production)
        );
        assert_eq!(
            entry["safety_boundaries"]["branch_or_draft_only"],
            json!(rust_mode.safety_boundaries.branch_or_draft_only)
        );
        assert_eq!(
            entry["safety_boundaries"]["requires_four_eyes_approval"],
            json!(rust_mode.safety_boundaries.requires_four_eyes_approval)
        );
        assert_eq!(
            entry["safety_boundaries"]["allow_auto_apply"],
            json!(rust_mode.safety_boundaries.allow_auto_apply)
        );
    }

    // Verify `evolve` mode entry and `workflow_revision` artifact schema invariants.
    let evolve_entry = contract_modes
        .iter()
        .find(|m| m["id"] == "evolve")
        .expect("evolve mode entry");
    assert_eq!(evolve_entry["default_artifact_kind"], "workflow_revision");
    assert_eq!(
        evolve_entry["safety_boundaries"]["mutates_production"],
        false
    );
    assert_eq!(
        evolve_entry["safety_boundaries"]["requires_four_eyes_approval"],
        true
    );
    assert_eq!(evolve_entry["safety_boundaries"]["allow_auto_apply"], false);

    let wf_rev_schema = &contract["artifact_schemas"]["workflow_revision"];
    assert_eq!(wf_rev_schema["kind"], "workflow_revision");
    assert_eq!(wf_rev_schema["digest_contract"], "mdn-jcs-v1");
    assert_eq!(wf_rev_schema["stale_base_failure_reason"], "stale_base");
}

#[test]
fn evolve_provenance_contract_vectors_match_rust_validator() {
    const CONTRACT_JSON: &str =
        include_str!("../../../../contracts/fde-modes/mdn-fde-modes-v1.json");
    let contract: Value = serde_json::from_str(CONTRACT_JSON).expect("parse mdn-fde-modes-v1.json");
    let prov = &contract["evolve_provenance"];
    assert_eq!(prov["contract"], "mdn-evolve-provenance-v1");
    assert_eq!(prov["deny_unknown_fields"], true);
    assert_eq!(
        prov["canonical_keys"],
        json!([
            "candidate_digest",
            "proposal_id",
            "eval_run_id",
            "holdout_eval_run_id",
            "agent_version_id",
            "delivery_mode"
        ])
    );

    for case in prov["conformance_vectors"]["valid"]
        .as_array()
        .expect("valid vectors")
    {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let parsed: ApolloEvolveProvenance = serde_json::from_value(case["value"].clone())
            .unwrap_or_else(|err| panic!("valid vector '{name}' failed deserialize: {err}"));
        parsed
            .validate_and_normalize()
            .unwrap_or_else(|err| panic!("valid vector '{name}' failed validate: {}", err.message));
    }

    for case in prov["conformance_vectors"]["invalid"]
        .as_array()
        .expect("invalid vectors")
    {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let res = serde_json::from_value::<ApolloEvolveProvenance>(case["value"].clone())
            .map_err(|e| e.to_string())
            .and_then(|p| p.validate_and_normalize().map_err(|e| e.message));
        assert!(
            res.is_err(),
            "invalid vector '{name}' must be rejected by ApolloEvolveProvenance"
        );
    }
}

// ============================================================================
// Deliverable #3: Issue #39 Ontology-read-before-Action Runtime Guard
// ============================================================================

#[derive(Default)]
struct GuardMockFoundryState {
    read_calls: AtomicUsize,
    write_calls: AtomicUsize,
}

async fn spawn_guard_mock_foundry_mcp() -> (
    SocketAddr,
    Arc<GuardMockFoundryState>,
    tokio::task::JoinHandle<()>,
) {
    let mock_state = Arc::new(GuardMockFoundryState::default());
    let shared = mock_state.clone();
    let router = Router::new().route(
        "/mcp",
        axum_post(move |Json(body): Json<Value>| {
            let shared = shared.clone();
            async move {
                let id = body.get("id").cloned().unwrap_or(json!(1));
                let method = body
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let response = match method {
                    "initialize" => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": "2025-06-18",
                            "capabilities": { "tools": {} },
                            "serverInfo": { "name": "guard-mock-foundry", "version": "1.0.0" }
                        }
                    }),
                    "notifications/initialized" => json!({ "jsonrpc": "2.0", "result": {} }),
                    "tools/call" => {
                        let tool_name = body["params"]["name"].as_str().unwrap_or_default();
                        let args = body["params"]["arguments"].clone();
                        match tool_name {
                            "query_ontology" | "execute_ontology" => {
                                shared.read_calls.fetch_add(1, Ordering::SeqCst);
                                if args.get("return_empty").and_then(Value::as_bool) == Some(true) {
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "structuredContent": {
                                                "ontology": "OperationForge",
                                                "items": []
                                            }
                                        }
                                    })
                                } else if args.get("return_is_error").and_then(Value::as_bool)
                                    == Some(true)
                                {
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "isError": true,
                                            "content": [{ "type": "text", "text": "upstream query error for opp-999" }]
                                        }
                                    })
                                } else if args.get("omit_ontology").and_then(Value::as_bool)
                                    == Some(true)
                                {
                                    let target_id = args
                                        .get("where")
                                        .and_then(|w| w.get("id"))
                                        .and_then(Value::as_str)
                                        .unwrap_or("opp-unpinned");
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "structuredContent": {
                                                "items": [{
                                                    "ref": { "type": "Opportunity", "id": target_id },
                                                    "revision": 1
                                                }]
                                            }
                                        }
                                    })
                                } else {
                                    let target_id = args
                                        .get("where")
                                        .and_then(|w| w.get("id"))
                                        .and_then(Value::as_str)
                                        .or_else(|| args.get("objectId").and_then(Value::as_str))
                                        .unwrap_or("opp-101");
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{
                                                "type": "text",
                                                "text": serde_json::to_string(&json!({
                                                    "ontology": "OperationForge",
                                                    "items": [{
                                                        "ref": { "type": "Opportunity", "id": target_id },
                                                        "revision": 1,
                                                        "properties": { "name": format!("Opp {target_id}"), "stage": "lead" }
                                                    }]
                                                })).unwrap()
                                            }],
                                            "structuredContent": {
                                                "ontology": "OperationForge",
                                                "items": [{
                                                    "ref": { "type": "Opportunity", "id": target_id },
                                                    "revision": 1
                                                }]
                                            }
                                        }
                                    })
                                }
                            }
                            "apply_ontology_action" | "complete_with_action" => {
                                shared.write_calls.fetch_add(1, Ordering::SeqCst);
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "structuredContent": {
                                            "applied": true,
                                            "ontology": "OperationForge",
                                            "action": args.get("action").cloned().unwrap_or(json!("AdvanceStage")),
                                            "requestId": args.get("requestId").cloned().unwrap_or(json!("req"))
                                        }
                                    }
                                })
                            }
                            other => json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": { "code": -32601, "message": format!("unknown tool {other}") }
                            }),
                        }
                    }
                    _ => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                };
                (
                    [(
                        header::HeaderName::from_static("mcp-session-id"),
                        header::HeaderValue::from_static("guard-mock-session-1"),
                    )],
                    Json(response),
                )
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind guard mock foundry");
    let addr = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (addr, mock_state, handle)
}

#[tokio::test]
async fn ontology_read_before_action_guard_enforces_provenance_freshness_target_and_overrides() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_loopback = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _max_age = EnvVarGuard::set("MDN_AGENTS_ONTOLOGY_READ_MAX_AGE_SECS", "300");

    let (foundry_addr, mock_foundry, foundry_handle) = spawn_guard_mock_foundry_mcp().await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let team = create_core_gaps_team(app.clone(), &state, None, "Guard Team", "guard-team").await;
    let mcp_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "foundry-guard-crm",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "timeout_seconds": 10,
                    "discovery_mode": "all",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": [
                    "query_ontology",
                    "execute_ontology",
                    "apply_ontology_action",
                    "complete_with_action"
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
                "name": "Ontology Guard Agent",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Always read ontology before acting",
                "tools": ["mcp.call"],
                "mcp_server_ids": [mcp_server.id],
                "semantic_scopes": { "domain_scope": "crm" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let session_a: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({ "agent_id": agent.id, "title": "Guard Session A" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let session_b: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({ "agent_id": agent.id, "title": "Guard Session B" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Skip-read on `apply_ontology_action` (even with untrusted caller override flag in args) -> 403 BLOCKED!
    let (skip_st, skip_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-skip-1",
                        "allow_ontology_write_without_prior_read": true,
                        "input": { "opportunityId": "opp-101", "stage": "qualified" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(skip_st, StatusCode::FORBIDDEN, "{skip_body}");
    assert!(
        skip_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("ontology.read_before_action_blocked"),
        "expected ontology.read_before_action_blocked: {skip_body}"
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 0);

    // Verify audit event + session event `ontology.read_before_action_blocked` were persisted.
    let audit_logs = state
        .list_audit_logs(Some(session_a.id))
        .await
        .expect("audit logs");
    assert!(
        audit_logs
            .iter()
            .any(|log| log.action == "ontology.read_before_action_blocked"),
        "expected ontology.read_before_action_blocked audit log"
    );
    let session_events = state.list_events(session_a.id).await.expect("events");
    assert!(
        session_events
            .iter()
            .any(|ev| ev.event_type == "ontology.read_before_action_blocked"),
        "expected ontology.read_before_action_blocked session event"
    );

    // 2. Skip-read on `complete_with_action` -> 403 BLOCKED!
    let (skip_cwa_st, skip_cwa_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "complete_with_action",
                    "args": {
                        "action": "CloseFollowUp",
                        "requestId": "req-cwa-skip",
                        "input": { "opportunity": { "type": "Opportunity", "id": "opp-101" } }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(skip_cwa_st, StatusCode::FORBIDDEN, "{skip_cwa_body}");
    assert!(
        skip_cwa_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("ontology.read_before_action_blocked")
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 0);

    // 3. Perform fresh `query_ontology` for `opp-101` in Session A.
    let (read_st, read_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "query_ontology",
                    "args": { "type": "Opportunity", "where": { "id": "opp-101" } }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(read_st, StatusCode::OK, "{read_body}");
    assert_eq!(mock_foundry.read_calls.load(Ordering::SeqCst), 1);

    // 4. Target mismatch in Session A (`opp-999` was never read!) -> 403 BLOCKED!
    let (mismatch_st, mismatch_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-mismatch",
                        "input": { "opportunityId": "opp-999", "stage": "qualified" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(mismatch_st, StatusCode::FORBIDDEN, "{mismatch_body}");
    assert!(
        mismatch_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("ontology_read_target_mismatch"),
        "expected target mismatch blocker: {mismatch_body}"
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 0);

    // 4b. Partial multi-object coverage (`opp-101` read + `opp-999` unread) -> 403 BLOCKED (.all required)!
    let (partial_st, partial_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "LinkOpportunities",
                        "requestId": "req-partial-multi",
                        "input": {
                            "primaryOpportunityId": "opp-101",
                            "secondaryOpportunityId": "opp-999"
                        }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(partial_st, StatusCode::FORBIDDEN, "{partial_body}");
    assert!(
        partial_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("ontology_read_target_mismatch"),
        "expected partial multi-object target mismatch blocker: {partial_body}"
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 0);

    // 4c. Empty (`items: []`) or `isError: true` query_ontology mentioning `opp-999` in args
    //     MUST NOT unlock write access to `opp-999`!
    let (empty_read_st, empty_read_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "query_ontology",
                    "args": {
                        "type": "Opportunity",
                        "where": { "id": "opp-999" },
                        "return_empty": true
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(empty_read_st, StatusCode::OK, "{empty_read_body}");

    let (err_read_st, err_read_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "query_ontology",
                    "args": {
                        "type": "Opportunity",
                        "where": { "id": "opp-999" },
                        "return_is_error": true
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(err_read_st, StatusCode::BAD_REQUEST, "{err_read_body}");

    let (empty_write_st, empty_write_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-after-empty-read",
                        "input": { "opportunityId": "opp-999", "stage": "qualified" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(empty_write_st, StatusCode::FORBIDDEN, "{empty_write_body}");
    assert!(
        empty_write_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("ontology_read_result_empty"),
        "expected ontology_read_result_empty blocker: {empty_write_body}"
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 0);

    // 4d. Unpinned multi-ontology server: a read lacking ontology provenance MUST fail closed
    //     when the write targets a specific ontology (`_ontology: "OntologyB"`).
    let unpinned_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "foundry-unpinned-multi",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "timeout_seconds": 10,
                    "discovery_mode": "all"
                },
                "tool_allowlist": [
                    "query_ontology",
                    "execute_ontology",
                    "apply_ontology_action",
                    "complete_with_action"
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let unpinned_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Unpinned Guard Agent",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Test unpinned multi-ontology isolation",
                "tools": ["mcp.call"],
                "mcp_server_ids": [unpinned_server.id]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let unpinned_session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({ "agent_id": unpinned_agent.id, "title": "Unpinned Session" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (ur_st, ur_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": unpinned_session.id,
                "args": {
                    "server": "foundry-unpinned-multi",
                    "tool": "query_ontology",
                    "args": { "where": { "id": "opp-unpinned" }, "omit_ontology": true }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ur_st, StatusCode::OK, "{ur_body}");
    let (uw_st, uw_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": unpinned_session.id,
                "args": {
                    "server": "foundry-unpinned-multi",
                    "tool": "apply_ontology_action",
                    "args": {
                        "_ontology": "OntologyB",
                        "action": "AdvanceStage",
                        "requestId": "req-unpinned-b",
                        "input": {
                            "opportunityId": "opp-unpinned",
                            "scenarioId": "scn-ignored",
                            "workflowId": "wf-ignored",
                            "actionId": "act-ignored"
                        }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(uw_st, StatusCode::FORBIDDEN, "{uw_body}");
    assert!(
        uw_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("ontology_read_ontology_mismatch"),
        "expected unpinned multi-ontology mismatch blocker: {uw_body}"
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 0);

    // 5. Cross-session forgery: Session B tries to ride on Session A's read of `opp-101` -> 403 BLOCKED!
    let (cross_st, cross_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_b.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-cross-sess",
                        "input": { "opportunityId": "opp-101", "stage": "qualified" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cross_st, StatusCode::FORBIDDEN, "{cross_body}");
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 0);

    // 6. Matching `opp-101` in Session A PASSES and reaches Foundry!
    let (ok_st, ok_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_a.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-allowed-1",
                        "input": { "opportunityId": "opp-101", "stage": "qualified" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ok_st, StatusCode::OK, "{ok_body}");
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 1);

    // 7. Fresh `execute_ontology` on unpinned server allows `complete_with_action` on `opp-202`!
    //    (Note: `execute_ontology` is intentionally disallowed on `pinned_ontology` servers by
    //    `mcp_gateway.rs` because it does not accept wire-level `_ontology` enforcement.)
    let (exec_read_st, exec_read_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": unpinned_session.id,
                "args": {
                    "server": "foundry-unpinned-multi",
                    "tool": "execute_ontology",
                    "args": { "objectId": "opp-202" }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(exec_read_st, StatusCode::OK, "{exec_read_body}");
    let (cwa_ok_st, cwa_ok_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": unpinned_session.id,
                "args": {
                    "server": "foundry-unpinned-multi",
                    "tool": "complete_with_action",
                    "args": {
                        "_ontology": "OperationForge",
                        "action": "CloseFollowUp",
                        "requestId": "req-cwa-ok",
                        "input": { "opportunity": { "type": "Opportunity", "id": "opp-202" } }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cwa_ok_st, StatusCode::OK, "{cwa_ok_body}");
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 2);

    // 8. Stale read check: age `unpinned_session`'s `execute_ontology` read beyond max_age_secs -> 403 `ontology_read_stale`!
    if let StoreBackend::Memory(inner) = &state.store {
        let mut guard = inner.write().await;
        let stale_ts = Utc::now() - ChronoDuration::seconds(600);
        for tc in guard.tool_calls.values_mut() {
            if tc.session_id == unpinned_session.id && tc.args["tool"] == "execute_ontology" {
                tc.created_at = stale_ts;
                tc.completed_at = Some(stale_ts);
            }
        }
    }
    let (stale_st, stale_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": unpinned_session.id,
                "args": {
                    "server": "foundry-unpinned-multi",
                    "tool": "complete_with_action",
                    "args": {
                        "_ontology": "OperationForge",
                        "action": "CloseFollowUp",
                        "requestId": "req-cwa-stale",
                        "input": { "opportunity": { "type": "Opportunity", "id": "opp-202" } }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(stale_st, StatusCode::FORBIDDEN, "{stale_body}");
    assert!(
        stale_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("ontology_read_stale"),
        "expected ontology_read_stale blocker: {stale_body}"
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 2);

    // 9. Fresh ContextPacket covering OperationForge + opp-303 allows write; expired valid_until blocks!
    let session_c: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({ "agent_id": agent.id, "title": "Guard Session C (ContextPacket)" }),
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
                "display_name": "OperationForge Opportunities",
                "owner_type": "team",
                "owner_id": team.id,
                "metadata": { "mcp_server_id": mcp_server.id }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let sem_obj: SemanticObject = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/semantic-objects",
            json!({
                "source_id": source.id,
                "object_type": "business_object",
                "object_key": "Opportunity:opp-303",
                "title": "Acme Deal opp-303",
                "summary": "Live opportunity from OperationForge",
                "source_uri": "mcp://mdn-foundry/OperationForge/Opportunity/opp-303",
                "semantic_scopes": { "domain_scope": "crm" },
                "provenance": {
                    "projection": "mdn_foundry_ontology",
                    "ontology": "OperationForge",
                    "object_id": "opp-303",
                    "valid_until": (Utc::now() + ChronoDuration::seconds(600)).to_rfc3339()
                },
                "trust_level": "system_verified",
                "freshness": "current"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (pkt_st, _pkt_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/sessions/{}/context-packet", session_c.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(pkt_st, StatusCode::OK);

    let (pkt_ok_st, pkt_ok_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_c.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-pkt-ok",
                        "input": { "opportunityId": "opp-303", "stage": "proposal" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(pkt_ok_st, StatusCode::OK, "{pkt_ok_body}");
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 3);

    // 9a. Age ContextPacket `created_at` past freshness window (while semantic object stays
    //     fresh) -> HTTP execution reaches ontology_read_guard and fails closed with
    //     `context_packet_stale`!
    let mut original_pkt_created_at = None;
    if let StoreBackend::Memory(inner) = &state.store {
        let mut guard = inner.write().await;
        for pkt in guard
            .context_packets
            .values_mut()
            .filter(|pkt| pkt.session_id == session_c.id)
        {
            original_pkt_created_at = Some(pkt.created_at);
            pkt.created_at = Utc::now() - ChronoDuration::seconds(3600);
        }
    }
    let (pkt_aged_st, pkt_aged_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_c.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-pkt-aged",
                        "input": { "opportunityId": "opp-303", "stage": "proposal" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(pkt_aged_st, StatusCode::FORBIDDEN, "{pkt_aged_body}");
    assert!(
        pkt_aged_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("context_packet_stale"),
        "expected context_packet_stale for aged ContextPacket: {pkt_aged_body}"
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 3);

    // 9b. Restore ContextPacket `created_at` and expire semantic object `valid_until`:
    //     HTTP layer fails closed via semantic-context gate (`freshness_ttl_expired`), AND
    //     direct `ontology_read_guard` evaluation independently rejects with `context_packet_stale`.
    if let StoreBackend::Memory(inner) = &state.store {
        let mut guard = inner.write().await;
        if let Some(created_at) = original_pkt_created_at {
            for pkt in guard
                .context_packets
                .values_mut()
                .filter(|pkt| pkt.session_id == session_c.id)
            {
                pkt.created_at = created_at;
            }
        }
        if let Some(obj) = guard.semantic_objects.get_mut(&sem_obj.id) {
            obj.provenance["valid_until"] =
                json!((Utc::now() - ChronoDuration::seconds(10)).to_rfc3339());
        }
    }
    let (pkt_stale_st, pkt_stale_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_c.id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-pkt-stale",
                        "input": { "opportunityId": "opp-303", "stage": "proposal" }
                    }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(pkt_stale_st, StatusCode::FORBIDDEN, "{pkt_stale_body}");
    assert!(
        pkt_stale_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("freshness_ttl_expired"),
        "expected freshness_ttl_expired at HTTP semantic-context gate: {pkt_stale_body}"
    );
    let direct_stale_receipt =
        crate::ontology_read_guard::evaluate_ontology_read_before_action_guard(
            &state,
            session_c.id,
            &agent,
            None,
            None,
            None,
            Some(&mcp_server),
            &McpCallRequest {
                server: "foundry-guard-crm".to_string(),
                tool: "apply_ontology_action".to_string(),
                args: json!({
                    "action": "AdvanceStage",
                    "requestId": "req-pkt-stale-direct",
                    "input": { "opportunityId": "opp-303", "stage": "proposal" }
                }),
                ..Default::default()
            },
        )
        .await
        .expect("direct ontology read guard eval")
        .expect("write action must produce guard receipt");
    assert!(
        direct_stale_receipt.is_blocked(),
        "expected expired valid_until to block in ontology_read_guard: {direct_stale_receipt:?}"
    );
    assert!(
        direct_stale_receipt
            .blocker_codes
            .iter()
            .any(|code| code == "context_packet_stale"),
        "expected context_packet_stale blocker code: {direct_stale_receipt:?}"
    );
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 3);

    // 10. Server-governed emergency override on active TaskGrant passes with audit trail,
    //     while a revoked TaskGrant STILL fails closed!
    let wf_def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Emergency Override Workflow",
                "entrypoint": format!("emergency-override-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": { "read": [], "write": [], "external_write": ["mcp.call"] },
                        "connector_scope": {
                            "mode": "commit_write",
                            "allowed_connector_ids": ["foundry-guard-crm"],
                            "allowed_tool_names": ["apply_ontology_action"],
                            "tenant_scope": {},
                            "side_effect_classes": ["account_mutation"]
                        },
                        "approval_policy": {
                            "emergency_ontology_read_override": {
                                "enabled": true,
                                "reason": "incident-123 approved emergency recovery"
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
    let _: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/memberships", team.organization_id),
            json!({
                "user_id": "requester-alice",
                "role": "operator",
                "team_id": team.id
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
    let grant_id = wf_run.root_task_grant_id.expect("root grant");

    let (ovr_st, ovr_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": wf_run.primary_session_id,
                "task_grant_id": grant_id,
                "args": {
                    "server": "foundry-guard-crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-emergency-1",
                        "input": { "opportunityId": "opp-emergency", "stage": "closed" }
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
    assert_eq!(ovr_st, StatusCode::OK, "{ovr_body}");
    assert_eq!(ovr_body["status"], "approval_required");

    // Approve and verify execution succeeds + emits `ontology.read_before_action_overridden` audit log.
    let approval_id =
        Uuid::parse_str(ovr_body["approval_id"].as_str().expect("approval_id")).unwrap();
    let (appr_st, appr_body) = request_value(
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
    assert_eq!(appr_st, StatusCode::OK, "{appr_body}");
    assert_eq!(mock_foundry.write_calls.load(Ordering::SeqCst), 4);
    let wf_audits = state
        .list_audit_logs(Some(wf_run.primary_session_id))
        .await
        .expect("wf audits");
    assert!(
        wf_audits
            .iter()
            .any(|log| log.action == "ontology.read_before_action_overridden"),
        "expected ontology.read_before_action_overridden audit log"
    );

    // Revoke the TaskGrant -> direct guard evaluation MUST fail closed even with emergency override!
    if let StoreBackend::Memory(inner) = &state.store {
        let mut guard = inner.write().await;
        guard.task_grants.get_mut(&grant_id).unwrap().status = "revoked".to_string();
    }
    let revoked_grant = state.get_task_grant(grant_id).await.unwrap();
    let revoked_receipt = crate::ontology_read_guard::evaluate_ontology_read_before_action_guard(
        &state,
        wf_run.primary_session_id,
        &agent,
        None,
        Some(&revoked_grant),
        None,
        Some(&mcp_server),
        &McpCallRequest {
            server: "foundry-guard-crm".to_string(),
            tool: "apply_ontology_action".to_string(),
            args: json!({ "action": "AdvanceStage", "input": { "opportunityId": "opp-emergency" } }),
            ..McpCallRequest::default()
        },
    )
    .await
    .expect("evaluate revoked grant")
    .expect("receipt");
    assert!(revoked_receipt.is_blocked());
    assert!(
        revoked_receipt
            .blocker_codes
            .contains(&"task_grant_inactive".to_string())
    );

    foundry_handle.abort();
}

// ============================================================================
// Issue #199: Tool rules and server bindings of an agent apply to MCP tool calls
// ============================================================================

async fn create_crm_mcp_server(
    app: &Router,
    team_id: Uuid,
    name: &str,
    foundry_addr: SocketAddr,
) -> McpServerRecord {
    request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{team_id}/mcp-servers"),
            json!({
                "name": name,
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "timeout_seconds": 10,
                    "discovery_mode": "all",
                    "pinned_ontology": "OperationForge"
                },
                "tool_allowlist": ["query_ontology", "apply_ontology_action"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await
}

/// Starts a session, without an MCP server, of a new agent that can use `mcp.call`.
async fn create_mcp_session(
    app: &Router,
    team_id: Uuid,
    tool_policy: Value,
    mcp_server_ids: &[Uuid],
) -> Uuid {
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "CRM agent",
                "team_id": team_id,
                "provider": "mock",
                "model": "mock-1",
                "tools": ["mcp.call"],
                "tool_policy": tool_policy,
                "mcp_server_ids": mcp_server_ids,
                "semantic_scopes": { "domain_scope": "crm" }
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
            json!({ "agent_id": agent.id, "title": "CRM session" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    session.id
}

async fn call_crm_tool(
    app: &Router,
    session_id: Uuid,
    server: &str,
    tool: &str,
) -> (StatusCode, Value) {
    let args = match tool {
        "query_ontology" => json!({ "type": "Opportunity", "where": { "id": "opp-101" } }),
        _ => json!({
            "action": "AdvanceStage",
            "requestId": format!("req-{session_id}"),
            "input": { "opportunityId": "opp-101", "stage": "qualified" }
        }),
    };
    request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session_id,
                "args": { "server": server, "tool": tool, "args": args }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await
}

#[tokio::test]
async fn blocked_and_allowed_tools_apply_to_the_mcp_tool_that_an_agent_calls() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_loopback = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let (foundry_addr, foundry, foundry_handle) = spawn_guard_mock_foundry_mcp().await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let team = create_core_gaps_team(app.clone(), &state, None, "Rule Team", "rule-team").await;
    create_crm_mcp_server(&app, team.id, "crm", foundry_addr).await;

    for denying_policy in [
        json!({ "blocked_tools": ["apply_ontology_action"] }),
        json!({ "allowed_tools": ["mcp.call", "query_ontology"] }),
    ] {
        let session_id = create_mcp_session(&app, team.id, denying_policy.clone(), &[]).await;
        let (status, body) = call_crm_tool(&app, session_id, "crm", "query_ontology").await;
        assert_eq!(status, StatusCode::OK, "{denying_policy}: {body}");
        let (status, body) = call_crm_tool(&app, session_id, "crm", "apply_ontology_action").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{denying_policy}: {body}");
        let error = body["error"].as_str().unwrap_or_default();
        assert!(error.contains("apply_ontology_action"), "{error}");
    }
    assert_eq!(foundry.write_calls.load(Ordering::SeqCst), 0);

    // A list of built-in names keeps every tool of the server available.
    let session_id = create_mcp_session(
        &app,
        team.id,
        json!({ "allowed_tools": ["mcp.call", "complete_task"] }),
        &[],
    )
    .await;
    let (status, body) = call_crm_tool(&app, session_id, "crm", "query_ontology").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = call_crm_tool(&app, session_id, "crm", "apply_ontology_action").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(foundry.write_calls.load(Ordering::SeqCst), 1);

    // The tenant list wins over an agent that would allow the tool.
    let mut tenant_policy = serde_json::to_value(PolicyConfig::default()).expect("policy json");
    tenant_policy["blocked_tools"]
        .as_array_mut()
        .expect("blocked tools")
        .push(json!("apply_ontology_action"));
    state
        .activate_runtime_policy(
            Uuid::new_v4(),
            serde_json::from_value(tenant_policy).expect("tenant policy"),
            100,
        )
        .await;
    let (status, body) = call_crm_tool(&app, session_id, "crm", "apply_ontology_action").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(foundry.write_calls.load(Ordering::SeqCst), 1);

    foundry_handle.abort();
}

#[tokio::test]
async fn an_mcp_tool_with_an_approval_rule_runs_once_after_approval() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_loopback = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let (foundry_addr, foundry, foundry_handle) = spawn_guard_mock_foundry_mcp().await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let team =
        create_core_gaps_team(app.clone(), &state, None, "Approval Team", "approval-team").await;
    create_crm_mcp_server(&app, team.id, "crm", foundry_addr).await;

    for (rule, risk_level) in [
        (json!("apply_ontology_action"), "high"),
        (
            json!({ "tool": "apply_ontology_action", "risk": "medium" }),
            "medium",
        ),
    ] {
        let writes_before = foundry.write_calls.load(Ordering::SeqCst);
        let session_id =
            create_mcp_session(&app, team.id, json!({ "approval_required": [rule] }), &[]).await;
        let (status, body) = call_crm_tool(&app, session_id, "crm", "query_ontology").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_ne!(body["status"], "approval_required", "{body}");

        let (status, body) = call_crm_tool(&app, session_id, "crm", "apply_ontology_action").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "approval_required", "{body}");
        assert_eq!(foundry.write_calls.load(Ordering::SeqCst), writes_before);
        let approval_id =
            Uuid::parse_str(body["approval_id"].as_str().expect("approval id")).expect("uuid");
        let approval = state.get_approval(approval_id).await.expect("approval");
        assert_eq!(approval.risk_level, risk_level);
        // The rule sets the risk of the approval only. The semantic context gate still ran.
        let waiting_call = state
            .get_tool_call(approval.tool_call_id.expect("tool call id"))
            .await
            .expect("waiting tool call");
        assert_eq!(
            waiting_call.policy_decision["semantic_context_gate"]["risk_level"], "high",
            "{}",
            waiting_call.policy_decision
        );

        let approve = || {
            Request::builder()
                .method("POST")
                .uri(format!("/api/approvals/{approval_id}/approve"))
                .header("x-mdn-agents-roles", "admin")
                .header("x-mdn-agents-subject", "approver-bob")
                .body(Body::empty())
                .expect("approve request")
        };
        let (status, body) = request_value(app.clone(), approve()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            foundry.write_calls.load(Ordering::SeqCst),
            writes_before + 1
        );
        let completed = state
            .get_tool_call(waiting_call.id)
            .await
            .expect("completed tool call");
        assert_eq!(completed.status, "completed", "{:?}", completed.error);

        let _ = request_value(app.clone(), approve()).await;
        assert_eq!(
            foundry.write_calls.load(Ordering::SeqCst),
            writes_before + 1
        );
    }

    foundry_handle.abort();
}

#[tokio::test]
async fn an_approval_does_not_run_an_mcp_tool_that_a_rule_blocks() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_loopback = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let (foundry_addr, foundry, foundry_handle) = spawn_guard_mock_foundry_mcp().await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let team = create_core_gaps_team(app.clone(), &state, None, "Modify Team", "modify-team").await;
    create_crm_mcp_server(&app, team.id, "crm", foundry_addr).await;
    let session_id = create_mcp_session(
        &app,
        team.id,
        json!({
            "approval_required": ["query_ontology"],
            "blocked_tools": ["apply_ontology_action"]
        }),
        &[],
    )
    .await;

    let (status, body) = call_crm_tool(&app, session_id, "crm", "query_ontology").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "approval_required", "{body}");
    let approval_id = body["approval_id"].as_str().expect("approval id");

    // The approver replaces the waiting call with a call of the blocked tool.
    for (path, body) in [
        (
            "modify",
            json!({
                "args": {
                    "server": "crm",
                    "tool": "apply_ontology_action",
                    "args": {
                        "action": "AdvanceStage",
                        "requestId": "req-modified",
                        "input": { "opportunityId": "opp-101", "stage": "qualified" }
                    }
                }
            }),
        ),
        ("approve", json!({})),
    ] {
        let _ = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/approvals/{approval_id}/{path}"),
                body,
                &[
                    ("x-mdn-agents-roles", "admin"),
                    ("x-mdn-agents-subject", "approver-bob"),
                ],
            ),
        )
        .await;
    }

    let approval = state
        .get_approval(Uuid::parse_str(approval_id).expect("uuid"))
        .await
        .expect("approval");
    let refused = state
        .get_tool_call(approval.tool_call_id.expect("tool call id"))
        .await
        .expect("refused tool call");
    assert_eq!(refused.args["tool"], "apply_ontology_action");
    assert_eq!(refused.status, "failed", "{refused:?}");
    let error = refused.error.expect("refusal reason").to_string();
    assert!(
        error.contains("apply_ontology_action is blocked by agent version"),
        "{error}"
    );
    assert_eq!(foundry.write_calls.load(Ordering::SeqCst), 0);

    foundry_handle.abort();
}

#[tokio::test]
async fn an_agent_calls_only_the_mcp_servers_that_it_is_bound_to() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_loopback = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let (foundry_addr, foundry, foundry_handle) = spawn_guard_mock_foundry_mcp().await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let team =
        create_core_gaps_team(app.clone(), &state, None, "Binding Team", "binding-team").await;
    let crm = create_crm_mcp_server(&app, team.id, "crm", foundry_addr).await;
    create_crm_mcp_server(&app, team.id, "finance", foundry_addr).await;

    let bound = create_mcp_session(&app, team.id, json!({}), &[crm.id]).await;
    let (status, body) = call_crm_tool(&app, bound, "crm", "query_ontology").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = call_crm_tool(&app, bound, "finance", "query_ontology").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(foundry.read_calls.load(Ordering::SeqCst), 1);

    // A version without bindings can use every active server of the team.
    let unbound = create_mcp_session(&app, team.id, json!({}), &[]).await;
    let (status, body) = call_crm_tool(&app, unbound, "finance", "query_ontology").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    foundry_handle.abort();
}

// ============================================================================
// Deliverable #4: `runtime_turns` Projection Table & Readback API
// ============================================================================

#[tokio::test]
async fn runtime_turns_projection_populates_and_enforces_team_visibility() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let team_a = create_core_gaps_team(app.clone(), &state, None, "Turns Team A", "turns-a").await;
    let team_b = create_core_gaps_team(app.clone(), &state, None, "Turns Team B", "turns-b").await;

    // Create a member scoped strictly to Team B (cannot read Team A's session runtime turns).
    let _: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/memberships", team_b.organization_id),
            json!({
                "user_id": "operator-team-b",
                "role": "operator",
                "team_id": team_b.id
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
                "name": "Turns Agent A",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Test runtime turns"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let session_a: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({ "agent_id": agent_a.id, "title": "Runtime Turns Session" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Record a Codex CLI turn and a Grok CLI turn through `record_runtime_adapter_turn_metadata`.
    let codex_cfg = crate::execution::AgentCliProfileConfig {
        command: "codex".to_string(),
        args: vec![],
        env: vec![],
        timeout_seconds: None,
        remote_computer_required: false,
        runtime_type: "codex_cli".to_string(),
        source: crate::execution::AgentCliProfileConfigSource::Managed,
    };
    let codex_events = vec![
        crate::execution::RuntimeAdapterEvent {
            index: 0,
            adapter_event_type: "turn.started".to_string(),
            event: json!({"type": "turn.started", "turn_id": "turn-codex-1", "session_id": "codex-sess-1"}),
        },
        crate::execution::RuntimeAdapterEvent {
            index: 1,
            adapter_event_type: "tool_call".to_string(),
            event: json!({"type": "tool_call", "call_id": "tc-1", "tool": "read_file", "args": {"path": "README.md"}}),
        },
        crate::execution::RuntimeAdapterEvent {
            index: 2,
            adapter_event_type: "turn.completed".to_string(),
            event: json!({"type": "turn.completed", "turn_id": "turn-codex-1", "status": "completed", "duration_ms": 345, "usage": {"input_tokens": 100, "output_tokens": 50}, "final_message": "Codex finished."}),
        },
    ];
    let rec_codex = crate::execution::record_runtime_adapter_turn_metadata(
        &state,
        session_a.id,
        "codex-managed",
        &codex_cfg,
        &codex_events,
        &[],
        None,
    )
    .await
    .expect("record codex turn");
    assert!(rec_codex.event_count >= 4);
    assert_eq!(rec_codex.final_artifact_count, 1);

    let grok_cfg = crate::execution::AgentCliProfileConfig {
        command: "grok".to_string(),
        args: vec![
            "--output-format".to_string(),
            "streaming-messages-json".to_string(),
            "-p".to_string(),
        ],
        env: vec![],
        timeout_seconds: None,
        remote_computer_required: false,
        runtime_type: "grok_cli".to_string(),
        source: crate::execution::AgentCliProfileConfigSource::Managed,
    };
    let grok_events = vec![
        crate::execution::RuntimeAdapterEvent {
            index: 0,
            adapter_event_type: "init".to_string(),
            event: json!({"type": "init", "session_id": "grok-turn-42"}),
        },
        crate::execution::RuntimeAdapterEvent {
            index: 1,
            adapter_event_type: "assistant".to_string(),
            event: json!({
                "role": "assistant",
                "content": "Inspecting workspace",
                "tool_calls": [{
                    "id": "call_grok_1",
                    "type": "function",
                    "function": { "name": "query_ontology", "arguments": "{\"type\":\"Order\"}" }
                }]
            }),
        },
        crate::execution::RuntimeAdapterEvent {
            index: 2,
            adapter_event_type: "assistant".to_string(),
            event: json!({
                "role": "assistant",
                "content": "Grok completed analysis.",
                "finish_reason": "stop",
                "duration_ms": 512,
                "usage": { "prompt_tokens": 210, "completion_tokens": 88, "total_tokens": 298 }
            }),
        },
    ];
    let rec_grok = crate::execution::record_runtime_adapter_turn_metadata(
        &state,
        session_a.id,
        "grok-managed",
        &grok_cfg,
        &grok_events,
        &[],
        None,
    )
    .await
    .expect("record grok turn");
    assert!(rec_grok.event_count >= 5);
    assert_eq!(rec_grok.final_artifact_count, 1);

    // Query `GET /api/sessions/{id}/runtime-turns` as admin -> both projected rows returned in order.
    let turns: Vec<RuntimeTurn> = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/sessions/{}/runtime-turns", session_a.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0].runtime_type, "codex_cli");
    assert_eq!(turns[0].turn_id.as_deref(), Some("turn-codex-1"));
    assert_eq!(turns[0].status, "completed");
    assert_eq!(turns[0].duration_ms, Some(345));
    assert_eq!(turns[0].tool_call_count, 1);
    assert!(turns[0].final_artifact_id.is_some());
    assert!(turns[0].started_event_id.is_some());
    assert!(turns[0].completed_event_id.is_some());

    assert_eq!(turns[1].runtime_type, "grok_cli");
    assert_eq!(turns[1].turn_id.as_deref(), Some("grok-turn-42"));
    assert_eq!(turns[1].status, "completed");
    assert_eq!(turns[1].duration_ms, Some(512));
    assert_eq!(turns[1].tool_call_count, 1);
    assert_eq!(turns[1].usage.as_ref().unwrap()["total_tokens"], 298);
    assert!(turns[1].final_artifact_id.is_some());

    // Filter by `runtime_type=grok_cli&limit=1`
    let filtered: Vec<RuntimeTurn> = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/sessions/{}/runtime-turns?runtime_type=grok_cli&status=completed&limit=1",
                session_a.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].runtime_type, "grok_cli");

    // Cross-team isolation: Team B operator MUST receive 403 FORBIDDEN on Team A's session!
    let (denied_st, _denied_body) = request_value(
        app,
        Request::builder()
            .method("GET")
            .uri(format!("/api/sessions/{}/runtime-turns", session_a.id))
            .header("x-mdn-agents-roles", "operator")
            .header("x-mdn-agents-subject", "operator-team-b")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(denied_st, StatusCode::FORBIDDEN);
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL pointing to PostgreSQL 17"]
async fn postgres_runtime_turns_projection_and_rls_isolation() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .expect("MDN_AGENTS_TEST_POSTGRES_URL or DATABASE_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await
        .expect("connect bootstrap postgres");
    run_migrations(&bootstrap_pool)
        .await
        .expect("run migrations");
    // Re-running migrations must be idempotent.
    run_migrations(&bootstrap_pool)
        .await
        .expect("idempotent migrations");

    // Verify `runtime_turns` has BOTH relrowsecurity AND relforcerowsecurity enabled in pg_class.
    let (rls_enabled, rls_forced): (bool, bool) = sqlx::query_as(
        "SELECT relrowsecurity, relforcerowsecurity
         FROM pg_class
         WHERE relname = 'runtime_turns' AND relkind = 'r'",
    )
    .fetch_one(&bootstrap_pool)
    .await
    .expect("pg_class runtime_turns");
    assert!(
        rls_enabled,
        "runtime_turns must have ENABLE ROW LEVEL SECURITY"
    );
    assert!(
        rls_forced,
        "runtime_turns must have FORCE ROW LEVEL SECURITY"
    );

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "rt-a"), (tenant_b, "rt-b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(format!("RuntimeTurns Tenant {label}"))
            .bind(format!("rt-turns-{label}-{}", tid.simple()))
            .execute(&bootstrap_pool)
            .await
            .expect("insert tenant");
    }
    let rls_role = format!(
        "runtime_turns_rls_{}",
        &Uuid::new_v4().simple().to_string()[..12]
    );
    let rls_pass = "rls_test_pass_123";
    bootstrap_pool
        .execute(
            format!(
                "CREATE ROLE {rls_role} LOGIN PASSWORD '{rls_pass}' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;"
            )
            .as_str(),
        )
        .await
        .expect("create NOBYPASSRLS role");
    bootstrap_pool
        .execute(
            format!(
                "GRANT USAGE ON SCHEMA public TO {rls_role};
                 GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {rls_role};
                 GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {rls_role};"
            )
            .as_str(),
        )
        .await
        .expect("grant permissions");

    let mut parsed_url = reqwest::Url::parse(&database_url).expect("parse postgres url");
    parsed_url.set_username(&rls_role).expect("set user");
    parsed_url
        .set_password(Some(rls_pass))
        .expect("set password");
    let rls_url = parsed_url.to_string();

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
        .connect(&rls_url)
        .await
        .expect("connect NOBYPASSRLS tenant-routed pool");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    state.tenant_id = tenant_a;
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let app = build_router(state.clone());

    let team_a = create_core_gaps_team(
        app.clone(),
        &state,
        Some(tenant_a),
        "PG Turns A",
        "pg-turns-a",
    )
    .await;
    let agent_a: Agent = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/agents")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_a.to_string())
            .body(Body::from(
                json!({
                    "name": "PG Turns Agent A",
                    "team_id": team_a.id,
                    "provider": "mock",
                    "model": "mock-1",
                    "system_prompt": "PG turns"
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    let session_a: Session = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/sessions")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_a.to_string())
            .body(Body::from(json!({ "agent_id": agent_a.id }).to_string()))
            .unwrap(),
    )
    .await;

    // Insert a runtime_turn under tenant_a context.
    let now = Utc::now();
    let mut state_a = state.clone();
    state_a.tenant_id = tenant_a;
    let projected = crate::scope_request_tenant_id(tenant_a, async {
        state_a
            .record_runtime_turn_projection(RuntimeTurn {
                id: Uuid::new_v4(),
                session_id: session_a.id,
                profile: "grok-pg".to_string(),
                runtime_type: "grok_cli".to_string(),
                turn_id: Some("pg-turn-1".to_string()),
                status: "completed".to_string(),
                resume_handle: Some(json!({"session_id": "grok-pg-1"})),
                output_schema: None,
                output_schema_validation: None,
                usage: Some(json!({"total_tokens": 77})),
                timing: None,
                duration_ms: Some(123),
                item_count: 1,
                tool_call_count: 1,
                recorded_event_count: 4,
                final_artifact_id: None,
                started_event_id: None,
                completed_event_id: None,
                started_at: Some(now),
                completed_at: Some(now),
                created_at: now,
                updated_at: now,
            })
            .await
    })
    .await
    .expect("persist runtime turn in PG");
    assert_eq!(projected.turn_id.as_deref(), Some("pg-turn-1"));

    // Readback as tenant_a returns 1 turn.
    let turns_a: Vec<RuntimeTurn> = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/sessions/{}/runtime-turns", session_a.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_a.to_string())
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(turns_a.len(), 1);
    assert_eq!(turns_a[0].id, projected.id);

    // Readback as tenant_b must NOT see tenant_a's session/runtime turns.
    let (st_b, _body_b) = request_value(
        app,
        Request::builder()
            .method("GET")
            .uri(format!("/api/sessions/{}/runtime-turns", session_a.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_b.to_string())
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert!(
        st_b == StatusCode::NOT_FOUND || st_b == StatusCode::FORBIDDEN,
        "cross-tenant readback must be isolated, got {st_b}"
    );

    // Direct SQL under NOBYPASSRLS role scoped to tenant_a sees 1 row, scoped to tenant_b sees 0 rows.
    let mut conn_rls = pool.acquire().await.expect("acquire NOBYPASSRLS conn");
    conn_rls
        .execute(format!("SET mandoforge.tenant_id = '{tenant_a}'").as_str())
        .await
        .expect("set tenant_a");
    let count_a: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runtime_turns WHERE id = $1")
        .bind(projected.id)
        .fetch_one(&mut *conn_rls)
        .await
        .expect("count tenant_a");
    assert_eq!(
        count_a, 1,
        "NOBYPASSRLS tenant_a must see its projected turn"
    );

    conn_rls
        .execute(format!("SET mandoforge.tenant_id = '{tenant_b}'").as_str())
        .await
        .expect("set tenant_b");
    let count_b: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runtime_turns")
        .fetch_one(&mut *conn_rls)
        .await
        .expect("count tenant_b");
    assert_eq!(
        count_b, 0,
        "NOBYPASSRLS tenant_b must see 0 rows in runtime_turns under FORCE ROW LEVEL SECURITY"
    );

    drop(conn_rls);
    pool.close().await;
    let _ = bootstrap_pool
        .execute(
            format!(
                "REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM {rls_role};
                 REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {rls_role};
                 REVOKE USAGE ON SCHEMA public FROM {rls_role};
                 DROP ROLE IF EXISTS {rls_role};"
            )
            .as_str(),
        )
        .await;
}

// ============================================================================
// Deliverable #5: Issue #41 `grok_cli` Governed Runtime Profile & Adapter
// ============================================================================

#[tokio::test]
async fn grok_cli_catalog_normalization_release_gate_and_launch_args_contract() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    // 1. Catalog exposes `grok_cli` with full governed capabilities & GrokStreamingMessagesJson log mode.
    let catalog: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri("/api/runtime-adapters")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let grok = catalog
        .iter()
        .find(|entry| entry["name"] == "grok_cli")
        .expect("grok_cli present in /api/runtime-adapters");
    assert_eq!(grok["workflow_delegation_allowed"], true);
    assert_eq!(grok["cli_executable"], true);
    assert_eq!(grok["requires_managed_gate"], true);
    assert_eq!(grok["log_mode"], "grok_streaming_messages_json");
    assert_eq!(grok["supports_turn_metadata"], true);
    assert_eq!(
        grok["capabilities"]["pre_action_interception"],
        "mcp_bridge"
    );
    assert_eq!(grok["capabilities"]["native_resume"], true);
    assert_eq!(grok["capabilities"]["active_cancel"], true);
    assert_eq!(grok["capabilities"]["subagent_grant_attenuation"], true);
    assert_eq!(
        grok["allowed_commands"],
        json!(["grok", "grok-cli", "grok_cli"])
    );

    // 2. `normalize_runtime_adapter("grok_cli")` succeeds.
    assert_eq!(
        crate::workflow_graph_core::normalize_runtime_adapter("grok_cli").expect("normalize"),
        "grok_cli"
    );

    // 3. Managed profile creation enforces `validate_grok_cli_profile_contract` fail-closed!
    for (label, command, default_args, expected_fragment) in [
        (
            "reject_yolo",
            "grok",
            vec!["--yolo", "--output-format", "streaming-messages-json", "-p"],
            "--yolo",
        ),
        (
            "reject_always_approve",
            "grok",
            vec![
                "--always-approve",
                "--output-format",
                "streaming-messages-json",
                "-p",
            ],
            "--always-approve",
        ),
        (
            "reject_bypass_permissions_pair",
            "grok",
            vec![
                "--permission-mode",
                "bypassPermissions",
                "--output-format",
                "streaming-messages-json",
                "-p",
            ],
            "bypassPermissions",
        ),
        (
            "reject_bypass_permissions_eq",
            "grok",
            vec![
                "--permission-mode=bypassPermissions",
                "--output-format=streaming-messages-json",
                "--single",
            ],
            "bypassPermissions",
        ),
        (
            "reject_include_partial_messages",
            "grok",
            vec![
                "--output-format",
                "streaming-messages-json",
                "--include-partial-messages",
                "-p",
            ],
            "--include-partial-messages",
        ),
        (
            "require_streaming_messages_json",
            "grok",
            vec!["--output-format", "text", "-p"],
            "streaming-messages-json",
        ),
        (
            "require_trailing_prompt_flag",
            "grok",
            vec![
                "--output-format",
                "streaming-messages-json",
                "-p",
                "--model",
                "grok-4",
            ],
            "trailing headless-prompt flag",
        ),
        (
            "reject_unallowlisted_command",
            "/bin/bash",
            vec!["--output-format", "streaming-messages-json", "-p"],
            "not allowlisted",
        ),
    ] {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/agent-runtime-profiles",
                json!({
                    "name": format!("grok-bad-{label}"),
                    "runtime_type": "grok_cli",
                    "command": command,
                    "default_args": default_args,
                    "status": "enabled"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{label}: {body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap_or_default()
                .contains(expected_fragment),
            "{label}: expected '{expected_fragment}' in {body}"
        );
    }

    // 4. Valid governed `grok_cli` profiles (with `-p` and `--single`) pass release gate!
    let valid_profile: AgentRuntimeProfile = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agent-runtime-profiles",
            json!({
                "name": "grok-governed-v1",
                "runtime_type": "grok_cli",
                "command": "/usr/local/bin/grok",
                "default_args": ["--model", "grok-4", "--output-format", "streaming-messages-json", "-p"],
                "status": "enabled"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(valid_profile.runtime_type, "grok_cli");
    assert!(validate_grok_cli_profile_contract(&valid_profile).is_empty());
    let gate = evaluate_agent_runtime_profile_release_gate(&valid_profile);
    assert_eq!(gate.release_state, "passed");
    assert!(!gate.fail_closed);

    let single_profile: AgentRuntimeProfile = request_json(
        app,
        json_request_with_headers(
            "POST",
            "/api/agent-runtime-profiles",
            json!({
                "name": "grok-governed-single",
                "runtime_type": "grok_cli",
                "command": "grok-cli",
                "default_args": ["--output-format=streaming-messages-json", "--single"],
                "status": "enabled"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert!(validate_grok_cli_profile_contract(&single_profile).is_empty());

    // 5. `grok_cli_launch_args` preserves trailing `-p` / `--single` and blocks unsafe request args!
    let composed_p = grok_cli_launch_args(
        &[
            "--model".into(),
            "grok-4".into(),
            "--output-format".into(),
            "streaming-messages-json".into(),
            "-p".into(),
        ],
        &["--max-turns".into(), "4".into()],
    )
    .expect("compose -p launch args");
    assert_eq!(
        composed_p,
        vec![
            "--model",
            "grok-4",
            "--output-format",
            "streaming-messages-json",
            "--max-turns",
            "4",
            "-p",
        ]
    );

    let composed_single = grok_cli_launch_args(
        &[
            "--output-format=streaming-messages-json".into(),
            "--single".into(),
        ],
        &["--temperature".into(), "0.2".into()],
    )
    .expect("compose --single launch args");
    assert_eq!(
        composed_single,
        vec![
            "--output-format=streaming-messages-json",
            "--temperature",
            "0.2",
            "--single",
        ]
    );

    assert!(
        grok_cli_launch_args(
            &[
                "--output-format".into(),
                "streaming-messages-json".into(),
                "-p".into()
            ],
            &["--yolo".into()],
        )
        .is_err(),
        "request_args --yolo must fail closed"
    );
    assert!(
        grok_cli_launch_args(
            &[
                "--output-format".into(),
                "streaming-messages-json".into(),
                "-p".into()
            ],
            &["--permission-mode".into(), "bypassPermissions".into()],
        )
        .is_err(),
        "request_args --permission-mode bypassPermissions must fail closed"
    );
    assert!(
        grok_cli_launch_args(
            &[
                "--output-format".into(),
                "streaming-messages-json".into(),
                "-p".into()
            ],
            &["--include-partial-messages".into()],
        )
        .is_err(),
        "request_args --include-partial-messages must fail closed"
    );
}

#[tokio::test]
async fn grok_cli_delegated_workflow_step_normalizes_streaming_messages_json_and_projects_turns() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let temp = tempfile::tempdir().expect("tempdir");
    let args_capture = temp.path().join("grok-args.txt");
    let shim_path = temp.path().join("grok");

    std::fs::write(
        &shim_path,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\0' "$@" > '{}'
printf '{{"type":"init","session_id":"grok-delegated-sess-9"}}\n'
printf '{{"role":"assistant","content":"Inspecting order","tool_calls":[{{"id":"call_g1","type":"function","function":{{"name":"forge_tool_read","arguments":"{{\\"id\\":\\"ord-1\\"}}"}}}}]}}\n'
printf '{{"role":"assistant","content":"Grok delegated workflow step complete.","finish_reason":"stop","duration_ms":275,"usage":{{"prompt_tokens":95,"completion_tokens":40,"total_tokens":135}}}}\n'
"#,
            args_capture.display()
        ),
    )
    .expect("write grok shim");
    #[cfg(unix)]
    {
        std::fs::set_permissions(&shim_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod grok shim");
    }

    let _allow_req = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "grok_cli");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_GROK_CLI_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_GROK_CLI_ARGS",
        "--output-format streaming-messages-json -p",
    );

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let team =
        create_core_gaps_team(app.clone(), &state, None, "Grok Workflow Team", "grok-wf").await;
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Grok Delegated Agent",
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Run governed delegated steps via grok_cli"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Grok Delegated Workflow",
                "entrypoint": format!("grok-delegated-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "grok_cli",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": def["id"],
                "input_payload": { "goal": "Summarize order ord-1" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let steps: Vec<WorkflowStepRun> = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/workflow-runs/{}/steps", run.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let step = steps.first().expect("initial step");

    let (run_st, run_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{}/run", step.id),
            json!({ "agent_id": agent.id, "worker_id": "grok-worker-1" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        run_st,
        StatusCode::OK,
        "grok_cli delegated step failed: {run_body}"
    );

    // Verify shim received `--output-format streaming-messages-json -p <task>` in order!
    let raw_captured = fs::read(&args_capture).expect("read captured args");
    let captured_args: Vec<String> = raw_captured
        .split(|b| *b == 0)
        .filter(|slice| !slice.is_empty())
        .map(|slice| String::from_utf8_lossy(slice).into_owned())
        .collect();
    assert_eq!(
        captured_args.len(),
        4,
        "expected exact 4 argv entries, got {captured_args:?}"
    );
    assert_eq!(captured_args[0], "--output-format");
    assert_eq!(captured_args[1], "streaming-messages-json");
    assert_eq!(captured_args[2], "-p");
    assert!(
        captured_args[3].contains("Summarize order ord-1"),
        "expected task prompt right after -p, got {:?}",
        captured_args[3]
    );

    // Verify normalized session events (`runtime.turn.started`, `runtime.tool_call`, `runtime.final`, `runtime.turn.completed`).
    let events = state
        .list_events(run.primary_session_id)
        .await
        .expect("session events");
    assert!(events.iter().any(|e| {
        e.event_type == "runtime.turn.started" && e.payload["runtime_type"] == "grok_cli"
    }));
    assert!(events.iter().any(|e| {
        e.event_type == "runtime.tool_call"
            && e.payload["runtime_type"] == "grok_cli"
            && e.payload["tool_call"]["tool"] == "forge_tool_read"
    }));
    assert!(events.iter().any(|e| {
        e.event_type == "runtime.final"
            && e.payload["runtime_type"] == "grok_cli"
            && e.payload["final_message"] == "Grok delegated workflow step complete."
    }));
    assert!(events.iter().any(|e| {
        e.event_type == "runtime.turn.completed" && e.payload["runtime_type"] == "grok_cli"
    }));

    // Verify `runtime_turns` projection readback endpoint returns the projected `grok_cli` turn!
    let projected_turns: Vec<RuntimeTurn> = request_json(
        app,
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/sessions/{}/runtime-turns?runtime_type=grok_cli",
                run.primary_session_id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(projected_turns.len(), 1);
    assert_eq!(
        projected_turns[0].turn_id.as_deref(),
        Some("grok-delegated-sess-9")
    );
    assert_eq!(projected_turns[0].status, "completed");
    assert_eq!(projected_turns[0].tool_call_count, 1);
    assert_eq!(projected_turns[0].duration_ms, Some(275));
    assert!(projected_turns[0].final_artifact_id.is_some());
}

#[tokio::test]
async fn core_gaps_hardening_regressions_guard_tools_grok_argv_redaction_and_upsert_parity() {
    // 1. All 4 Ontology write action tools are guarded by ONTOLOGY_WRITE_ACTION_TOOLS.
    for tool in [
        "apply_ontology_action",
        "complete_with_action",
        "execute_ontology_action",
        "ontology_apply_action_batch",
    ] {
        assert!(
            crate::mcp_gateway::is_ontology_write_action_tool(tool),
            "expected {tool} to be guarded by ontology_read_guard"
        );
    }

    // 2. grok_cli_launch_args blocks split-token smuggling, flag smuggling, kebab bypass,
    //    non-streaming-messages-json overrides, and mid-list/inline prompt flags.
    let base_args: Vec<String> = vec![
        "--output-format".to_string(),
        "streaming-messages-json".to_string(),
        "-p".to_string(),
    ];
    for (label, defaults, req_args) in [
        (
            "split-token bypass across default_args + request_args",
            vec![
                "--output-format".to_string(),
                "streaming-messages-json".to_string(),
                "--permission-mode".to_string(),
                "-p".to_string(),
            ],
            vec!["bypassPermissions".to_string()],
        ),
        (
            "flag smuggling after --output-format",
            base_args.clone(),
            vec!["--output-format".to_string(), "--yolo".to_string()],
        ),
        (
            "flag smuggling after --permission-mode",
            base_args.clone(),
            vec![
                "--permission-mode".to_string(),
                "--always-approve".to_string(),
            ],
        ),
        (
            "kebab-case bypass-permissions",
            base_args.clone(),
            vec![
                "--permission-mode".to_string(),
                "bypass-permissions".to_string(),
            ],
        ),
        (
            "override --output-format to text",
            base_args.clone(),
            vec!["--output-format".to_string(), "text".to_string()],
        ),
        (
            "mid-list -p flag",
            base_args.clone(),
            vec![
                "-p".to_string(),
                "--model".to_string(),
                "grok-3".to_string(),
            ],
        ),
        (
            "inline --single=prompt",
            base_args,
            vec!["--single=injected".to_string()],
        ),
    ] {
        assert!(
            crate::agent_runtime_profile_release::grok_cli_launch_args(&defaults, &req_args)
                .is_err(),
            "grok_cli_launch_args must reject {label}"
        );
    }

    // 3. streaming-messages-json redacts secrets inside stringified JSON tool arguments AND
    //    trailing done/stream_end does not clobber earlier error/failed status.
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let team = create_core_gaps_team(app.clone(), &state, None, "Hardening", "hardening").await;
    let agent: Agent = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/agents")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::from(
                json!({
                    "name": "Hardening Agent",
                    "team_id": team.id,
                    "provider": "mock",
                    "model": "mock-1",
                    "system_prompt": "hardening"
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    let session: Session = request_json(
        app,
        Request::builder()
            .method("POST")
            .uri("/api/sessions")
            .header("content-type", "application/json")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::from(json!({ "agent_id": agent.id }).to_string()))
            .unwrap(),
    )
    .await;
    let grok_cfg = crate::execution::AgentCliProfileConfig {
        command: "grok".to_string(),
        args: vec![
            "--output-format".to_string(),
            "streaming-messages-json".to_string(),
            "-p".to_string(),
        ],
        env: vec![],
        timeout_seconds: None,
        remote_computer_required: false,
        runtime_type: "grok_cli".to_string(),
        source: crate::execution::AgentCliProfileConfigSource::Managed,
    };
    let raw_grok_ndjson = concat!(
        "{\"role\":\"assistant\",\"tool_calls\":[{\"id\":\"call_secret_1\",\"type\":\"function\",\"function\":{\"name\":\"mcp.call\",\"arguments\":\"{\\\"api_key\\\":\\\"sk-top-secret-999\\\",\\\"password\\\":\\\"hunter2\\\",\\\"safe\\\":\\\"ok\\\"}\"}}]}\n",
        "{\"role\":\"assistant\",\"finish_reason\":\"error\"}\n",
        "{\"type\":\"done\"}\n"
    );
    let parsed_events = crate::execution::parse_runtime_adapter_events("grok_cli", raw_grok_ndjson);
    assert_eq!(parsed_events.len(), 3);
    for parsed in &parsed_events {
        let rendered = parsed.event.to_string();
        assert!(
            !rendered.contains("sk-top-secret-999") && !rendered.contains("hunter2"),
            "parse_runtime_adapter_events must redact stringified JSON secrets for runtime_adapter.event: {rendered}"
        );
    }

    // Also test direct raw (un-parsed) RuntimeAdapterEvent ingestion into record_runtime_adapter_turn_metadata
    // to prove BOTH runtime.item AND runtime.tool_call redact stringified JSON secrets.
    let events = vec![
        crate::execution::RuntimeAdapterEvent {
            index: 0,
            adapter_event_type: "assistant".to_string(),
            event: json!({
                "role": "assistant",
                "tool_calls": [{
                    "id": "call_secret_1",
                    "type": "function",
                    "function": {
                        "name": "mcp.call",
                        "arguments": "{\"api_key\":\"sk-top-secret-999\",\"password\":\"hunter2\",\"safe\":\"ok\"}"
                    }
                }]
            }),
        },
        crate::execution::RuntimeAdapterEvent {
            index: 1,
            adapter_event_type: "assistant".to_string(),
            event: json!({
                "role": "assistant",
                "finish_reason": "error"
            }),
        },
        crate::execution::RuntimeAdapterEvent {
            index: 2,
            adapter_event_type: "done".to_string(),
            event: json!({ "type": "done" }),
        },
    ];
    crate::execution::record_runtime_adapter_turn_metadata(
        &state,
        session.id,
        "grok-hardening",
        &grok_cfg,
        &events,
        &[],
        None,
    )
    .await
    .expect("record hardening turn");

    let recorded_events = state.list_events(session.id).await.expect("list events");
    assert!(
        recorded_events
            .iter()
            .any(|e| e.event_type == "runtime.item"),
        "expected runtime.item event to be recorded"
    );
    for ev in &recorded_events {
        let serialized = ev.payload.to_string();
        assert!(
            !serialized.contains("sk-top-secret-999") && !serialized.contains("hunter2"),
            "stringified JSON tool secrets must be redacted across ALL session events (including runtime.item & runtime.tool_call), leaked in {}: {serialized}",
            ev.event_type
        );
    }
    let tool_ev = recorded_events
        .iter()
        .find(|e| e.event_type == "runtime.tool_call")
        .expect("runtime.tool_call event");
    assert_eq!(tool_ev.payload["tool_call"]["args"]["safe"], json!("ok"));

    let turns = state
        .list_runtime_turns(
            session.id,
            &crate::store_runtime_turns::RuntimeTurnListFilter::default(),
        )
        .await
        .expect("list runtime turns");
    assert_eq!(turns.len(), 1);
    assert_eq!(
        turns[0].status, "failed",
        "trailing generic 'done' event must not clobber earlier 'failed' turn status"
    );

    // 4. MemoryStore upsert preserves existing turn_id and duration_ms when incoming values are None.
    let turn_id = Uuid::new_v4();
    let now = Utc::now();
    let first = state
        .record_runtime_turn_projection(RuntimeTurn {
            id: turn_id,
            session_id: session.id,
            profile: "grok-hardening".to_string(),
            runtime_type: "grok_cli".to_string(),
            turn_id: Some("orig-turn-id".to_string()),
            status: "running".to_string(),
            resume_handle: None,
            output_schema: None,
            output_schema_validation: None,
            usage: None,
            timing: None,
            duration_ms: Some(456),
            item_count: 1,
            tool_call_count: 1,
            recorded_event_count: 2,
            final_artifact_id: None,
            started_event_id: None,
            completed_event_id: None,
            started_at: Some(now),
            completed_at: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("insert turn");
    assert_eq!(first.turn_id.as_deref(), Some("orig-turn-id"));
    let merged = state
        .record_runtime_turn_projection(RuntimeTurn {
            id: turn_id,
            session_id: Uuid::new_v4(),
            profile: "should-not-overwrite".to_string(),
            runtime_type: "codex_cli".to_string(),
            turn_id: None,
            status: "completed".to_string(),
            resume_handle: None,
            output_schema: None,
            output_schema_validation: None,
            usage: None,
            timing: None,
            duration_ms: None,
            item_count: 2,
            tool_call_count: 1,
            recorded_event_count: 4,
            final_artifact_id: None,
            started_event_id: None,
            completed_event_id: None,
            started_at: None,
            completed_at: Some(now),
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("upsert turn");
    assert_eq!(merged.session_id, session.id);
    assert_eq!(merged.profile, "grok-hardening");
    assert_eq!(merged.runtime_type, "grok_cli");
    assert_eq!(merged.turn_id.as_deref(), Some("orig-turn-id"));
    assert_eq!(merged.duration_ms, Some(456));
    assert_eq!(merged.status, "completed");
}
