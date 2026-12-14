use super::*;
use axum::http::HeaderMap as AxumHeaderMap;
use axum::response::IntoResponse;
use axum::routing::post;

#[derive(Clone)]
struct MockEvolveFoundryState {
    published_revision: Arc<tokio::sync::Mutex<u64>>,
    clearance_allowed: Arc<std::sync::atomic::AtomicBool>,
    trial_mode: Arc<tokio::sync::Mutex<String>>,
    calls: Arc<tokio::sync::Mutex<Vec<(String, Value)>>>,
}

async fn mock_evolve_foundry_mcp(
    State(state): State<MockEvolveFoundryState>,
    _headers: AxumHeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    let method = body
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let id = body.get("id").cloned().unwrap_or(json!(1));

    match method {
        "initialize" => {
            let mut resp = Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": { "name": "mdn-foundry-evolve-mock", "version": "0.20.0" }
                }
            }))
            .into_response();
            resp.headers_mut().insert(
                "mcp-session-id",
                axum::http::HeaderValue::from_static("foundry-evolve-mock-sess-1"),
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
            let args = body
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or(json!({}));
            state
                .calls
                .lock()
                .await
                .push((tool_name.clone(), args.clone()));

            let payload = match tool_name.as_str() {
                "ontology_inspect_workflow_revisions" => {
                    let pub_rev = *state.published_revision.lock().await;
                    json!({
                        "workflowId": args["workflowId"],
                        "ontology": "MDNCompany",
                        "release": "rel-company-v20",
                        "name": "OutreachFollowUpProposalWorkflow",
                        "draftRevision": pub_rev,
                        "publishedRevision": pub_rev,
                        "publishedRelease": "rel-company-v20",
                        "publishedTarget": { "targetType": "CustomerLead" },
                        "snapshot": {
                            "revision": pub_rev,
                            "body": {
                                "proposal": {
                                    "name": "outreach_proposal",
                                    "goal": "Draft a grounded outreach follow-up proposal.",
                                    "llm": {
                                        "model": { "provider": "deepseek", "name": "deepseek-chat" },
                                        "systemPrompt": "You draft CRM outreach follow-up proposals grounded in Ontology objects."
                                    }
                                },
                                "steps": []
                            }
                        }
                    })
                }
                "ontology_evaluation_cases_from_set" => {
                    // Enforce Foundry's strict schema: { set: uuid, parameter: name, limit: 1..=8 }
                    // plus MCP gateway wire-level scope pins (_ontology / _organization) stripped by Foundry's MCP router.
                    let obj = args.as_object().expect("args object");
                    let allowed_keys = ["set", "parameter", "limit", "_ontology", "_organization"];
                    if obj.keys().any(|k| !allowed_keys.contains(&k.as_str()))
                        || obj
                            .get("set")
                            .and_then(Value::as_str)
                            .and_then(|s| Uuid::parse_str(s).ok())
                            .is_none()
                        || obj
                            .get("parameter")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .is_none()
                        || !obj
                            .get("limit")
                            .and_then(Value::as_u64)
                            .is_some_and(|n| (1..=8).contains(&n))
                    {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "isError": true,
                                "content": [{ "type": "text", "text": "strict schema validation failed for evaluation_cases_from_set" }]
                            }
                        }))
                        .into_response();
                    }
                    json!({
                        "cases": [
                            { "name": "enterprise-renewal", "evidence": [{ "object": { "type": "CustomerLead", "id": "lead-1" } }], "inputs": { "object": { "type": "CustomerLead", "id": "lead-1" }, "stage": "follow_up" } },
                            { "name": "smb-trial-checkin", "evidence": [{ "object": { "type": "CustomerLead", "id": "lead-2" } }], "inputs": { "object": { "type": "CustomerLead", "id": "lead-2" }, "stage": "follow_up" } },
                            { "name": "dormant-reactivation", "evidence": [{ "object": { "type": "CustomerLead", "id": "lead-3" } }], "inputs": { "object": { "type": "CustomerLead", "id": "lead-3" }, "stage": "follow_up" } }
                        ]
                    })
                }
                "ontology_check_model_clearance" => {
                    let allowed = state
                        .clearance_allowed
                        .load(std::sync::atomic::Ordering::SeqCst);
                    let provider = args["provider"].as_str().unwrap_or("deepseek");
                    let model = args["model"].as_str().unwrap_or("deepseek-flash");
                    json!({
                        "owner": "mdn-company",
                        "ontology": "MDNCompany",
                        "release": "rel-company-v20",
                        "provider": provider,
                        "model": model,
                        "cleared": allowed,
                        "driverSupported": allowed,
                        "allowed": allowed,
                        "reason": if allowed { Value::Null } else { json!("model_clearance_denied") },
                        "policyDigest": "1111111111111111111111111111111111111111111111111111111111111111",
                        "allowedModels": if allowed { json!([{ "provider": provider, "model": model }]) } else { json!([]) }
                    })
                }
                "ontology_trial_workflow_step" => {
                    let mode = state.trial_mode.lock().await.clone();
                    let variants = args["variants"].as_array().cloned().unwrap_or_default();
                    let cases = args["cases"].as_array().cloned().unwrap_or_default();
                    let mut variant_summaries = Vec::new();
                    let mut results = Vec::new();
                    let mut blocked_total = 0i64;
                    let mut total_cost = 0.0f64;

                    for v in &variants {
                        let vname = v["name"].as_str().unwrap_or("baseline");
                        let is_base = vname == "baseline";
                        let eff_model = if is_base {
                            json!({ "provider": "deepseek", "name": "deepseek-chat" })
                        } else {
                            v.pointer("/llm/model").cloned().unwrap_or_else(
                                || json!({ "provider": "deepseek", "name": "deepseek-flash" }),
                            )
                        };

                        let (case_cost, case_lat, val_pass, blocked_this) =
                            if mode == "blocked_egress" && !is_base {
                                (0.0, 50.0, false, true)
                            } else if is_base {
                                (0.08, 1200.0, true, false)
                            } else {
                                (0.03, 520.0, true, false)
                            };

                        let mut completed = 0i64;
                        let mut blocked = 0i64;
                        for (ci, c) in cases.iter().enumerate() {
                            let cname = c["name"].as_str().unwrap_or("case");
                            if blocked_this {
                                blocked += 1;
                                blocked_total += 1;
                                results.push(json!({
                                    "caseName": cname,
                                    "variantName": vname,
                                    "isBaseline": is_base,
                                    "status": "blocked",
                                    "blockedReason": "egress_denied",
                                    "blockedMessage": "ModelEgress blocked trial case",
                                    "effectiveModel": eff_model,
                                    "latencyMs": case_lat,
                                    "costUsd": 0.0,
                                    "tokens": { "total": 0 }
                                }));
                            } else {
                                completed += 1;
                                total_cost += case_cost;
                                results.push(json!({
                                    "caseName": cname,
                                    "variantName": vname,
                                    "isBaseline": is_base,
                                    "status": "completed",
                                    "trialScenarioId": format!("scn-{vname}-{ci}"),
                                    "effectiveModel": eff_model,
                                    "configurationDigest": format!("{:064x}", ci + if is_base { 1 } else { 100 }),
                                    "finalOutput": format!("Proposal output for {cname} ({vname})"),
                                    "scenarioDiff": { "modified": 1 },
                                    "validation": { "passed": val_pass },
                                    "assertions": [{ "name": "grounded", "passed": true }],
                                    "evalFunctions": [{ "functionName": "score_outreach", "score": if is_base { 0.85 } else { 0.92 }, "passed": true }],
                                    "tokens": { "input": 300, "output": if is_base { 220 } else { 120 }, "total": if is_base { 520 } else { 420 } },
                                    "latencyMs": case_lat,
                                    "costUsd": case_cost
                                }));
                            }
                        }

                        variant_summaries.push(json!({
                            "name": vname,
                            "isBaseline": is_base,
                            "effectiveModel": eff_model,
                            "configurationDigest": if is_base { "a".repeat(64) } else { "b".repeat(64) },
                            "totalCases": cases.len(),
                            "completedCases": completed,
                            "failedCases": 0,
                            "blockedCases": blocked,
                            "validationPassRate": if completed > 0 { 1.0 } else { 0.0 },
                            "meanEvalScore": if blocked > 0 { 0.0 } else if is_base { 0.85 } else { 0.92 },
                            "medianLatencyMs": case_lat,
                            "totalTokens": completed * if is_base { 520 } else { 420 },
                            "totalCostUsd": completed as f64 * case_cost,
                            "medianCostUsd": case_cost
                        }));
                    }

                    json!({
                        "version": "mdn-workflow-trial-receipt-v1",
                        "receiptId": format!("rcpt-{}", Uuid::new_v4()),
                        "ontology": "MDNCompany",
                        "release": "rel-company-v20",
                        "workflowId": args["workflowId"],
                        "workflowName": "OutreachFollowUpProposalWorkflow",
                        "baseRevision": args["baseRevision"],
                        "targetType": "CustomerLead",
                        "stepName": "proposal",
                        "status": if blocked_total > 0 { "partial_blocked" } else { "completed" },
                        "digestAlgorithm": "mdn-jcs-v1",
                        "inputDigest": "c".repeat(64),
                        "resultDigest": "d".repeat(64),
                        "receiptDigest": "e".repeat(64),
                        "createdAt": Utc::now().to_rfc3339(),
                        "budget": {
                            "maxCalls": 100,
                            "maxCostUsd": args.pointer("/budget/maxCostUsd").and_then(Value::as_f64).unwrap_or(5.0),
                            "maxConcurrency": 4,
                            "callsUsed": results.len(),
                            "costUsd": total_cost,
                            "exhausted": mode == "blocked_egress"
                        },
                        "blockedCounts": {
                            "total": blocked_total,
                            "egress": blocked_total,
                            "clearance": 0,
                            "unsupportedModel": 0,
                            "budget": 0
                        },
                        "variants": variant_summaries,
                        "results": results
                    })
                }
                "ontology_create_workflow_candidate_revision" => {
                    let pub_rev = *state.published_revision.lock().await;
                    let req_base = args["baseRevision"].as_u64().unwrap_or(pub_rev);
                    let mode = state.trial_mode.lock().await.clone();
                    if req_base != pub_rev || mode == "stage_stale_message" {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "isError": true,
                                "content": [{ "type": "text", "text": format!("Workflow base revision {req_base} is stale (currently published: {})", pub_rev + 1) }]
                            }
                        }))
                        .into_response();
                    }
                    json!({
                        "workflowId": args["workflowId"],
                        "baseRevision": req_base,
                        "candidateRevision": req_base + 1,
                        "bodyDigest": "f".repeat(64),
                        "configurationDigest": "9".repeat(64),
                        "targetType": "CustomerLead",
                        "release": "rel-company-v20",
                        "source": "evolve_candidate"
                    })
                }
                "ontology_analyze_change_impact" => {
                    json!({
                        "changedResources": args.get("changedFunctions").cloned().unwrap_or_else(|| json!([])),
                        "impactedResources": [],
                        "summary": "mock impact analysis"
                    })
                }
                other => {
                    return Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": format!("unknown tool {other}") }
                    }))
                    .into_response();
                }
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
        _ => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": "method not found" }
        }))
        .into_response(),
    }
}

async fn spawn_mock_evolve_foundry(
    published_revision: u64,
    clearance_allowed: bool,
    trial_mode: &str,
) -> (
    std::net::SocketAddr,
    MockEvolveFoundryState,
    tokio::task::JoinHandle<()>,
) {
    let state = MockEvolveFoundryState {
        published_revision: Arc::new(tokio::sync::Mutex::new(published_revision)),
        clearance_allowed: Arc::new(std::sync::atomic::AtomicBool::new(clearance_allowed)),
        trial_mode: Arc::new(tokio::sync::Mutex::new(trial_mode.to_string())),
        calls: Arc::new(tokio::sync::Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .route("/mcp", post(mock_evolve_foundry_mcp))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock evolve foundry");
    let addr = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve mock evolve foundry");
    });
    (addr, state, handle)
}

async fn create_evolve_test_team_and_mcp(
    app: Router,
    foundry_addr: std::net::SocketAddr,
) -> (Team, McpServerRecord) {
    let org: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({ "name": "Evolve Fleet Org", "slug": format!("evolve-org-{}", &Uuid::new_v4().to_string()[..8]) }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "platform-admin"),
            ],
        ),
    )
    .await;
    let team: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org.id),
            json!({ "name": "Evolve Fleet Team", "slug": format!("evolve-team-{}", &Uuid::new_v4().to_string()[..8]) }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "platform-admin"),
            ],
        ),
    )
    .await;
    let (grant_st, grant_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/provider-access", team.id),
            json!({
                "provider_name": "deepseek",
                "model_allowlist": ["deepseek-chat", "deepseek-flash"]
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "platform-admin"),
            ],
        ),
    )
    .await;
    assert_eq!(grant_st, StatusCode::OK, "{grant_body}");
    for (subject, role) in [
        ("bob-approver", "approver"),
        ("dave-approver", "approver"),
        ("viewer-1", "viewer"),
    ] {
        let (mem_st, mem_body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/organizations/{}/memberships", org.id),
                json!({
                    "user_id": subject,
                    "role": role,
                    "team_id": team.id
                }),
                &[
                    ("x-mdn-agents-roles", "admin"),
                    ("x-mdn-agents-subject", "platform-admin"),
                ],
            ),
        )
        .await;
        assert_eq!(mem_st, StatusCode::OK, "{mem_body}");
    }
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "mdn-foundry-evolve",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "MDNCompany"
                },
                "tool_allowlist": [
                    "ontology_analyze_change_impact",
                    "ontology_inspect_workflow_revisions",
                    "ontology_evaluation_cases_from_set",
                    "ontology_check_model_clearance",
                    "ontology_trial_workflow_step",
                    "ontology_create_workflow_candidate_revision"
                ],
                "status": "active"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "platform-admin"),
            ],
        ),
    )
    .await;
    (team, server)
}

#[tokio::test]
async fn evolve_fleet_end_to_end_six_specialists_agent_graph_four_eyes_and_apply_receipt() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_evolve_foundry(3, true, "normal").await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let (_team, server) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr).await;

    let requester_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-requester"),
    ];
    let approver_headers = [
        ("x-mdn-agents-roles", "approver"),
        ("x-mdn-agents-subject", "bob-approver"),
    ];

    // 1. Preview editable brief
    let (prev_st, prev_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs/preview-brief",
            json!({
                "target": {
                    "mcp_server_id": server.id,
                    "workflow_id": "OutreachFollowUpProposalWorkflow",
                    "base_revision": 3
                },
                "goal": {
                    "kind": "reduce_cost",
                    "text": "Cut outreach workflow cost while maintaining validation pass rate"
                },
                "validation": {
                    "kind": "representative_cases",
                    "object_set": "CustomerLead.follow_up",
                    "count": 3
                },
                "limits": {
                    "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }],
                    "allowed_prompt_fields": ["systemPrompt", "goal"],
                    "max_iterations": 3,
                    "max_cases": 10,
                    "max_spend_usd": 5.0
                }
            }),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(prev_st, StatusCode::OK, "{prev_body}");
    assert_eq!(prev_body["engine_objective"], json!("minimize_cost"));
    assert_eq!(prev_body["specialists"].as_array().unwrap().len(), 6);
    assert!(
        prev_body["brief"]
            .as_str()
            .unwrap()
            .contains("OutreachFollowUpProposalWorkflow")
    );

    // 2. Reject orchestrator/service requester identity (four-eyes anti-bypass!)
    let (bad_req_st, bad_req_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": {
                    "mcp_server_id": server.id,
                    "workflow_id": "OutreachFollowUpProposalWorkflow",
                    "base_revision": 3
                },
                "goal": { "kind": "reduce_cost", "text": "Cut cost" },
                "validation": { "kind": "representative_cases", "count": 3 },
                "limits": {
                    "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }],
                    "allowed_prompt_fields": ["systemPrompt"],
                    "max_iterations": 2,
                    "max_cases": 5,
                    "max_spend_usd": 2.0
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "orchestrator"),
            ],
        ),
    )
    .await;
    assert_eq!(bad_req_st, StatusCode::FORBIDDEN, "{bad_req_body}");

    let object_set_uuid = Uuid::new_v4().to_string();
    // 3. Create run as human requester alice-requester (with max_spend_usd > 100 to verify Foundry <= 100 clamp)
    let (create_st, created_run) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "title": "Outreach cost cut",
                "target": {
                    "mcp_server_id": server.id,
                    "workflow_id": "OutreachFollowUpProposalWorkflow",
                    "base_revision": 3
                },
                "goal": {
                    "kind": "reduce_cost",
                    "text": "Cut outreach cost with deepseek-flash and tighter systemPrompt"
                },
                "validation": {
                    "kind": "representative_cases",
                    "object_set": object_set_uuid,
                    "count": 3
                },
                "limits": {
                    "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }],
                    "allowed_prompt_fields": ["systemPrompt", "goal"],
                    "max_iterations": 2,
                    "max_cases": 10,
                    "max_spend_usd": 250.0
                },
                "data_classification": "confidential"
            }),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(create_st, StatusCode::OK, "{created_run}");
    let run_id = Uuid::parse_str(created_run["id"].as_str().unwrap()).unwrap();
    let session_id = Uuid::parse_str(created_run["session_id"].as_str().unwrap()).unwrap();
    assert_eq!(created_run["status"], json!("created"));
    assert_eq!(created_run["created_by"], json!("alice-requester"));

    let sess = state.get_session(session_id).await.expect("evolve session");
    assert_eq!(sess.mode.as_deref(), Some("evolve"));

    // 4. Execute the multi-specialist Agent Fleet
    let (exec_st, detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/execute"),
            json!({}),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(exec_st, StatusCode::OK, "{detail}");
    assert_eq!(detail["run"]["status"], json!("proposal_ready"));
    assert!(detail["run"]["eval_dataset_id"].as_str().is_some());
    assert!(detail["run"]["total_spend_usd"].as_f64().unwrap() > 0.0);

    // Verify Foundry MCP call ordering: clearance checked before trial_workflow_step
    {
        let calls = foundry_state.calls.lock().await;
        let tool_names: Vec<&str> = calls.iter().map(|(t, _)| t.as_str()).collect();
        let clearance_pos = tool_names
            .iter()
            .position(|t| *t == "ontology_check_model_clearance")
            .expect("clearance tool called");
        let trial_pos = tool_names
            .iter()
            .position(|t| *t == "ontology_trial_workflow_step")
            .expect("trial tool called");
        assert!(
            clearance_pos < trial_pos,
            "check_model_clearance must execute before trial_workflow_step: {tool_names:?}"
        );
        assert!(tool_names.contains(&"ontology_inspect_workflow_revisions"));
        assert!(tool_names.contains(&"ontology_evaluation_cases_from_set"));
        assert!(tool_names.contains(&"ontology_create_workflow_candidate_revision"));
        // Verify Foundry trialBudgetSchema maxCostUsd <= 100 clamp & maxCalls >= 1
        let trial_args = &calls[trial_pos].1;
        let sent_max_cost = trial_args
            .pointer("/budget/maxCostUsd")
            .and_then(Value::as_f64)
            .unwrap();
        assert!(
            (0.0001..=100.0).contains(&sent_max_cost),
            "trial budget.maxCostUsd must be clamped to <= 100.0, got {sent_max_cost}"
        );
        let sent_max_calls = trial_args
            .pointer("/budget/maxCalls")
            .and_then(Value::as_u64)
            .unwrap();
        assert!(sent_max_calls >= 1);
        // Verify evaluation_cases_from_set extracted evidence[0].object into fixture cases
        let sent_cases = trial_args["cases"].as_array().unwrap();
        assert_eq!(sent_cases.len(), 3);
        assert_eq!(sent_cases[0]["object"]["id"], json!("lead-1"));
    }

    // 5. Inspect Agent Graph (orchestrator + all 6 specialist roles + manager_plan + threads + edges + insights + artifacts)
    let (graph_st, graph) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/runs/{run_id}/graph"))
            .header("x-mdn-agents-roles", "viewer")
            .header("x-mdn-agents-subject", "viewer-1")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(graph_st, StatusCode::OK, "{graph}");
    assert!(graph["manager_plan"].is_object());
    let nodes = graph["nodes"].as_array().unwrap();
    let roles: std::collections::BTreeSet<&str> =
        nodes.iter().filter_map(|n| n["role"].as_str()).collect();
    for expected_role in [
        "orchestrator",
        "analysis",
        "test_creation",
        "model_swapping",
        "prompt_engineering",
        "evaluation",
        "proposal_writing",
    ] {
        assert!(
            roles.contains(expected_role),
            "Agent Graph missing role '{expected_role}': {roles:?}"
        );
    }
    assert!(graph["threads"].as_array().unwrap().len() >= 7);
    assert!(graph["edges"].as_array().unwrap().len() >= 6);
    assert!(!graph["insights"].as_array().unwrap().is_empty());
    assert!(!graph["artifacts"].as_array().unwrap().is_empty());

    // 6. Verify emitted workflow_revision FDE proposal & four-eyes governance
    let proposal = &detail["proposal"];
    assert_eq!(proposal["mode"], json!("evolve"));
    assert_eq!(proposal["status"], json!("awaiting_human_approval"));
    assert_eq!(proposal["created_by"], json!("alice-requester"));
    assert_eq!(proposal["viewer_can_approve"], json!(false));
    assert_eq!(proposal["artifact"]["kind"], json!("workflow_revision"));
    assert_eq!(
        proposal["artifact"]["workflowId"],
        json!("OutreachFollowUpProposalWorkflow")
    );
    assert_eq!(proposal["artifact"]["baseRevision"], json!(3));
    assert_eq!(proposal["artifact"]["candidateRevision"], json!(4));
    assert_eq!(
        proposal["artifact"]["candidateStepConfig"]["stepId"],
        json!("outreach_proposal")
    );
    assert_eq!(proposal["evolve_result"]["overall_passed"], json!(true));
    assert_eq!(proposal["verification_receipt"]["status"], json!("passed"));
    assert!(
        !proposal["verification_receipt"]["trial_receipt_digests"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let prop_id = proposal["id"].as_str().unwrap();
    let prop_digest = proposal["artifact_digest"].as_str().unwrap().to_string();
    assert_eq!(prop_digest.len(), 64);

    // Requester self-approval MUST fail closed (403)
    let (self_st, self_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            json!({ "comment": "self approve attempt" }),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(self_st, StatusCode::FORBIDDEN, "{self_body}");

    // Independent Approver approves cleanly
    let (app_st, approved) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            json!({ "comment": "Verified cost reduction & quality parity" }),
            &approver_headers,
        ),
    )
    .await;
    assert_eq!(app_st, StatusCode::OK, "{approved}");
    assert_eq!(approved["status"], json!("approved"));
    assert_eq!(approved["approved_by"], json!("bob-approver"));

    // Anti-TOCTOU: mismatched digest rejected on apply-receipt
    let (bad_dig_st, bad_dig_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": "0".repeat(64),
                "outcome": "applied",
                "published_revision": 4
            }),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(bad_dig_st, StatusCode::CONFLICT, "{bad_dig_body}");

    // Valid apply-receipt transitions proposal AND linked evolve_fleet_run to applied
    let (apply_st, applied) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": prop_digest,
                "outcome": "applied",
                "workflow_id": "OutreachFollowUpProposalWorkflow",
                "base_revision": 3,
                "candidate_revision": 4,
                "published_revision": 4
            }),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(apply_st, StatusCode::OK, "{applied}");
    assert_eq!(applied["status"], json!("applied"));
    assert_eq!(
        applied["execution_receipt"]["published_revision"],
        json!("4")
    );
    assert_eq!(applied["execution_receipt"]["stale_base"], json!(false));

    let (run_after_st, run_after) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/runs/{run_id}"))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "alice-requester")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(run_after_st, StatusCode::OK, "{run_after}");
    assert_eq!(run_after["run"]["status"], json!("applied"));

    foundry_handle.abort();
}

#[tokio::test]
async fn evolve_fleet_stale_base_apply_failure_and_resume_rebase_loop() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let (foundry_addr, foundry_state, foundry_handle) =
        spawn_mock_evolve_foundry(2, true, "normal").await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let (_team, server) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr).await;
    let req_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "carol-requester"),
    ];
    let appr_headers = [
        ("x-mdn-agents-roles", "approver"),
        ("x-mdn-agents-subject", "dave-approver"),
    ];

    let created: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": {
                    "mcp_server_id": server.id,
                    "workflow_id": "OutreachFollowUpProposalWorkflow",
                    "base_revision": 2
                },
                "goal": {
                    "kind": "reduce_latency",
                    "text": "Lower median latency"
                },
                "validation": { "kind": "representative_cases", "count": 3 },
                "limits": {
                    "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }],
                    "allowed_prompt_fields": ["systemPrompt"],
                    "max_iterations": 1,
                    "max_cases": 5,
                    "max_spend_usd": 5.0
                }
            }),
            &req_headers,
        ),
    )
    .await;
    let run_id = created["id"].as_str().unwrap();

    let detail: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/execute"),
            json!({}),
            &req_headers,
        ),
    )
    .await;
    assert_eq!(detail["run"]["status"], json!("proposal_ready"));
    let prop_id = detail["proposal"]["id"].as_str().unwrap().to_string();
    let prop_digest = detail["proposal"]["artifact_digest"]
        .as_str()
        .unwrap()
        .to_string();

    let (ap_st, ap_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            json!({}),
            &appr_headers,
        ),
    )
    .await;
    assert_eq!(ap_st, StatusCode::OK, "{ap_body}");

    // Record execution_failed with stale_base
    let (fail_st, failed_prop) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": prop_digest,
                "outcome": "execution_failed",
                "failure_reason": "stale_base",
                "error": "stale_base: published revision advanced from 2 to 5"
            }),
            &req_headers,
        ),
    )
    .await;
    assert_eq!(fail_st, StatusCode::OK, "{failed_prop}");
    assert_eq!(failed_prop["status"], json!("execution_failed"));
    assert_eq!(failed_prop["execution_receipt"]["stale_base"], json!(true));
    assert_eq!(
        failed_prop["execution_receipt"]["rebase_recommended"],
        json!(true)
    );

    // Linked run is now stale_base and refuses direct /execute or resume without rebase_base_revision
    let (stale_exec_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/execute"),
            json!({}),
            &req_headers,
        ),
    )
    .await;
    assert_eq!(stale_exec_st, StatusCode::CONFLICT);

    let (bad_resume_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/resume"),
            json!({ "instructions": "Try again without rebase" }),
            &req_headers,
        ),
    )
    .await;
    assert_eq!(bad_resume_st, StatusCode::BAD_REQUEST);

    // Advance mock Foundry's publishedRevision to 5 and resume with rebase_base_revision=5
    *foundry_state.published_revision.lock().await = 5;
    let (res_st, resumed) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/resume"),
            json!({
                "instructions": "Rebase onto published revision 5 and keep tone concise",
                "rebase_base_revision": 5,
                "max_additional_iterations": 1,
                "auto_execute": true
            }),
            &req_headers,
        ),
    )
    .await;
    assert_eq!(res_st, StatusCode::OK, "{resumed}");
    assert_eq!(resumed["run"]["status"], json!("proposal_ready"));
    assert_eq!(resumed["run"]["target"]["base_revision"], json!("5"));
    assert_eq!(resumed["run"]["resume_count"], json!(1));
    assert_ne!(resumed["proposal"]["id"], json!(prop_id));
    assert_eq!(resumed["proposal"]["artifact"]["baseRevision"], json!(5));
    assert_eq!(
        resumed["proposal"]["artifact"]["candidateRevision"],
        json!(6)
    );
    assert_eq!(resumed["proposal"]["created_by"], json!("carol-requester"));

    foundry_handle.abort();
}

#[tokio::test]
async fn evolve_fleet_fails_closed_on_uncleared_model_and_counts_blocked_trial_cases() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    // Subtest A: Model clearance denied -> fails closed before trial_workflow_step!
    let (foundry_addr_a, foundry_state_a, handle_a) =
        spawn_mock_evolve_foundry(1, false, "normal").await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let (_team_a, server_a) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr_a).await;

    let req_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "eve-requester"),
    ];
    let run_a: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": {
                    "mcp_server_id": server_a.id,
                    "workflow_id": "OutreachFollowUpProposalWorkflow",
                    "base_revision": 1
                },
                "goal": {
                    "kind": "migrate_model",
                    "text": "Attempt uncleared model",
                    "target_model": { "provider": "openai", "name": "gpt-5-uncleared" }
                },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": {
                    "allowed_models": [{ "provider": "openai", "name": "gpt-5-uncleared" }],
                    "allowed_prompt_fields": ["systemPrompt"],
                    "max_iterations": 2,
                    "max_cases": 5,
                    "max_spend_usd": 3.0
                },
                "data_classification": "restricted"
            }),
            &req_headers,
        ),
    )
    .await;
    let run_a_id = run_a["id"].as_str().unwrap();
    let detail_a: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_a_id}/execute"),
            json!({}),
            &req_headers,
        ),
    )
    .await;
    assert_eq!(detail_a["run"]["status"], json!("failed"));
    assert!(detail_a["run"]["fde_proposal_id"].is_null());
    assert!(detail_a["proposal"].is_null());
    {
        let calls = foundry_state_a.calls.lock().await;
        assert!(
            calls
                .iter()
                .any(|(t, _)| t == "ontology_check_model_clearance"),
            "clearance must be checked"
        );
        assert!(
            !calls
                .iter()
                .any(|(t, _)| t == "ontology_trial_workflow_step"),
            "trial_workflow_step must NEVER be called when 0 models pass clearance"
        );
    }
    handle_a.abort();

    // Subtest B: Blocked trial cases are explicitly counted and never silently dropped
    let (foundry_addr_b, _foundry_state_b, handle_b) =
        spawn_mock_evolve_foundry(1, true, "blocked_egress").await;
    let (_team_b, server_b) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr_b).await;
    let run_b: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": {
                    "mcp_server_id": server_b.id,
                    "workflow_id": "OutreachFollowUpProposalWorkflow",
                    "base_revision": 1
                },
                "goal": { "kind": "reduce_cost", "text": "Cut cost" },
                "validation": { "kind": "representative_cases", "count": 3 },
                "limits": {
                    "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }],
                    "allowed_prompt_fields": ["systemPrompt"],
                    "max_iterations": 2,
                    "max_cases": 5,
                    "max_spend_usd": 3.0
                }
            }),
            &req_headers,
        ),
    )
    .await;
    let run_b_id = run_b["id"].as_str().unwrap();
    let detail_b: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_b_id}/execute"),
            json!({}),
            &req_headers,
        ),
    )
    .await;
    assert_eq!(detail_b["run"]["status"], json!("budget_exhausted"));
    assert_eq!(detail_b["run"]["blocked_cases_count"], json!(3));
    assert!(detail_b["run"]["fde_proposal_id"].is_null());
    handle_b.abort();

    // Subtest C: Foundry candidate staging returns "Workflow base revision X is stale"
    // (without literal "stale_base") -> must STILL fail closed with status == "stale_base"
    let (foundry_addr_c, _foundry_state_c, handle_c) =
        spawn_mock_evolve_foundry(1, true, "stage_stale_message").await;
    let (_team_c, server_c) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr_c).await;
    let run_c: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": {
                    "mcp_server_id": server_c.id,
                    "workflow_id": "OutreachFollowUpProposalWorkflow",
                    "base_revision": 1
                },
                "goal": { "kind": "reduce_cost", "text": "Cut cost" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": {
                    "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }],
                    "allowed_prompt_fields": ["systemPrompt"],
                    "max_iterations": 1,
                    "max_cases": 5,
                    "max_spend_usd": 3.0
                }
            }),
            &req_headers,
        ),
    )
    .await;
    let run_c_id = run_c["id"].as_str().unwrap();
    let detail_c: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_c_id}/execute"),
            json!({}),
            &req_headers,
        ),
    )
    .await;
    assert_eq!(detail_c["run"]["status"], json!("stale_base"));
    assert!(detail_c["run"]["fde_proposal_id"].is_null());
    handle_c.abort();
}

#[test]
fn evolve_fleet_scoring_tool_maps_all_palantir_goals_and_constraints() {
    assert_eq!(
        map_goal_kind_to_objective("reduce_cost").unwrap(),
        EvolveObjective::MinimizeCost
    );
    assert_eq!(
        map_goal_kind_to_objective("reduce_latency").unwrap(),
        EvolveObjective::MinimizeLatency
    );
    assert_eq!(
        map_goal_kind_to_objective("improve_eval_score").unwrap(),
        EvolveObjective::MaximizeQuality
    );
    assert_eq!(
        map_goal_kind_to_objective("migrate_model").unwrap(),
        EvolveObjective::Balanced
    );
    assert_eq!(
        map_goal_kind_to_objective("custom").unwrap(),
        EvolveObjective::Balanced
    );

    let receipt = json!({
        "receiptId": "rcpt-unit-1",
        "receiptDigest": "a".repeat(64),
        "variants": [
            { "name": "baseline", "isBaseline": true, "effectiveModel": { "provider": "deepseek", "name": "deepseek-chat" } },
            { "name": "migrated-parity", "isBaseline": false, "effectiveModel": { "provider": "deepseek", "name": "deepseek-flash" } },
            { "name": "cheap-but-regressed", "isBaseline": false, "effectiveModel": { "provider": "deepseek", "name": "deepseek-flash" } }
        ],
        "results": [
            { "caseName": "c1", "variantName": "baseline", "status": "completed", "validation": { "passed": true }, "latencyMs": 1000.0, "costUsd": 0.10, "tokens": { "total": 500 } },
            { "caseName": "c1", "variantName": "migrated-parity", "status": "completed", "validation": { "passed": true }, "latencyMs": 450.0, "costUsd": 0.04, "tokens": { "total": 450 } },
            { "caseName": "c1", "variantName": "cheap-but-regressed", "status": "completed", "validation": { "passed": false }, "latencyMs": 200.0, "costUsd": 0.01, "tokens": { "total": 200 } }
        ]
    });

    let migrate_goal = EvolveFleetGoal {
        kind: "migrate_model".to_string(),
        text: "Migrate to deepseek-flash".to_string(),
        target_model: Some(EvolveAllowedModel {
            provider: "deepseek".to_string(),
            name: "deepseek-flash".to_string(),
        }),
    };
    let scored = score_foundry_trial_receipt_tool(
        &receipt,
        &migrate_goal,
        &default_constraints_for_goal(&migrate_goal),
    )
    .expect("score migrate_model");
    assert_eq!(
        scored.winning_variant_name.as_deref(),
        Some("migrated-parity")
    );
    let regressed = scored
        .candidates
        .iter()
        .find(|c| c.name == "cheap-but-regressed")
        .unwrap();
    assert!(!regressed.constraints_passed);
    assert!(!regressed.constraint_violations.is_empty());
}

#[tokio::test]
async fn evolve_fleet_rbac_cancel_and_aip_evolve_pack_manifest_validation() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    // 1. Validate packs/aip-evolve/package.yaml against strict WorkflowPack v1 contract
    let pack_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packs/aip-evolve");
    let manifest_raw = fs::read_to_string(pack_dir.join("package.yaml"))
        .expect("read packs/aip-evolve/package.yaml");
    let manifest = crate::workflow_pack::WorkflowPackManifest::from_yaml_str(&manifest_raw)
        .expect("parse aip-evolve package.yaml");
    let report = manifest
        .validate_package_dir(&pack_dir)
        .expect("validate packs/aip-evolve package dir");
    assert_eq!(report.pack_id, "aip-evolve");
    assert_eq!(report.agent_count, 7);
    assert_eq!(report.connector_count, 1);
    assert_eq!(report.required_eval_gate_count, 2);

    // 2. Verify aip-evolve is listed in Marketplace + RBAC & cancel checks
    let (foundry_addr, _foundry_state, handle) = spawn_mock_evolve_foundry(1, true, "normal").await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let marketplace: Value = request_json(
        app.clone(),
        Request::builder()
            .uri("/api/workflow-packs/marketplace")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert!(
        marketplace["packs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["id"] == "aip-evolve"),
        "aip-evolve pack should appear in workflow packs marketplace"
    );

    let (_team, server) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr).await;

    // Viewer cannot create an Evolve run
    let (viewer_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": { "mcp_server_id": server.id, "workflow_id": "Wf", "base_revision": 1 },
                "goal": { "kind": "reduce_cost", "text": "Cut cost" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }] }
            }),
            &[
                ("x-mdn-agents-roles", "viewer"),
                ("x-mdn-agents-subject", "viewer-1"),
            ],
        ),
    )
    .await;
    assert_eq!(viewer_st, StatusCode::FORBIDDEN);

    // Admin creates & cancels run; executing cancelled run returns 409
    let created: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": { "mcp_server_id": server.id, "workflow_id": "Wf", "base_revision": 1 },
                "goal": { "kind": "reduce_cost", "text": "Cut cost" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }] }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-admin"),
            ],
        ),
    )
    .await;
    let run_id = created["id"].as_str().unwrap();
    let (cancel_st, cancelled) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/cancel"),
            json!({ "reason": "operator cancelled" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-admin"),
            ],
        ),
    )
    .await;
    assert_eq!(cancel_st, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["status"], json!("cancelled"));

    let (exec_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/execute"),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-admin"),
            ],
        ),
    )
    .await;
    assert_eq!(exec_st, StatusCode::CONFLICT);

    handle.abort();
}

#[tokio::test]
async fn workflow_pack_aip_evolve_stages_agents_and_materializes_pinned_skills() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let pack_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packs/aip-evolve");
    let manifest_path = std::fs::canonicalize(pack_dir.join("package.yaml"))
        .expect("canonicalize packs/aip-evolve/package.yaml")
        .display()
        .to_string();

    // Verify connector production_readiness contract per packs/AGENTS.md
    let connector_yaml = fs::read_to_string(pack_dir.join("connectors/foundry_ontology_mcp.yaml"))
        .expect("read foundry_ontology_mcp.yaml");
    let connector_val: serde_yaml::Value =
        serde_yaml::from_str(&connector_yaml).expect("parse connector yaml");
    let conn = &connector_val["connectors"][0];
    assert_eq!(
        conn["production_readiness"]["required_evidence_class"].as_str(),
        Some("customer_grade")
    );
    assert_eq!(
        conn["production_readiness"]["fail_closed_without_evidence"].as_bool(),
        Some(true)
    );
    assert_eq!(
        conn["production_readiness"]["token_lifecycle"]["required"].as_bool(),
        Some(true)
    );
    assert_eq!(
        conn["production_readiness"]["approval_commit_boundary"]["required"].as_bool(),
        Some(true)
    );
    assert_eq!(
        conn["production_readiness"]["secret_redaction"]["required"].as_bool(),
        Some(true)
    );

    let report: workflow_pack::WorkflowPackValidationReport = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-packs/validate",
            json!({ "manifest_path": manifest_path }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(report.pack_id, "aip-evolve");
    assert_eq!(report.agent_count, 7);

    let installed: WorkflowPackInstallation = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-packs/install",
            json!({ "manifest_path": manifest_path }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(installed.pack_id, "aip-evolve");
    assert_eq!(installed.status, "installed");

    let staged: WorkflowPackInstallation = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-packs/installations/{}/stage", installed.id),
            json!({ "reason": "verify aip-evolve skill materialization" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(staged.status, "staged");

    let bindings: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!(
                "/api/workflow-packs/installations/{}/bindings",
                installed.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;

    let mut analysis_agent_id: Option<Uuid> = None;
    for (agent_key, expected_skill_id) in [
        ("analysis", "evolve-workflow-analysis"),
        ("test-creation", "evolve-fixture-test-creation"),
        ("model-swapping", "evolve-model-clearance-selection"),
        ("prompt-engineering", "evolve-prompt-engineering"),
        ("evaluation", "evolve-trial-scoring"),
        ("proposal-writing", "evolve-proposal-writing"),
    ] {
        let binding = bindings
            .iter()
            .find(|b| b["binding_type"] == json!("agent") && b["binding_key"] == json!(agent_key))
            .unwrap_or_else(|| panic!("missing staged agent binding for {agent_key}"));
        let expected_version_id = Uuid::parse_str(
            binding["target_id"]
                .as_str()
                .expect("staged agent target_id (agent_version_id)"),
        )
        .expect("version uuid");
        let agent_id = Uuid::parse_str(
            binding["materialized_payload"]["agent_id"]
                .as_str()
                .expect("staged agent materialized_payload.agent_id"),
        )
        .expect("agent uuid");
        if agent_key == "analysis" {
            analysis_agent_id = Some(agent_id);
        }
        let version = state
            .current_agent_version(agent_id)
            .await
            .expect("materialized agent version");
        assert_eq!(
            version.id, expected_version_id,
            "binding.target_id must match materialized AgentVersion id for {agent_key}"
        );
        assert!(
            version.skill_ids.iter().any(|s| s == expected_skill_id),
            "AgentVersion for {agent_key} must pin skill {expected_skill_id}, got {:?}",
            version.skill_ids
        );
        assert!(
            version.system_prompt.contains(expected_skill_id),
            "AgentVersion system_prompt for {agent_key} must embed pinned skill {expected_skill_id}"
        );
        let skills_meta = version
            .runtime_config
            .pointer("/workflow_pack/skills")
            .and_then(Value::as_array)
            .expect("runtime_config.workflow_pack.skills");
        assert!(
            skills_meta
                .iter()
                .any(|s| s.get("id").and_then(Value::as_str) == Some(expected_skill_id)),
            "runtime_config.workflow_pack.skills for {agent_key} must record {expected_skill_id}"
        );
    }

    // Verify pinned skill instructions actually reach runtime harness context for a staged session.
    let analysis_id = analysis_agent_id.expect("analysis agent id");
    let session = state
        .create_session(CreateSession {
            agent_id: analysis_id,
            environment_id: None,
            title: "aip-evolve pinned skill check".to_string(),
            message: None,
        })
        .await
        .expect("create staged analysis session");
    let context = build_harness_context(&state, session.id, None, None)
        .await
        .expect("build harness context");
    assert!(
        context
            .system_prompt
            .contains("## Skill: evolve-workflow-analysis"),
        "runtime harness system_prompt must include pinned aip-evolve skill instructions"
    );
}

#[tokio::test]
async fn evolve_fleet_security_four_eyes_clearance_rbac_and_fail_closed_guards() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let (foundry_addr, foundry_state, handle) = spawn_mock_evolve_foundry(3, true, "normal").await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let (team, server) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr).await;
    let alice_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-requester"),
    ];
    let bob_admin_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "bob-approver"),
    ];
    let bob_approver_headers = [
        ("x-mdn-agents-roles", "approver"),
        ("x-mdn-agents-subject", "bob-approver"),
    ];

    // P0-3: Operator cannot create an evolve fleet run (admin-only governance)
    let (op_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": { "mcp_server_id": server.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                "goal": { "kind": "reduce_cost", "text": "Cut cost" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }] }
            }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("x-mdn-agents-subject", "op-1"),
            ],
        ),
    )
    .await;
    assert_eq!(op_st, StatusCode::FORBIDDEN);

    // P0-3: Negative validation.count on 'suite' is rejected (no usize::MAX wrap)
    let (neg_cnt_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": { "mcp_server_id": server.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                "goal": { "kind": "reduce_cost", "text": "Cut cost" },
                "validation": { "kind": "suite", "dataset_id": Uuid::new_v4(), "count": -1 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }] }
            }),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(neg_cnt_st, StatusCode::BAD_REQUEST);

    // Create a prompt-only run as alice-requester (allowed_models = [])
    let prompt_only_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": { "mcp_server_id": server.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                "goal": { "kind": "improve_eval_score", "text": "Prompt only" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": {
                    "allowed_models": [],
                    "allowed_prompt_fields": ["systemPrompt"],
                    "max_iterations": 2,
                    "max_cases": 5,
                    "max_spend_usd": 3.0
                }
            }),
            &alice_headers,
        ),
    )
    .await;
    let run_id = Uuid::parse_str(prompt_only_run["id"].as_str().unwrap()).unwrap();
    let sess_id = Uuid::parse_str(prompt_only_run["session_id"].as_str().unwrap()).unwrap();

    // P1-5: Run creation does NOT emit user.message (prevents Postgres trigger split-brain)
    let init_events = state.list_events(sess_id).await.unwrap();
    assert!(
        !init_events.iter().any(|e| e.event_type == "user.message"),
        "evolve fleet run creation must not emit user.message"
    );

    // P0-1: Another subject (bob-approver, even with Admin role) CANNOT execute or resume Alice's run
    let (hijack_exec_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/execute"),
            json!({}),
            &bob_admin_headers,
        ),
    )
    .await;
    assert_eq!(hijack_exec_st, StatusCode::FORBIDDEN);

    let (hijack_res_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/resume"),
            json!({ "instructions": "Injected by approver" }),
            &bob_admin_headers,
        ),
    )
    .await;
    assert_eq!(hijack_res_st, StatusCode::FORBIDDEN);

    // P0-2: candidate_overrides model bypass on prompt-only run, noToolReminder bypass, and 'baseline' collision all rejected with 400
    for bad_override in [
        json!({ "candidate_overrides": [{ "name": "c1", "model": { "provider": "deepseek", "name": "deepseek-flash" } }] }),
        json!({ "candidate_overrides": [{ "name": "c1", "noToolReminder": "injected" }] }),
        json!({ "candidate_overrides": [{ "name": "baseline", "systemPrompt": "collide" }] }),
    ] {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/evolve/runs/{run_id}/execute"),
                bad_override,
                &alice_headers,
            ),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
    }

    // Execute prompt-only run as Alice -> baseline model (deepseek/deepseek-chat) MUST be clearance-checked!
    let (exec_st, detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/execute"),
            json!({}),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(exec_st, StatusCode::OK, "{detail}");
    assert_eq!(detail["run"]["status"], json!("proposal_ready"));
    let first_prop_id = detail["proposal"]["id"].as_str().unwrap().to_string();
    let first_prop_digest = detail["proposal"]["artifact_digest"]
        .as_str()
        .unwrap()
        .to_string();
    {
        let calls = foundry_state.calls.lock().await;
        assert!(
            calls.iter().any(|(t, a)| {
                t == "ontology_check_model_clearance"
                    && a.get("provider").and_then(Value::as_str) == Some("deepseek")
                    && a.get("model").and_then(Value::as_str) == Some("deepseek-chat")
            }),
            "baseline model deepseek/deepseek-chat must be explicitly clearance-checked"
        );
    }

    // P1-2: Non-rebase resume cancels/supersedes prior proposal so two approvable proposals never coexist
    let (res_st, resumed) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/resume"),
            json!({ "instructions": "Refine tone", "auto_execute": false }),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(res_st, StatusCode::OK, "{resumed}");
    assert!(resumed["run"]["fde_proposal_id"].is_null());
    let prev_prop = state
        .get_fde_proposal(Uuid::parse_str(&first_prop_id).unwrap())
        .await
        .unwrap();
    assert_eq!(prev_prop.status, "cancelled");
    let post_resume_events = state.list_events(sess_id).await.unwrap();
    assert!(
        !post_resume_events
            .iter()
            .any(|e| e.event_type == "user.message"),
        "evolve fleet resume must not emit user.message"
    );

    // P1-2: Apply-receipt validation (missing published_revision -> 400, mismatch -> 409)
    let (exec2_st, detail2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/execute"),
            json!({}),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(exec2_st, StatusCode::OK, "{detail2}");
    let prop2_id = detail2["proposal"]["id"].as_str().unwrap().to_string();
    let prop2_digest = detail2["proposal"]["artifact_digest"]
        .as_str()
        .unwrap()
        .to_string();
    let (ap_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop2_id}/approve"),
            json!({}),
            &bob_approver_headers,
        ),
    )
    .await;
    assert_eq!(ap_st, StatusCode::OK);

    let (no_pub_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop2_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": prop2_digest,
                "outcome": "applied"
            }),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(no_pub_st, StatusCode::BAD_REQUEST);

    let (bad_wf_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop2_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": prop2_digest,
                "outcome": "applied",
                "workflow_id": "WrongWorkflow",
                "published_revision": 4
            }),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(bad_wf_st, StatusCode::CONFLICT);

    let (same_base_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop2_id}/apply-receipt"),
            json!({
                "expected_artifact_digest": prop2_digest,
                "outcome": "applied",
                "published_revision": 3
            }),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(same_base_st, StatusCode::CONFLICT);

    // P1-2 (R2): Direct /execute on a proposal_ready run must fail closed with 409 Conflict
    // so live/approved proposals cannot be orphaned without going through /resume.
    let (reexec_ready_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/execute"),
            json!({}),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(reexec_ready_st, StatusCode::CONFLICT);

    // P0-1 & P1-3 (R2): Direct POST /api/fde/proposals for mode=evolve / workflow_revision MUST fail
    // closed to blocked_by_gate with evolve_result=null regardless of run_impact_evolve (false, true, or omitted),
    // even when copying a real passing evolve_run_id, trial_receipt_digests, or exact artifact.
    let real_digests = detail2["run"]["evidence_summary"]["trial_receipt_digests"].clone();
    let real_artifact = detail2["proposal"]["artifact"].clone();
    for (label, extra_fields, artifact_payload) in [
        (
            "run_impact_evolve=false tampered artifact",
            json!({
                "run_impact_evolve": false,
                "evolve_result": {
                    "overall_passed": true,
                    "evolve_run_id": run_id,
                    "trial_receipt_digests": real_digests.clone()
                }
            }),
            json!({
                "kind": "workflow_revision",
                "workflowId": "OutreachFollowUpProposalWorkflow",
                "baseRevision": 3,
                "candidateRevision": 4,
                "candidateStepConfig": { "stepId": "proposal", "tampered": true }
            }),
        ),
        (
            "run_impact_evolve omitted (default true)",
            json!({}),
            json!({
                "kind": "workflow_revision",
                "workflowId": "OutreachFollowUpProposalWorkflow",
                "baseRevision": 3,
                "candidateRevision": 4,
                "candidateStepConfig": { "stepId": "proposal", "tampered": true }
            }),
        ),
        (
            "run_impact_evolve=true",
            json!({ "run_impact_evolve": true }),
            real_artifact.clone(),
        ),
        (
            "run_impact_evolve=false replaying exact approved artifact",
            json!({
                "run_impact_evolve": false,
                "evolve_result": {
                    "overall_passed": true,
                    "evolve_run_id": run_id,
                    "trial_receipt_digests": real_digests.clone()
                }
            }),
            real_artifact,
        ),
    ] {
        let mut req_body = json!({
            "mcp_server_id": server.id,
            "title": format!("Direct workflow revision ({label})"),
            "goal": "Attempt direct workflow_revision synthesis",
            "mode": "evolve",
            "changed_functions": ["OutreachFollowUpProposalWorkflow"],
            "input_samples": {},
            "generated_changes": {},
            "artifact": artifact_payload
        });
        if let (Some(dst), Some(src)) = (req_body.as_object_mut(), extra_fields.as_object()) {
            for (k, v) in src {
                dst.insert(k.clone(), v.clone());
            }
        }
        let (forged_st, forged_prop) = request_value(
            app.clone(),
            json_request_with_headers("POST", "/api/fde/proposals", req_body, &alice_headers),
        )
        .await;
        assert_eq!(forged_st, StatusCode::OK, "{label}: {forged_prop}");
        assert_eq!(
            forged_prop["status"],
            json!("blocked_by_gate"),
            "{label}: direct workflow_revision synthesis must fail closed to blocked_by_gate"
        );
        assert!(
            forged_prop["evolve_result"].is_null(),
            "{label}: blocked direct workflow_revision must not persist untrusted evolve_result: {forged_prop}"
        );
    }

    // P1-3: Missing create_workflow_candidate_revision allowlist fails closed (never fabricates candidateRevision)
    let restricted_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "mdn-foundry-evolve-no-stage",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "MDNCompany"
                },
                "tool_allowlist": [
                    "ontology_inspect_workflow_revisions",
                    "ontology_check_model_clearance",
                    "ontology_trial_workflow_step"
                ],
                "status": "active"
            }),
            &alice_headers,
        ),
    )
    .await;
    let no_stage_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": { "mcp_server_id": restricted_server.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                "goal": { "kind": "reduce_cost", "text": "Cut cost" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }], "max_iterations": 1 }
            }),
            &alice_headers,
        ),
    )
    .await;
    let no_stage_id = no_stage_run["id"].as_str().unwrap();
    let (ns_st, ns_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{no_stage_id}/execute"),
            json!({}),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(ns_st, StatusCode::OK, "{ns_detail}");
    assert_eq!(ns_detail["run"]["status"], json!("failed"));
    assert!(ns_detail["run"]["fde_proposal_id"].is_null());
    assert!(ns_detail["proposal"].is_null());

    // P1-3: Broken baseline (0 completed cases) must never declare a winning candidate
    let broken_base_receipt = json!({
        "receiptId": "rcpt-broken-base",
        "receiptDigest": "a".repeat(64),
        "variants": [
            { "name": "baseline", "isBaseline": true },
            { "name": "cand-1", "isBaseline": false }
        ],
        "results": [
            { "caseName": "c1", "variantName": "baseline", "status": "blocked", "blockedReason": "egress_denied", "latencyMs": 100.0, "costUsd": 0.0 },
            { "caseName": "c1", "variantName": "cand-1", "status": "completed", "validation": { "passed": true }, "latencyMs": 100.0, "costUsd": 0.01 }
        ]
    });
    let goal = EvolveFleetGoal {
        kind: "improve_eval_score".to_string(),
        text: "Improve".to_string(),
        target_model: None,
    };
    let scored_broken = score_foundry_trial_receipt_tool(
        &broken_base_receipt,
        &goal,
        &default_constraints_for_goal(&goal),
    )
    .expect("score broken baseline");
    assert!(
        scored_broken.winning_variant_name.is_none(),
        "0-completed baseline must never produce a winning candidate"
    );

    // P2-2: MemoryStore validates insight severity matching Postgres CHECK constraint
    let bad_sev = state
        .create_evolve_fleet_insight(EvolveFleetInsight {
            id: Uuid::new_v4(),
            tenant_id: state.current_tenant_id(),
            run_id,
            node_id: None,
            iteration: 1,
            category: "test".to_string(),
            title: "Bad sev".to_string(),
            detail: "Invalid".to_string(),
            severity: "critical".to_string(),
            evidence_ref: json!({}),
            created_at: Utc::now(),
        })
        .await;
    assert!(bad_sev.is_err());

    let _ = first_prop_digest;
    handle.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_evolve_fleet_persists_and_enforces_forced_tenant_rls() {
    use sqlx::Executor;

    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap();
    let bootstrap_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .unwrap();
    run_migrations(&bootstrap_pool).await.unwrap();
    run_migrations(&bootstrap_pool).await.unwrap();

    for table in [
        "evolve_fleet_runs",
        "evolve_fleet_nodes",
        "evolve_fleet_insights",
        "evolve_fleet_artifacts",
    ] {
        let (rls_enabled, rls_forced): (bool, bool) = sqlx::query_as(
            "SELECT relrowsecurity, relforcerowsecurity
             FROM pg_class
             WHERE relname = $1",
        )
        .bind(table)
        .fetch_one(&bootstrap_pool)
        .await
        .unwrap();
        assert!(rls_enabled, "{table} must have ENABLE ROW LEVEL SECURITY");
        assert!(rls_forced, "{table} must have FORCE ROW LEVEL SECURITY");
    }

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "a"), (tenant_b, "b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(format!("PG Evolve Fleet Tenant {label}"))
            .bind(format!("pg-evolve-fleet-{label}-{}", tid.simple()))
            .execute(&bootstrap_pool)
            .await
            .expect("insert tenant");
    }

    let rls_role = format!(
        "evolve_fleet_rls_{}",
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
                 GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {rls_role};"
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
    let pool = sqlx::postgres::PgPoolOptions::new()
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
        .expect("connect NOBYPASSRLS pool");

    let (foundry_addr, _foundry_state, foundry_handle) =
        spawn_mock_evolve_foundry(3, true, "normal").await;

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    state.tenant_id = tenant_a;
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());

    let tenant_req =
        |method: &str, uri: &str, tid: Uuid, role: &str, subject: &str, body: Value| {
            Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .header("x-mdn-agents-tenant-id", tid.to_string())
                .header("x-mdn-agents-roles", role)
                .header("x-mdn-agents-subject", subject)
                .body(Body::from(body.to_string()))
                .unwrap()
        };

    // Provision org/team/provider/mcp in tenant A
    let org_a: Organization = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/organizations",
            tenant_a,
            "admin",
            "admin-a",
            json!({ "name": "Org A", "slug": format!("org-a-{}", &Uuid::new_v4().to_string()[..8]) }),
        ),
    )
    .await;
    let team_a: Team = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/organizations/{}/teams", org_a.id),
            tenant_a,
            "admin",
            "admin-a",
            json!({ "name": "Team A", "slug": format!("team-a-{}", &Uuid::new_v4().to_string()[..8]) }),
        ),
    )
    .await;
    let (grant_st, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/teams/{}/provider-access", team_a.id),
            tenant_a,
            "admin",
            "admin-a",
            json!({ "provider_name": "deepseek", "model_allowlist": ["deepseek-chat", "deepseek-flash"] }),
        ),
    )
    .await;
    assert_eq!(grant_st, StatusCode::OK);
    let (mem_st, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/organizations/{}/memberships", org_a.id),
            tenant_a,
            "admin",
            "admin-a",
            json!({ "user_id": "approver-a", "role": "approver", "team_id": team_a.id }),
        ),
    )
    .await;
    assert_eq!(mem_st, StatusCode::OK);
    let server_a: McpServerRecord = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            tenant_a,
            "admin",
            "admin-a",
            json!({
                "name": "foundry-a",
                "transport": "streamable_http",
                "config": { "endpoint": format!("http://{foundry_addr}/mcp"), "pinned_ontology": "MDNCompany" },
                "tool_allowlist": [
                    "ontology_inspect_workflow_revisions",
                    "ontology_check_model_clearance",
                    "ontology_trial_workflow_step",
                    "ontology_create_workflow_candidate_revision"
                ],
                "status": "active"
            }),
        ),
    )
    .await;

    // Create + execute run in tenant A over real Postgres NOBYPASSRLS
    let run_a: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/evolve/runs",
            tenant_a,
            "admin",
            "alice-a",
            json!({
                "target": { "mcp_server_id": server_a.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                "goal": { "kind": "reduce_cost", "text": "Cut cost on PG" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }], "max_iterations": 1 }
            }),
        ),
    )
    .await;
    let run_a_id = Uuid::parse_str(run_a["id"].as_str().unwrap()).unwrap();
    let sess_a_id = Uuid::parse_str(run_a["session_id"].as_str().unwrap()).unwrap();

    // P1-5: Verify zero split-brain session_loop_jobs created by Postgres trigger 0077
    let loop_job_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM session_loop_jobs WHERE tenant_id = $1 AND session_id = $2",
    )
    .bind(tenant_a)
    .bind(sess_a_id)
    .fetch_one(&bootstrap_pool)
    .await
    .unwrap();
    assert_eq!(
        loop_job_count, 0,
        "creating an evolve fleet run must not enqueue split-brain session_loop_jobs"
    );

    let detail_a: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/evolve/runs/{run_a_id}/execute"),
            tenant_a,
            "admin",
            "alice-a",
            json!({}),
        ),
    )
    .await;
    assert_eq!(detail_a["run"]["status"], json!("proposal_ready"));
    assert!(!detail_a["nodes"].as_array().unwrap().is_empty());
    assert!(!detail_a["insights"].as_array().unwrap().is_empty());
    assert!(!detail_a["artifacts"].as_array().unwrap().is_empty());

    // Cross-tenant isolation: Tenant B CANNOT see Tenant A's run, nodes, insights, or artifacts
    let (get_b_st, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/runs/{run_a_id}"))
            .header("x-mdn-agents-tenant-id", tenant_b.to_string())
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "admin-b")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(get_b_st, StatusCode::NOT_FOUND);

    // Direct SQL under NOBYPASSRLS role scoped to tenant_b sees 0 rows in all 4 tables
    let mut conn_b = pool.acquire().await.unwrap();
    conn_b
        .execute(format!("SET mandoforge.tenant_id = '{tenant_b}'").as_str())
        .await
        .unwrap();
    for table in [
        "evolve_fleet_runs",
        "evolve_fleet_nodes",
        "evolve_fleet_insights",
        "evolve_fleet_artifacts",
    ] {
        let visible_count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&mut *conn_b)
            .await
            .unwrap();
        assert_eq!(
            visible_count, 0,
            "NOBYPASSRLS tenant_b must see 0 rows in {table}"
        );
    }

    // Approve + apply-receipt atomically updates both fde_proposals and evolve_fleet_runs
    let prop_id = detail_a["proposal"]["id"].as_str().unwrap();
    let prop_digest = detail_a["proposal"]["artifact_digest"].as_str().unwrap();
    let (ap_st, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/approve"),
            tenant_a,
            "approver",
            "approver-a",
            json!({}),
        ),
    )
    .await;
    assert_eq!(ap_st, StatusCode::OK);
    let (apply_st, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/apply-receipt"),
            tenant_a,
            "admin",
            "alice-a",
            json!({
                "expected_artifact_digest": prop_digest,
                "outcome": "applied",
                "published_revision": 4
            }),
        ),
    )
    .await;
    assert_eq!(apply_st, StatusCode::OK);
    let run_after: Value = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/runs/{run_a_id}"))
            .header("x-mdn-agents-tenant-id", tenant_a.to_string())
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "alice-a")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(run_after["run"]["status"], json!("applied"));

    foundry_handle.abort();
    drop(conn_b);
    pool.close().await;
    let _ = bootstrap_pool
        .execute(format!("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {rls_role}; REVOKE USAGE ON SCHEMA public FROM {rls_role}; DROP ROLE IF EXISTS {rls_role};").as_str())
        .await;
}
