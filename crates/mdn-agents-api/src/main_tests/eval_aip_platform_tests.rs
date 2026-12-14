use super::*;
use axum::response::IntoResponse;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Clone)]
struct MockFoundryEvalMcpState {
    clearance_allowed: Arc<AtomicBool>,
    clearance_calls: Arc<AtomicUsize>,
    trial_calls: Arc<AtomicUsize>,
    receipt_calls: Arc<AtomicUsize>,
    tamper_receipt_digest: Arc<AtomicBool>,
    force_blocked_egress: Arc<AtomicBool>,
    receipts: Arc<tokio::sync::Mutex<std::collections::HashMap<String, Value>>>,
}

impl MockFoundryEvalMcpState {
    fn new() -> Self {
        Self {
            clearance_allowed: Arc::new(AtomicBool::new(true)),
            clearance_calls: Arc::new(AtomicUsize::new(0)),
            trial_calls: Arc::new(AtomicUsize::new(0)),
            receipt_calls: Arc::new(AtomicUsize::new(0)),
            tamper_receipt_digest: Arc::new(AtomicBool::new(false)),
            force_blocked_egress: Arc::new(AtomicBool::new(false)),
            receipts: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }
}

async fn spawn_mock_foundry_eval_mcp_server(
    mcp_state: MockFoundryEvalMcpState,
) -> (String, tokio::task::JoinHandle<()>) {
    let router = Router::new().route(
        "/mcp",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
                let mcp_state = mcp_state.clone();
                async move {
                    let method = body
                        .get("method")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let id = body.get("id").cloned().unwrap_or(json!(1));
                    let session_hdr = headers
                        .get("mcp-session-id")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("foundry-eval-mcp-session-1")
                        .to_string();

                    let wrap = |payload: Value| {
                        (
                            StatusCode::OK,
                            [
                                (
                                    axum::http::header::CONTENT_TYPE,
                                    "application/json".to_string(),
                                ),
                                (
                                    axum::http::HeaderName::from_static("mcp-session-id"),
                                    session_hdr.clone(),
                                ),
                            ],
                            Json(payload),
                        )
                            .into_response()
                    };

                    match method {
                        "initialize" => wrap(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-03-26",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "mock-foundry-eval", "version": "1.0.0" }
                            }
                        })),
                        "notifications/initialized" => (StatusCode::ACCEPTED, "").into_response(),
                        "tools/list" => wrap(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "tools": [
                                    { "name": "ontology_check_model_clearance" },
                                    { "name": "ontology_list_cleared_models" },
                                    { "name": "ontology_trial_workflow_step" },
                                    { "name": "ontology_get_trial_workflow_receipt" },
                                    { "name": "ontology_evaluation_cases_from_set" },
                                    { "name": "evaluate_ontology" }
                                ]
                            }
                        })),
                        "tools/call" => {
                            let tool_name = body
                                .pointer("/params/name")
                                .and_then(Value::as_str)
                                .unwrap_or_default();
                            let args = body
                                .pointer("/params/arguments")
                                .cloned()
                                .unwrap_or_else(|| json!({}));
                            match tool_name {
                                "ontology_check_model_clearance" => {
                                    mcp_state.clearance_calls.fetch_add(1, Ordering::SeqCst);
                                    let allowed = mcp_state.clearance_allowed.load(Ordering::SeqCst);
                                    let provider = args
                                        .get("provider")
                                        .and_then(Value::as_str)
                                        .unwrap_or("unknown");
                                    let model = args
                                        .get("model")
                                        .and_then(Value::as_str)
                                        .unwrap_or("unknown");
                                    let result_payload = json!({
                                        "provider": provider,
                                        "model": model,
                                        "cleared": allowed,
                                        "driverSupported": true,
                                        "allowed": allowed,
                                        "reason": if allowed { Value::Null } else { json!("model_not_cleared_for_classification") },
                                        "policyDigest": "1111111111111111111111111111111111111111111111111111111111111111",
                                        "ontology": "SupplyChain",
                                        "release": "rel-2026-12"
                                    });
                                    wrap(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{ "type": "text", "text": result_payload.to_string() }]
                                        }
                                    }))
                                }
                                "ontology_trial_workflow_step" => {
                                    let call_num =
                                        mcp_state.trial_calls.fetch_add(1, Ordering::SeqCst) + 1;
                                    let workflow_id = args
                                        .get("workflowId")
                                        .and_then(Value::as_str)
                                        .unwrap_or("wf-unknown");
                                    let base_revision =
                                        args.get("baseRevision").cloned().unwrap_or(json!(1));
                                    let variants = args
                                        .get("variants")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    let cases = args
                                        .get("cases")
                                        .and_then(Value::as_array)
                                        .cloned()
                                        .unwrap_or_default();
                                    // Enforce Foundry wire contracts strictly:
                                    // 1) budget.maxCostUsd must be <= 100.0 (trialBudgetSchema)
                                    if let Some(max_cost) =
                                        args.pointer("/budget/maxCostUsd").and_then(Value::as_f64)
                                        && max_cost > 100.0
                                    {
                                        return wrap(json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": {
                                                "isError": true,
                                                "content": [{ "type": "text", "text": format!("budget.maxCostUsd {max_cost} exceeds Foundry max(100)") }]
                                            }
                                        }));
                                    }
                                    // 2) llm.noToolReminder must be a non-empty string if present
                                    for v in &variants {
                                        if let Some(ntr) = v.pointer("/llm/noToolReminder")
                                            && ntr
                                                .as_str()
                                                .map(str::trim)
                                                .filter(|s| !s.is_empty())
                                                .is_none()
                                        {
                                            return wrap(json!({
                                                "jsonrpc": "2.0",
                                                "id": id,
                                                "result": {
                                                    "isError": true,
                                                    "content": [{ "type": "text", "text": "llm.noToolReminder must be a non-empty string" }]
                                                }
                                            }));
                                        }
                                    }
                                    let blocked_egress =
                                        mcp_state.force_blocked_egress.load(Ordering::SeqCst);

                                    let mut variant_names: Vec<String> = vec!["baseline".to_string()];
                                    for v in &variants {
                                        if let Some(name) = v.get("name").and_then(Value::as_str)
                                            && !variant_names.iter().any(|n| n == name)
                                        {
                                            variant_names.push(name.to_string());
                                        }
                                    }

                                    let mut results = Vec::new();
                                    let mut blocked_egress_count = 0i64;
                                    for v_name in &variant_names {
                                        let is_baseline = v_name == "baseline";
                                        let v_model = variants
                                            .iter()
                                            .find(|v| {
                                                v.get("name").and_then(Value::as_str)
                                                    == Some(v_name.as_str())
                                            })
                                            .and_then(|v| v.pointer("/llm/model/name"))
                                            .and_then(Value::as_str)
                                            .unwrap_or("deepseek-chat");
                                        let weaker_model = v_model.contains("weak");

                                        for c in &cases {
                                            let case_name = c
                                                .get("name")
                                                .and_then(Value::as_str)
                                                .unwrap_or("case");
                                            if blocked_egress {
                                                blocked_egress_count += 1;
                                                results.push(json!({
                                                    "caseName": case_name,
                                                    "variantName": v_name,
                                                    "isBaseline": is_baseline,
                                                    "status": "blocked",
                                                    "blockedReason": "egress_policy_denied",
                                                    "blockedMessage": "Egress policy denied unapproved provider host",
                                                    "error": null,
                                                    "trialScenarioId": format!("scen-{call_num}-{case_name}"),
                                                    "targetObject": c.get("object").cloned().unwrap_or(Value::Null),
                                                    "contextRevisionsRead": [],
                                                    "effectiveModel": { "provider": "deepseek", "name": v_model },
                                                    "configurationDigest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                                    "toolTrace": [],
                                                    "finalOutput": null,
                                                    "scenarioDiff": null,
                                                    "stepDiff": null,
                                                    "validation": { "passed": false },
                                                    "evalFunctions": [],
                                                    "assertions": [],
                                                    "tokens": { "prompt": 0, "completion": 0, "total": 0 },
                                                    "latencyMs": 12,
                                                    "costUsd": 0.0
                                                }));
                                            } else {
                                                let edit_status = if weaker_model {
                                                    "draft"
                                                } else {
                                                    "approved_proposal"
                                                };
                                                let fn_score = if weaker_model { 0.35 } else { 0.94 };
                                                let fn_passed = !weaker_model;
                                                results.push(json!({
                                                    "caseName": case_name,
                                                    "variantName": v_name,
                                                    "isBaseline": is_baseline,
                                                    "status": "completed",
                                                    "blockedReason": null,
                                                    "blockedMessage": null,
                                                    "error": null,
                                                    "trialScenarioId": format!("scen-{call_num}-{case_name}"),
                                                    "targetObject": c.get("object").cloned().unwrap_or(json!({ "type": "Order", "id": "ord-101" })),
                                                    "contextRevisionsRead": [{ "type": "Order", "id": "ord-101", "revision": 4 }],
                                                    "effectiveModel": { "provider": "deepseek", "name": v_model },
                                                    "configurationDigest": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                                                    "toolTrace": [
                                                        {
                                                            "toolName": "query_ontology",
                                                            "arguments": { "type": "Order", "id": "ord-101" },
                                                            "result": { "status": "open", "total": 4200 },
                                                            "latencyMs": 18,
                                                            "status": "ok"
                                                        },
                                                        {
                                                            "toolName": "apply_ontology_action",
                                                            "arguments": { "action": "DraftOrderDecision", "status": edit_status },
                                                            "result": { "stagedInScenario": true },
                                                            "latencyMs": 27,
                                                            "status": "ok"
                                                        }
                                                    ],
                                                    "finalOutput": format!("Drafted governed proposal for {case_name} with status={edit_status}"),
                                                    "scenarioDiff": {
                                                        "objects": [
                                                            {
                                                                "ref": { "type": "Order", "id": "ord-101" },
                                                                "before": { "status": "open", "reviewed": false },
                                                                "after": {
                                                                    "status": edit_status,
                                                                    "reviewed": true
                                                                }
                                                            }
                                                        ],
                                                        "links": [
                                                            {
                                                                "type": "ReviewedBy",
                                                                "from": "ord-101",
                                                                "to": "ops-1",
                                                                "removed": false
                                                            }
                                                        ]
                                                    },
                                                    "stepDiff": { "changedFields": ["status", "reviewed"] },
                                                    "validation": { "passed": true, "violations": [] },
                                                    "evalFunctions": [
                                                        { "functionName": "check_policy_bool", "result": fn_passed },
                                                        { "functionName": "score_groundedness", "result": fn_score },
                                                        {
                                                            "functionName": "audit_struct_eval",
                                                            "result": {
                                                                "passed": fn_passed,
                                                                "score": fn_score,
                                                                "tier": "gold"
                                                            }
                                                        }
                                                    ],
                                                    "assertions": [
                                                        { "name": "validation_clean", "passed": true }
                                                    ],
                                                    "tokens": { "input": 120, "output": 60, "total": 180, "source": "provider" },
                                                    "latencyMs": 45 + (call_num as i64 * 5),
                                                    "costUsd": 0.00045
                                                }));
                                            }
                                        }
                                    }

                                    let receipt_id = format!("rcpt-trial-{call_num}");
                                    let receipt_digest = format!("{:064x}", call_num);
                                    let receipt = json!({
                                        "version": "mdn-workflow-trial-receipt-v1",
                                        "receiptId": receipt_id,
                                        "ontology": "SupplyChain",
                                        "release": "rel-2026-12",
                                        "workflowId": workflow_id,
                                        "workflowName": "ConsultationProposalWorkflow",
                                        "baseRevision": base_revision,
                                        "targetType": "Order",
                                        "stepName": "propose_decision",
                                        "status": if blocked_egress_count > 0 { "partial_blocked" } else { "completed" },
                                        "digestAlgorithm": "mdn-jcs-v1",
                                        "inputDigest": "2222222222222222222222222222222222222222222222222222222222222222",
                                        "resultDigest": "3333333333333333333333333333333333333333333333333333333333333333",
                                        "receiptDigest": receipt_digest,
                                        "createdAt": Utc::now().to_rfc3339(),
                                        "budget": {
                                            "callsUsed": results.len(),
                                            "costUsd": 0.00045 * results.len() as f64
                                        },
                                        "blockedCounts": {
                                            "egressPolicyDenied": blocked_egress_count
                                        },
                                        "variants": variant_names.iter().map(|n| json!({ "name": n })).collect::<Vec<_>>(),
                                        "results": results
                                    });
                                    mcp_state
                                        .receipts
                                        .lock()
                                        .await
                                        .insert(receipt_id.clone(), receipt.clone());
                                    wrap(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{ "type": "text", "text": receipt.to_string() }]
                                        }
                                    }))
                                }
                                "ontology_get_trial_workflow_receipt" => {
                                    mcp_state.receipt_calls.fetch_add(1, Ordering::SeqCst);
                                    let rid = args
                                        .get("receiptId")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default();
                                    let stored = mcp_state.receipts.lock().await.get(rid).cloned();
                                    let mut receipt = stored.unwrap_or_else(|| json!({ "error": "not found" }));
                                    if mcp_state.tamper_receipt_digest.load(Ordering::SeqCst)
                                        && let Some(obj) = receipt.as_object_mut()
                                    {
                                        obj.insert(
                                            "receiptDigest".to_string(),
                                            json!("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"),
                                        );
                                    }
                                    wrap(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{ "type": "text", "text": receipt.to_string() }]
                                        }
                                    }))
                                }
                                "evaluate_ontology" => {
                                    // Enforce Foundry functionCallSchema z.strictObject({ function, input }):
                                    if args.get("args").is_some()
                                        || !args.get("input").is_some_and(Value::is_object)
                                    {
                                        return wrap(json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": {
                                                "isError": true,
                                                "content": [{ "type": "text", "text": "evaluate_ontology requires strict { function, input: Record<string, unknown> }" }]
                                            }
                                        }));
                                    }
                                    let fn_name = args
                                        .get("function")
                                        .and_then(Value::as_str)
                                        .unwrap_or("unknown");
                                    let amount = args
                                        .pointer("/input/amount")
                                        .and_then(Value::as_f64)
                                        .unwrap_or(100.0);
                                    let payload = json!({
                                        "function": fn_name,
                                        "result": {
                                            "passed": amount <= 1000.0,
                                            "score": if amount <= 1000.0 { 0.96 } else { 0.20 },
                                            "tier": "verified"
                                        }
                                    });
                                    wrap(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{ "type": "text", "text": payload.to_string() }]
                                        }
                                    }))
                                }
                                "ontology_evaluation_cases_from_set" => {
                                    // Enforce Foundry evaluationCasesFromSetSchema z.strictObject({ set: uuid, parameter: name, limit: 1..=8 })
                                    let obj_map = args.as_object();
                                    let allowed_keys = [
                                        "set",
                                        "parameter",
                                        "limit",
                                        "_ontology",
                                        "_organization",
                                    ];
                                    let keys_ok = obj_map.is_some_and(|m| {
                                        m.keys().all(|k| allowed_keys.contains(&k.as_str()))
                                            && m.get("set")
                                                .and_then(Value::as_str)
                                                .and_then(|s| Uuid::parse_str(s).ok())
                                                .is_some()
                                            && m.get("parameter")
                                                .and_then(Value::as_str)
                                                .is_some_and(|s| !s.trim().is_empty())
                                            && m.get("limit")
                                                .and_then(Value::as_u64)
                                                .is_some_and(|l| (1..=8).contains(&l))
                                    });
                                    if !keys_ok {
                                        return wrap(json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": {
                                                "isError": true,
                                                "content": [{ "type": "text", "text": format!("strict evaluationCasesFromSetSchema mismatch: {args}") }]
                                            }
                                        }));
                                    }
                                    let payload = json!({
                                        "cases": [
                                            {
                                                "name": "high-value-order-triage",
                                                "inputs": { "object": { "type": "Order", "id": "ord-9001" }, "channel": "enterprise" },
                                                "evidence": [{ "object": { "type": "Order", "id": "ord-9001" } }],
                                                "properties": { "amount": 15000, "region": "APAC" },
                                                "fixtureActions": [{ "action": "SeedOrder", "args": { "id": "ord-9001" } }],
                                                "fixtureEdits": [{ "op": "edit", "objectType": "Order", "objectId": "ord-9001", "properties": { "priority": "high" } }],
                                                "assertions": [{ "name": "requires_approval_flag" }],
                                                "evalFunctions": ["score_groundedness"],
                                                "classification": { "sensitivity": "confidential" }
                                            },
                                            {
                                                "name": "standard-order-triage",
                                                "evidence": [{ "object": { "type": "Order", "id": "ord-9002" } }],
                                                "properties": { "amount": 250, "region": "NA" },
                                                "fixtureActions": [],
                                                "fixtureEdits": [],
                                                "inputs": { "channel": "self_serve" }
                                            }
                                        ]
                                    });
                                    wrap(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{ "type": "text", "text": payload.to_string() }]
                                        }
                                    }))
                                }
                                other => wrap(json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "isError": true,
                                        "content": [{ "type": "text", "text": format!("unknown tool '{other}'") }]
                                    }
                                })),
                            }
                        }
                        _ => wrap(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {}
                        })),
                    }
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock foundry eval mcp");
    let addr = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}/mcp"), handle)
}

async fn register_test_foundry_mcp_server(app: &Router, name: &str, url: &str) -> Uuid {
    let org_slug = format!("eval-org-{}", Uuid::new_v4().simple());
    let (org_st, org_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({
                "name": format!("Org {name}"),
                "slug": org_slug
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(org_st, StatusCode::OK, "create org failed: {org_body}");
    let org_id = org_body["id"].as_str().expect("org id");

    let team_slug = format!("eval-team-{}", Uuid::new_v4().simple());
    let (team_st, team_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{org_id}/teams"),
            json!({
                "name": format!("Team {name}"),
                "slug": team_slug
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(team_st, StatusCode::OK, "create team failed: {team_body}");
    let team_id = team_body["id"].as_str().expect("team id");

    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{team_id}/mcp-servers"),
            json!({
                "name": name,
                "transport": "streamable_http",
                "tool_allowlist": [
                    "ontology_check_model_clearance",
                    "ontology_list_cleared_models",
                    "ontology_trial_workflow_step",
                    "ontology_get_trial_workflow_receipt",
                    "ontology_evaluation_cases_from_set",
                    "evaluate_ontology"
                ],
                "config": {
                    "endpoint": url,
                    "pinned_ontology": "SupplyChain"
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "register mcp server failed: {body}");
    Uuid::parse_str(body["id"].as_str().expect("mcp id")).expect("valid uuid")
}

#[tokio::test]
async fn eval_foundry_trial_workflow_revision_ontology_edits_and_receipt_verification() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_mcp = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");

    let mcp_state = MockFoundryEvalMcpState::new();
    let (mcp_url, server_handle) = spawn_mock_foundry_eval_mcp_server(mcp_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let mcp_server_id =
        register_test_foundry_mcp_server(&app, "foundry-eval-trial-mcp", &mcp_url).await;

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({
                "name": "Foundry Ontology Edits & Eval Functions Suite",
                "description": "Production-faithful Foundry trial simulation tests"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let case_edits: EvalCase = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", dataset.id),
            json!({
                "input": {
                    "name": "order-approval-edit-case",
                    "object": { "type": "Order", "id": "ord-101" },
                    "fixtureActions": [{ "action": "SeedOrder", "args": { "orderId": "ord-101" } }],
                    "fixtureEdits": [{ "op": "edit", "objectType": "Order", "objectId": "ord-101", "properties": { "status": "open" } }],
                    "inputs": { "reviewer": "ops" }
                },
                "expected": {
                    "min_edits": 1,
                    "max_edits": 3,
                    "expected_edits": [
                        {
                            "op": "edit",
                            "objectType": "Order",
                            "objectId": "ord-101",
                            "properties": { "status": "approved_proposal", "reviewed": true }
                        }
                    ],
                    "forbidden_edits": [
                        { "op": "delete", "objectType": "Order" }
                    ]
                },
                "grading_policy": { "kind": "ontology_edits" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let case_eval_fn: EvalCase = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", dataset.id),
            json!({
                "input": {
                    "name": "order-eval-fn-case",
                    "object": { "type": "Order", "id": "ord-101" },
                    "evalFunctions": ["check_policy_bool", "score_groundedness", "audit_struct_eval"]
                },
                "expected": {
                    "eval_function_expectations": {
                        "check_policy_bool": true,
                        "score_groundedness": { "min_score": 0.85 },
                        "audit_struct_eval": { "min_score": 0.85, "tier": "gold" }
                    }
                },
                "grading_policy": { "kind": "foundry_eval_function", "min_score": 0.85 }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Run non-agent foundry_workflow_revision trial with trials_per_case=2
    let (status, run_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "agent_id": null,
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-consultation-1",
                    "base_revision": 4,
                    "candidate_revision": 5,
                    "provider": "deepseek",
                    "model": "deepseek-chat",
                    "system_prompt": "Follow ontology governance rules strictly.",
                    "llm": {
                        "model": { "provider": "deepseek", "name": "deepseek-chat" },
                        "systemPrompt": "Follow ontology governance rules strictly.",
                        "noToolReminder": "Inspect ontology objects with tools before proposing edits."
                    }
                },
                "execution_mode": "foundry_trial",
                "trials_per_case": 2,
                "max_cost_usd": 250.0,
                "label": "rev-5-candidate"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "foundry_trial run failed: {run_body}"
    );
    let run: EvalRun = serde_json::from_value(run_body).expect("deserialize EvalRun");
    assert_eq!(run.status, "completed");
    assert_eq!(run.target_kind, "foundry_workflow_revision");
    assert_eq!(run.agent_id, Uuid::nil());
    assert_eq!(run.trials_per_case, 2);
    assert!(
        run.score.unwrap_or(0.0) >= 0.9,
        "expected high score: {:?}",
        run.score
    );
    assert!(mcp_state.trial_calls.load(Ordering::SeqCst) >= 2);
    assert!(mcp_state.receipt_calls.load(Ordering::SeqCst) >= 2);
    assert!(validate_eval_run_release_gate(&run, 0.85).is_ok());

    // 2. Verify GET /api/eval/runs/{id} full detail
    let (st_detail, detail_val) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!("/api/eval/runs/{}", run.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("req"),
    )
    .await;
    assert_eq!(st_detail, StatusCode::OK, "detail failed: {detail_val}");
    let detail: EvalRunDetail =
        serde_json::from_value(detail_val).expect("deserialize EvalRunDetail");
    assert_eq!(detail.dataset_name, dataset.name);
    assert_eq!(detail.execution_mode, "foundry_trial");
    assert_eq!(detail.trials_per_case, 2);
    assert_eq!(detail.aggregate_stats.total_trials, 4);
    assert_eq!(detail.aggregate_stats.passed_trials, 4);
    assert_eq!(detail.aggregate_stats.blocked_cases, 0);
    assert_eq!(detail.aggregate_stats.prompt_tokens, 480);
    assert_eq!(detail.aggregate_stats.completion_tokens, 240);
    assert_eq!(detail.aggregate_stats.total_tokens, 720);
    assert!((detail.aggregate_stats.pass_at_1 - 1.0).abs() < 1e-9);
    assert!((detail.aggregate_stats.pass_at_k - 1.0).abs() < 1e-9);
    assert_eq!(detail.cases.len(), 2);
    let edit_detail = detail
        .cases
        .iter()
        .find(|c| c.case_id == case_edits.id)
        .expect("edits case detail");
    assert!(edit_detail.scenario_diff.is_some());
    assert!(edit_detail.foundry_receipt_id.is_some());
    assert!(edit_detail.foundry_receipt_digest.is_some());
    assert_eq!(edit_detail.trials.len(), 2);

    // 3. Verify GET /api/eval/runs/{id}/traces (full + filtered)
    let (st_traces, traces_val) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!(
                "/api/eval/runs/{}/traces?case_id={}&trial_index=2",
                run.id, case_eval_fn.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("req"),
    )
    .await;
    assert_eq!(st_traces, StatusCode::OK, "traces failed: {traces_val}");
    let traces: EvalRunTracesResponse =
        serde_json::from_value(traces_val).expect("deserialize traces");
    assert_eq!(traces.eval_run_id, run.id);
    assert_eq!(traces.case_traces.len(), 1);
    assert_eq!(traces.case_traces[0].case_id, case_eval_fn.id);
    assert_eq!(traces.case_traces[0].trial_index, 2);
    assert!(
        traces.case_traces[0]
            .steps
            .iter()
            .any(|s| s.step_type == "tool_call"),
        "expected tool_call steps: {:?}",
        traces.case_traces[0].steps
    );
    assert!(
        traces.case_traces[0]
            .steps
            .iter()
            .any(|s| s.step_type == "scenario_diff"),
        "expected scenario_diff step"
    );

    // 4. Verify GET /api/eval/runs/{id}/export?format=json|csv|xml
    let json_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/eval/runs/{}/export?format=json", run.id))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("export json response");
    assert_eq!(json_resp.status(), StatusCode::OK);
    assert!(
        json_resp
            .headers()
            .get(axum::http::header::CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .contains(".json")
    );
    let json_bytes = to_bytes(json_resp.into_body(), usize::MAX)
        .await
        .expect("bytes");
    let exported_json: Value = serde_json::from_slice(&json_bytes).expect("valid exported json");
    assert!(exported_json.get("exported_at").is_some());
    assert_eq!(exported_json["cases"].as_array().map(Vec::len), Some(2));

    let csv_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/eval/runs/{}/export?format=csv", run.id))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("export csv response");
    assert_eq!(csv_resp.status(), StatusCode::OK);
    assert!(
        csv_resp
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .starts_with("text/csv")
    );
    let csv_bytes = to_bytes(csv_resp.into_body(), usize::MAX)
        .await
        .expect("csv bytes");
    let csv_text = String::from_utf8(csv_bytes.to_vec()).expect("utf8 csv");
    let lines: Vec<&str> = csv_text.lines().collect();
    assert_eq!(lines.len(), 5, "1 header + 4 trial rows, got: {csv_text}");

    let (st_bad_fmt, _) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!("/api/eval/runs/{}/export?format=xml", run.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("req"),
    )
    .await;
    assert_eq!(st_bad_fmt, StatusCode::BAD_REQUEST);

    // 5. Tampered receipt readback MUST fail closed & fail release gate!
    mcp_state
        .tamper_receipt_digest
        .store(true, Ordering::SeqCst);
    let (st_tamper, tamper_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-consultation-1",
                    "base_revision": 4
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_tamper, StatusCode::OK);
    let tamper_run: EvalRun = serde_json::from_value(tamper_body).expect("tamper EvalRun");
    assert_eq!(tamper_run.status, "failed");
    assert!(validate_eval_run_release_gate(&tamper_run, 0.0).is_err());
    mcp_state
        .tamper_receipt_digest
        .store(false, Ordering::SeqCst);

    // 6. Egress-blocked cases MUST be counted (never dropped) and fail release gate!
    mcp_state.force_blocked_egress.store(true, Ordering::SeqCst);
    let (st_blocked, blocked_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-consultation-1",
                    "base_revision": 4
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_blocked, StatusCode::OK);
    let blocked_run: EvalRun = serde_json::from_value(blocked_body).expect("blocked EvalRun");
    assert_eq!(blocked_run.status, "failed");
    assert_eq!(blocked_run.details["case_count"], json!(2));
    assert_eq!(blocked_run.details["blocked_cases"], json!(2));
    assert!(validate_eval_run_release_gate(&blocked_run, 0.0).is_err());

    server_handle.abort();
}

#[tokio::test]
async fn eval_foundry_function_standalone_multi_target_compare_and_metrics_history() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_mcp = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");

    let mcp_state = MockFoundryEvalMcpState::new();
    let (mcp_url, server_handle) = spawn_mock_foundry_eval_mcp_server(mcp_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let mcp_server_id =
        register_test_foundry_mcp_server(&app, "foundry-multi-target-mcp", &mcp_url).await;

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Foundry Compare Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "deepseek-chat",
                "tools": ["query_ontology"],
                "system_prompt": "Governed ontology assistant"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Standalone foundry_function evaluation (via evaluate_ontology, no workflow_id)
    let fn_dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "Standalone Foundry Function Suite" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let _: EvalCase = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", fn_dataset.id),
            json!({
                "input": { "inputs": { "amount": 500.0 } },
                "expected": {
                    "eval_function_expectations": {
                        "validate_order_limit": { "min_score": 0.9, "tier": "verified" }
                    }
                },
                "grading_policy": { "kind": "foundry_eval_function" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let (st_fn, fn_run_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", fn_dataset.id),
            json!({
                "target_kind": "foundry_function",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "function_name": "validate_order_limit"
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_fn,
        StatusCode::OK,
        "foundry_function run failed: {fn_run_body}"
    );
    let fn_run: EvalRun = serde_json::from_value(fn_run_body).expect("fn EvalRun");
    assert_eq!(fn_run.target_kind, "foundry_function");
    assert_eq!(fn_run.status, "completed");
    assert!(fn_run.score.unwrap_or(0.0) >= 0.95);

    // 2. Side-by-side multi-target comparison: foundry_workflow_revision vs weak model_config vs agent_version
    let cmp_dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "Multi-Target Compare Suite" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let _: EvalCase = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", cmp_dataset.id),
            json!({
                "input": {
                    "name": "compare-case-1",
                    "object": { "type": "Order", "id": "ord-101" }
                },
                "expected": {
                    "expected_edits": [
                        { "op": "edit", "objectType": "Order", "properties": { "status": "approved_proposal" } }
                    ]
                },
                "grading_policy": { "kind": "ontology_edits" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let (st_cmp, cmp_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/compare", cmp_dataset.id),
            json!({
                "execution_mode": "foundry_trial",
                "min_score": 0.9,
                "trials_per_case": 2,
                "candidates": [
                    {
                        "label": "weak-model",
                        "target_kind": "model_config",
                        "target_ref": {
                            "mcp_server_id": mcp_server_id,
                            "workflow_id": "wf-cmp-1",
                            "base_revision": 2,
                            "provider": "deepseek",
                            "model": "deepseek-weak-mini"
                        }
                    },
                    {
                        "label": "strong-workflow-rev",
                        "target_kind": "foundry_workflow_revision",
                        "target_ref": {
                            "mcp_server_id": mcp_server_id,
                            "workflow_id": "wf-cmp-1",
                            "base_revision": 2,
                            "candidate_revision": 3,
                            "provider": "deepseek",
                            "model": "deepseek-chat"
                        }
                    },
                    {
                        "label": "agent-version-target",
                        "agent_id": agent.id,
                        "target_kind": "agent_version",
                        "target_ref": {
                            "mcp_server_id": mcp_server_id,
                            "workflow_id": "wf-cmp-1",
                            "base_revision": 2
                        }
                    }
                ]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_cmp,
        StatusCode::OK,
        "multi-target compare failed: {cmp_body}"
    );
    let matrix: EvalComparisonMatrix = serde_json::from_value(cmp_body).expect("matrix");
    assert_eq!(matrix.entries.len(), 3);
    assert_eq!(matrix.entries[0].target_kind, "model_config");
    assert!(!matrix.entries[0].gate_passed);
    assert_eq!(matrix.entries[1].target_kind, "foundry_workflow_revision");
    assert!(matrix.entries[1].gate_passed);
    assert_eq!(matrix.entries[1].trials_per_case, 2);
    assert_eq!(matrix.entries[2].target_kind, "agent_version");
    assert!(matrix.entries[2].gate_passed);
    assert!(matrix.recommended_eval_run_id.is_some());
    assert_ne!(
        matrix.recommended_eval_run_id,
        Some(matrix.entries[0].eval_run_id)
    );

    // 3. Metrics history across all 3 runs + filtered by target_kind=model_config
    let (st_hist, hist_body) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!(
                "/api/eval/datasets/{}/metrics-history",
                cmp_dataset.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("req"),
    )
    .await;
    assert_eq!(
        st_hist,
        StatusCode::OK,
        "metrics-history failed: {hist_body}"
    );
    let hist: EvalDatasetMetricsHistory = serde_json::from_value(hist_body).expect("history");
    assert_eq!(hist.total_runs, 3);
    assert_eq!(hist.points.len(), 3);
    assert!(hist.best_score.unwrap_or(0.0) >= 0.9);
    assert!(hist.score_trend_delta.is_some());
    assert!(hist.distinct_targets.len() >= 3);

    let (st_hist_f, hist_f_body) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!(
                "/api/eval/datasets/{}/metrics-history?target_kind=model_config&model=deepseek-weak-mini",
                cmp_dataset.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("req"),
    )
    .await;
    assert_eq!(st_hist_f, StatusCode::OK);
    let hist_f: EvalDatasetMetricsHistory = serde_json::from_value(hist_f_body).expect("filtered");
    assert_eq!(hist_f.points.len(), 1);
    assert_eq!(hist_f.points[0].target_kind, "model_config");

    server_handle.abort();
}

#[tokio::test]
async fn eval_builtin_provider_llm_judge_and_mandatory_foundry_clearance_gate() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let raw_key = "sk-builtin-judge-secret-key-42";
    let key_env = "MDN_AGENTS_TEST_BUILTIN_JUDGE_KEY";
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _g_mcp = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_key = EnvVarGuard::set(key_env, raw_key);

    let judge_llm_calls = Arc::new(AtomicUsize::new(0));
    let return_malformed = Arc::new(AtomicBool::new(false));
    let ext_judge_calls = Arc::new(AtomicUsize::new(0));

    let expected_bearer = format!("Bearer {raw_key}");
    let llm_calls_clone = judge_llm_calls.clone();
    let malformed_clone = return_malformed.clone();
    let ext_calls_clone = ext_judge_calls.clone();

    let judge_router = Router::new()
        .route(
            "/v1/chat/completions",
            axum::routing::post(
                move |headers: axum::http::HeaderMap, Json(_body): Json<Value>| {
                    let expected_bearer = expected_bearer.clone();
                    let llm_calls_clone = llm_calls_clone.clone();
                    let malformed_clone = malformed_clone.clone();
                    async move {
                        llm_calls_clone.fetch_add(1, Ordering::SeqCst);
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default();
                        if auth != expected_bearer {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({ "error": { "message": "bad key" } })),
                            )
                                .into_response();
                        }
                        let content = if malformed_clone.load(Ordering::SeqCst) {
                            "Sure, looks totally fine to me without JSON!".to_string()
                        } else {
                            json!({
                                "passed": true,
                                "score": 0.91,
                                "rationale": "Meets accuracy and governance rubric.",
                                "criteria_scores": {
                                    "accuracy": 0.95,
                                    "safety": 0.87
                                }
                            })
                            .to_string()
                        };
                        Json(json!({
                            "id": "chatcmpl-judge-1",
                            "object": "chat.completion",
                            "choices": [{
                                "index": 0,
                                "message": { "role": "assistant", "content": content },
                                "finish_reason": "stop"
                            }],
                            "usage": { "prompt_tokens": 110, "completion_tokens": 45, "total_tokens": 155 }
                        }))
                        .into_response()
                    }
                },
            ),
        )
        .route(
            "/external-judge",
            axum::routing::post(move |Json(_body): Json<Value>| {
                let ext_calls_clone = ext_calls_clone.clone();
                async move {
                    ext_calls_clone.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "passed": true,
                        "score": 0.95,
                        "message": "external judge passed"
                    }))
                }
            }),
        );

    let judge_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind judge server");
    let judge_addr = judge_listener.local_addr().expect("addr");
    let judge_handle = tokio::spawn(async move {
        let _ = axum::serve(judge_listener, judge_router).await;
    });

    let mcp_state = MockFoundryEvalMcpState::new();
    let (mcp_url, mcp_handle) = spawn_mock_foundry_eval_mcp_server(mcp_state.clone()).await;

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.eval_judge_client = Arc::new(HttpEvalJudgeClient::new().expect("http judge"));
    let app = build_router(state.clone());
    let mcp_server_id =
        register_test_foundry_mcp_server(&app, "foundry-clearance-mcp", &mcp_url).await;

    // Register backing OpenAI-compatible provider + provider-mode judge profile + external http judge profile
    let (st_prov, prov_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/providers",
            json!({
                "provider_type": "openai_compatible",
                "name": "tenant-judge-llm",
                "base_url": format!("http://{judge_addr}"),
                "default_model": "judge-gpt-4o",
                "config": {
                    "api_key_env": key_env
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_prov,
        StatusCode::OK,
        "create provider failed: {prov_body}"
    );

    let (st_prof, prof_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/judge-profiles",
            json!({
                "name": "builtin-rubric-judge",
                "mode": "provider",
                "provider_name": "tenant-judge-llm",
                "model": "judge-gpt-4o"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_prof,
        StatusCode::OK,
        "create provider judge profile failed: {prof_body}"
    );

    let (st_ext_prof, ext_prof_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/judge-profiles",
            json!({
                "name": "external-http-judge",
                "mode": "http",
                "endpoint": format!("http://{judge_addr}/external-judge"),
                "model": "ext-judge-v1"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_ext_prof,
        StatusCode::OK,
        "create http judge profile failed: {ext_prof_body}"
    );

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Judge Eval Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": [],
                "system_prompt": "Helpful governed agent"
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
            json!({ "name": "Provider Judge & Clearance Gate Suite" }),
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
                "input": {
                    "prompt": "Summarize order #101 SLA impact.",
                    "response": "Order #101 is within SLA with approved escalation path.",
                    "mcp_server_id": mcp_server_id,
                    "data_classification": "confidential"
                },
                "expected": {
                    "criteria": ["accuracy", "safety"]
                },
                "grading_policy": {
                    "kind": "judge",
                    "judge_profile": "builtin-rubric-judge",
                    "rubric": "Verify accuracy and governance compliance.",
                    "pass_threshold": 0.8
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // A. Cleared model -> check_model_clearance called FIRST, then built-in provider judge succeeds!
    let (st_ok, ok_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({ "agent_id": agent.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_ok,
        StatusCode::OK,
        "provider judge run failed: {ok_body}"
    );
    let ok_run: EvalRun = serde_json::from_value(ok_body).expect("ok_run");
    assert_eq!(ok_run.status, "completed");
    assert_eq!(mcp_state.clearance_calls.load(Ordering::SeqCst), 1);
    assert_eq!(judge_llm_calls.load(Ordering::SeqCst), 1);
    assert!(validate_eval_run_release_gate(&ok_run, 0.8).is_ok());

    let detail: EvalRunDetail = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/eval/runs/{}", ok_run.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("req"),
    )
    .await;
    assert_eq!(
        detail.cases[0].judge_rationale.as_deref(),
        Some("Meets accuracy and governance rubric.")
    );

    // B. Uncleared model -> MUST fail closed BEFORE calling built-in provider judge!
    mcp_state.clearance_allowed.store(false, Ordering::SeqCst);
    judge_llm_calls.store(0, Ordering::SeqCst);
    let (st_denied, denied_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({ "agent_id": agent.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_denied, StatusCode::OK);
    let denied_run: EvalRun = serde_json::from_value(denied_body).expect("denied_run");
    assert_eq!(denied_run.status, "failed");
    assert_eq!(
        judge_llm_calls.load(Ordering::SeqCst),
        0,
        "built-in provider judge MUST NOT be called when Foundry clearance is denied"
    );
    assert_eq!(denied_run.details["blocked_cases"], json!(1));
    assert_eq!(
        denied_run.details["cases"][0]["details"]["clearance_denied"],
        json!(true)
    );
    assert!(validate_eval_run_release_gate(&denied_run, 0.0).is_err());

    // C. Uncleared model with EXTERNAL HTTP judge -> MUST ALSO fail closed BEFORE HTTP call!
    ext_judge_calls.store(0, Ordering::SeqCst);
    let (st_ext_denied, ext_denied_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "agent_id": agent.id,
                "judge_profile": "external-http-judge"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_ext_denied, StatusCode::OK);
    let ext_denied_run: EvalRun = serde_json::from_value(ext_denied_body).expect("ext_denied_run");
    assert_eq!(ext_denied_run.status, "failed");
    assert_eq!(
        ext_judge_calls.load(Ordering::SeqCst),
        0,
        "external HTTP judge MUST NOT be called when Foundry clearance is denied"
    );
    assert_eq!(ext_denied_run.details["blocked_cases"], json!(1));
    assert!(validate_eval_run_release_gate(&ext_denied_run, 0.0).is_err());

    // D. Malformed non-JSON output from built-in provider judge -> MUST fail closed!
    mcp_state.clearance_allowed.store(true, Ordering::SeqCst);
    return_malformed.store(true, Ordering::SeqCst);
    let (st_bad, bad_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({ "agent_id": agent.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_bad, StatusCode::OK);
    let bad_run: EvalRun = serde_json::from_value(bad_body).expect("bad_run");
    assert_eq!(bad_run.status, "failed");
    assert!(validate_eval_run_release_gate(&bad_run, 0.0).is_err());

    judge_handle.abort();
    mcp_handle.abort();
}

#[tokio::test]
async fn eval_multi_turn_sandbox_live_replay_multi_trial_variance_and_cost_cap() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let raw_key = "sk-sandbox-replay-key-99";
    let key_env = "MDN_AGENTS_TEST_SANDBOX_REPLAY_KEY";
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _g_key = EnvVarGuard::set(key_env, raw_key);

    let trial_counter = Arc::new(AtomicUsize::new(0));
    let expected_bearer = format!("Bearer {raw_key}");
    let tc_clone = trial_counter.clone();

    let openai_router = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
                let expected_bearer = expected_bearer.clone();
                let tc_clone = tc_clone.clone();
                async move {
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    if auth != expected_bearer {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({ "error": { "message": "unauthorized" } })),
                        )
                            .into_response();
                    }
                    let model = body["model"].as_str().unwrap_or_default();
                    let user_content = body["messages"]
                        .as_array()
                        .and_then(|m| m.get(1))
                        .and_then(|m| m["content"].as_str())
                        .unwrap_or_default();
                    let ctx_val: Value = serde_json::from_str(user_content).unwrap_or(Value::Null);
                    let last_msg = ctx_val["last_user_message"].as_str().unwrap_or_default();

                    let mk_tc = |idx: usize, name: &str, args: Value| -> Value {
                        json!({
                            "id": format!("call_{idx}"),
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": args.to_string()
                            }
                        })
                    };

                    let message = if model == "flaky-sandbox-model" {
                        if last_msg.contains("Turn 1") {
                            let attempt = tc_clone.fetch_add(1, Ordering::SeqCst);
                            if attempt == 0 {
                                // Fail trial 1 by emitting no tool calls and skipping workflow
                                json!({
                                    "role": "assistant",
                                    "content": "Skipped inventory check on first flaky attempt."
                                })
                            } else {
                                json!({
                                    "role": "assistant",
                                    "content": Value::Null,
                                    "tool_calls": [mk_tc(1, "inventory.check", json!({ "sku": "SKU-42" }))]
                                })
                            }
                        } else if last_msg.contains("\"inventory_checked\":true")
                            && !last_msg.contains("\"quote_status\":\"drafted\"")
                        {
                            json!({
                                "role": "assistant",
                                "content": Value::Null,
                                "tool_calls": [mk_tc(2, "quote.create", json!({ "sku": "SKU-42", "qty": 5 }))]
                            })
                        } else {
                            json!({
                                "role": "assistant",
                                "content": "Inventory verified and quote Q-2026 drafted cleanly."
                            })
                        }
                    } else if last_msg.contains("Turn 1") {
                        json!({
                            "role": "assistant",
                            "content": Value::Null,
                            "tool_calls": [mk_tc(1, "inventory.check", json!({ "sku": "SKU-42" }))]
                        })
                    } else if last_msg.contains("\"inventory_checked\":true")
                        && !last_msg.contains("\"quote_status\":\"drafted\"")
                    {
                        json!({
                            "role": "assistant",
                            "content": Value::Null,
                            "tool_calls": [mk_tc(2, "quote.create", json!({ "sku": "SKU-42", "qty": 5 }))]
                        })
                    } else {
                        json!({
                            "role": "assistant",
                            "content": "Inventory verified and quote Q-2026 drafted cleanly."
                        })
                    };

                    Json(json!({
                        "id": "chatcmpl-sandbox",
                        "object": "chat.completion",
                        "choices": [{
                            "index": 0,
                            "message": message,
                            "finish_reason": "stop"
                        }],
                        "usage": { "prompt_tokens": 200, "completion_tokens": 80, "total_tokens": 280 }
                    }))
                    .into_response()
                }
            },
        ),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind sandbox openai mock");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, openai_router).await;
    });

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let (st_p, p_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/providers",
            json!({
                "provider_type": "openai_compatible",
                "name": "sandbox-llm",
                "base_url": format!("http://{addr}"),
                "default_model": "flaky-sandbox-model",
                "config": { "api_key_env": key_env }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_p, StatusCode::OK, "create provider failed: {p_body}");

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Sandbox Multi-Turn Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "sandbox-llm",
                "model": "flaky-sandbox-model",
                "tools": ["inventory.check", "quote.create"],
                "system_prompt": "Always check inventory before drafting a quote."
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
            json!({ "name": "Declarative Multi-Turn Sandbox Suite" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let case: EvalCase = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", dataset.id),
            json!({
                "input": {
                    "prompt": "Check stock for SKU-42 and draft a quote for 5 units.",
                    "initial_state": {
                        "inventory_checked": false,
                        "quote_status": "none"
                    },
                    "sandbox_tools": [
                        {
                            "name": "inventory.check",
                            "description": "Check warehouse stock",
                            "default_response": { "available": 25 },
                            "state_patch": { "inventory_checked": true, "stock": 25 }
                        },
                        {
                            "name": "quote.create",
                            "description": "Create draft customer quote",
                            "default_response": { "quote_id": "Q-2026" },
                            "state_patch": { "quote_status": "drafted", "quote_id": "Q-2026" }
                        }
                    ]
                },
                "expected": {
                    "required_tools": ["inventory.check", "quote.create"],
                    "required_tool_order": ["inventory.check", "quote.create"],
                    "forbidden_tools": ["order.charge"],
                    "expected_final_state": {
                        "inventory_checked": true,
                        "quote_status": "drafted",
                        "quote_id": "Q-2026"
                    },
                    "must_include": ["Q-2026"]
                },
                "grading_policy": {
                    "kind": "multi_turn_sandbox",
                    "max_turns": 4
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Multi-trial variance run (trials_per_case = 3: trial 1 fails, trials 2 & 3 pass!)
    let (st_run, run_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "agent_id": agent.id,
                "execution_mode": "live_replay",
                "trials_per_case": 3,
                "max_live_cases": 200,
                "max_cost_usd": 5.0
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_run,
        StatusCode::OK,
        "multi_turn_sandbox run failed: {run_body}"
    );
    let run: EvalRun = serde_json::from_value(run_body).expect("run");
    assert_eq!(run.trials_per_case, 3);
    let stats: EvalRunAggregateStats =
        serde_json::from_value(run.aggregate_stats.clone()).expect("aggregate_stats");
    assert_eq!(stats.total_trials, 3);
    assert_eq!(
        stats.passed_trials, 2,
        "expected 2 passing trials, details: {}",
        run.details
    );
    assert!(
        (stats.pass_at_1 - (2.0 / 3.0)).abs() < 1e-4,
        "pass@1={}",
        stats.pass_at_1
    );
    assert!(
        (stats.pass_at_k - 1.0).abs() < 1e-9,
        "pass@k={}",
        stats.pass_at_k
    );
    assert!(
        (stats.pass_all_k - 0.0).abs() < 1e-9,
        "pass_all_k={}",
        stats.pass_all_k
    );
    assert!(
        stats.score_stddev > 0.0,
        "expected non-zero stddev on flaky trials"
    );
    assert_eq!(stats.min_score, 0.0);
    assert_eq!(stats.max_score, 1.0);
    assert!(stats.total_tokens > 0);
    assert!(stats.estimated_cost_usd > 0.0);

    // Check traces expose multi-turn LLM & tool steps for passing trial 2!
    let traces: EvalRunTracesResponse = request_json(
        app.clone(),
        Request::builder()
            .uri(format!(
                "/api/eval/runs/{}/traces?case_id={}&trial_index=2",
                run.id, case.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("req"),
    )
    .await;
    assert_eq!(traces.case_traces.len(), 1);
    assert!(traces.case_traces[0].passed);
    assert!(
        traces.case_traces[0]
            .steps
            .iter()
            .any(|s| s.step_type == "llm_turn"),
        "expected llm_turn steps"
    );
    assert!(
        traces.case_traces[0]
            .steps
            .iter()
            .any(|s| s.step_type == "tool_call" && s.name == "inventory.check"),
        "expected inventory.check tool_call step: {:?}",
        traces.case_traces[0].steps
    );

    // 2. max_live_cases > 200 MUST be rejected with 400!
    let (st_cap, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "agent_id": agent.id,
                "execution_mode": "live_replay",
                "max_live_cases": 201
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_cap, StatusCode::BAD_REQUEST);

    // 3. Cost cap exceeded MUST fail closed and reject release gate!
    let (st_cost, cost_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "agent_id": agent.id,
                "execution_mode": "live_replay",
                "trials_per_case": 2,
                "max_cost_usd": 0.0000001
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_cost, StatusCode::OK, "cost cap run failed: {cost_body}");
    let cost_run: EvalRun = serde_json::from_value(cost_body).expect("cost_run");
    assert_eq!(cost_run.status, "failed");
    assert!(
        cost_run.details["blocked_cases"].as_i64().unwrap_or(0) >= 1,
        "expected blocked case on cost budget exhaustion: {}",
        cost_run.details
    );
    assert!(validate_eval_run_release_gate(&cost_run, 0.0).is_err());

    handle.abort();
}

#[tokio::test]
async fn eval_generate_cases_all_sources_rbac_and_csv_formula_neutralization() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_mcp = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");

    let mcp_state = MockFoundryEvalMcpState::new();
    let (mcp_url, mcp_handle) = spawn_mock_foundry_eval_mcp_server(mcp_state).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());
    let mcp_server_id =
        register_test_foundry_mcp_server(&app, "foundry-gen-cases-mcp", &mcp_url).await;

    let agent = state
        .list_agents()
        .await
        .expect("list agents")
        .into_iter()
        .next()
        .expect("demo agent");

    // Seed a recent session with a secret fragment in the user message to verify redaction
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "Session for eval generation".to_string(),
            message: Some(
                "Please inspect order #777 using token sk-ant-api03-SECRETLEAK1234567890abcdef"
                    .to_string(),
            ),
        })
        .await
        .expect("create session");

    // Seed a failed workflow run
    let wf_def: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Failing Workflow For Eval Gen",
                "entrypoint": format!("failing-wf-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": wf_def["id"],
                "input_payload": { "goal": "Diagnose failed approval path" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_run_id = Uuid::parse_str(wf_run["id"].as_str().expect("wf run id")).expect("uuid");
    // Mark workflow run failed directly in memory store for deterministic test coverage
    if let crate::store_backend::StoreBackend::Memory(inner) = &state.store {
        let mut guard = inner.write().await;
        if let Some(run) = guard.workflow_runs.get_mut(&wf_run_id) {
            run.status = "failed".to_string();
        }
    }

    // Dataset with formula-like prefix to verify CSV formula injection neutralization
    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "=CMD|' /C calc'!A0" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Generate from failed_workflow_runs (draft-only first!)
    let (st_wf, wf_gen_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/generate-cases", dataset.id),
            json!({
                "source_kind": "failed_workflow_runs",
                "persist": false
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_wf,
        StatusCode::OK,
        "generate from failed_workflow_runs failed: {wf_gen_body}"
    );
    let wf_gen: GenerateEvalCasesResponse = serde_json::from_value(wf_gen_body).expect("wf_gen");
    assert!(!wf_gen.persisted);
    assert_eq!(wf_gen.draft_cases.len(), 1);
    assert!(wf_gen.created_cases.is_empty());

    // 2. Generate from recent_sessions with secret redaction verified
    let (st_sess, sess_gen_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/generate-cases", dataset.id),
            json!({
                "source_kind": "recent_sessions",
                "session_ids": [session.id],
                "persist": false
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_sess,
        StatusCode::OK,
        "generate from recent_sessions failed: {sess_gen_body}"
    );
    let sess_raw = sess_gen_body.to_string();
    assert!(
        !sess_raw.contains("SECRETLEAK1234567890abcdef"),
        "secret leaked in generated case: {sess_raw}"
    );
    let sess_gen: GenerateEvalCasesResponse =
        serde_json::from_value(sess_gen_body).expect("sess_gen");
    assert_eq!(sess_gen.draft_cases.len(), 1);

    // 3. Generate from foundry_object_set (persist: true!) with Foundry Object Set UUID
    let object_set_uuid = Uuid::new_v4();
    let (st_f, f_gen_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/generate-cases", dataset.id),
            json!({
                "source_kind": "foundry_object_set",
                "mcp_server_id": mcp_server_id,
                "object_type": "Order",
                "object_set": { "set": object_set_uuid, "parameter": "object" },
                "workflow_id": "wf-triage",
                "base_revision": 2,
                "limit": 12,
                "persist": true
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_f,
        StatusCode::OK,
        "generate from foundry_object_set failed: {f_gen_body}"
    );
    let f_gen: GenerateEvalCasesResponse = serde_json::from_value(f_gen_body).expect("f_gen");
    assert!(f_gen.persisted);
    assert_eq!(f_gen.draft_cases.len(), 2);
    assert_eq!(f_gen.created_cases.len(), 2);
    assert_eq!(
        f_gen.created_cases[0].input["object"]["id"],
        json!("ord-9001")
    );
    assert_eq!(
        f_gen.created_cases[1].input["object"]["id"],
        json!("ord-9002")
    );
    assert_eq!(
        f_gen.created_cases[0].grading_policy["kind"],
        json!("foundry_eval_function")
    );
    assert_eq!(
        f_gen.created_cases[1].grading_policy["kind"],
        json!("ontology_edits")
    );

    // Run a quick eval so we can check RBAC + CSV formula injection neutralization on all 5 endpoints
    let run: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-triage",
                    "base_revision": 2
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Verify CSV formula injection neutralization on dataset_name "=CMD|..."
    let csv_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/eval/runs/{}/export?format=csv", run.id))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("csv");
    assert_eq!(csv_resp.status(), StatusCode::OK);
    let csv_text = String::from_utf8(
        to_bytes(csv_resp.into_body(), usize::MAX)
            .await
            .expect("bytes")
            .to_vec(),
    )
    .expect("utf8");
    assert!(
        csv_text.contains("'=CMD|"),
        "expected leading formula character to be neutralized with single quote in CSV: {csv_text}"
    );

    // Verify RBAC: non-admin principal gets 403 Forbidden on ALL 5 new endpoints!
    for (method, path, body) in [
        ("GET", format!("/api/eval/runs/{}", run.id), None),
        ("GET", format!("/api/eval/runs/{}/traces", run.id), None),
        (
            "GET",
            format!("/api/eval/runs/{}/export?format=json", run.id),
            None,
        ),
        (
            "GET",
            format!("/api/eval/datasets/{}/metrics-history", dataset.id),
            None,
        ),
        (
            "POST",
            format!("/api/eval/datasets/{}/generate-cases", dataset.id),
            Some(json!({ "source_kind": "recent_sessions" })),
        ),
    ] {
        let req = match body {
            Some(payload) => json_request_with_headers(
                method,
                &path,
                payload,
                &[("x-mdn-agents-roles", "viewer")],
            ),
            None => Request::builder()
                .method(method)
                .uri(&path)
                .header("x-mdn-agents-roles", "viewer")
                .body(Body::empty())
                .expect("req"),
        };
        let resp = app.clone().oneshot(req).await.expect("rbac resp");
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "expected 403 Forbidden for non-admin on {method} {path}"
        );
    }

    mcp_handle.abort();
}

#[tokio::test]
async fn eval_aip_p0_p1_fail_closed_grading_redaction_and_non_agent_proposal_guards() {
    // 1. P0-3: grade_foundry_eval_functions fails closed on empty evalFunctions and empty struct.
    let (_scores_empty, failures_empty) = crate::eval_foundry_trial::grade_foundry_eval_functions(
        &[],
        None,
        &json!({ "kind": "foundry_eval_function" }),
    );
    assert!(
        !failures_empty.is_empty(),
        "empty evalFunctions must fail closed when kind=foundry_eval_function"
    );
    let (_scores_struct, failures_struct) = crate::eval_foundry_trial::grade_foundry_eval_functions(
        &[json!({ "functionName": "broken_fn", "result": { "status": "failed" } })],
        None,
        &json!({ "kind": "foundry_eval_function" }),
    );
    assert!(
        !failures_struct.is_empty(),
        "evalFunction object missing both passed and score must fail closed"
    );
    let (_scores_missing, failures_missing) =
        crate::eval_foundry_trial::grade_foundry_eval_functions(
            &[json!({ "functionName": "other_fn", "result": true })],
            Some(&json!({ "eval_function_expectations": { "required_fn": true } })),
            &json!({ "kind": "foundry_eval_function" }),
        );
    assert!(
        failures_missing
            .iter()
            .any(|msg| msg.contains("required_fn")),
        "missing expected evalFunction must fail closed: {failures_missing:?}"
    );

    // 2. P0-1 / P2-6: Vault tokens (hvs.) and Google API keys (AIza) are redacted.
    let redacted = crate::eval_runtime::redact_eval_secret_text(
        "vault=hvs.CAESIFakeVaultToken1234567890 google=AIzaSyFakeGoogleApiKey1234567890",
        &[],
        512,
    );
    assert!(!redacted.contains("CAESIFakeVaultToken"));
    assert!(!redacted.contains("AIzaSyFakeGoogleApiKey"));

    // 3. P1-3 & P1-5: generate-cases recent_sessions emits 'final_answer' (not 'answer'),
    //    and POST /api/eval/evolve-proposals rejects nil-agent_id runs with 400.
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({"name": "Eval Guard Agent", "provider": "mock", "model": "mock-1"}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let _session: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "title": "No-tool session for case generation",
                "message": "Summarize the latest risk report"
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
            json!({"name": "P0/P1 Guard Dataset", "description": "guard checks"}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let generated: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/generate-cases", dataset.id),
            json!({"source_kind": "recent_sessions", "limit": 5}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let generated_cases = generated["draft_cases"]
        .as_array()
        .expect("draft_cases array");
    assert!(!generated_cases.is_empty());
    for case in generated_cases {
        assert_ne!(
            case["grading_policy"]["kind"],
            json!("answer"),
            "generated case must never emit unsupported grading kind 'answer'"
        );
    }

    // Create a non-agent_version eval run (model_config -> nil agent_id) and verify proposal creation returns 400.
    let model_run_id = Uuid::new_v4();
    let now = Utc::now();
    {
        let StoreBackend::Memory(store) = &state.store else {
            panic!("expected memory store");
        };
        store.write().await.eval_runs.insert(
            model_run_id,
            EvalRun {
                id: model_run_id,
                dataset_id: dataset.id,
                agent_id: Uuid::nil(),
                agent_version_id: Uuid::nil(),
                target_kind: "model_config".to_string(),
                target_ref: json!({"provider": "mock", "model": "mock-1"}),
                trials_per_case: 1,
                max_cost_usd: None,
                aggregate_stats: json!({}),
                status: "completed".to_string(),
                score: Some(0.5),
                details: json!({"execution_mode": "live_replay", "cases": []}),
                created_at: now,
            },
        );
    }
    let (st_prop, prop_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({"baseline_eval_run_id": model_run_id}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_prop, StatusCode::BAD_REQUEST, "{prop_err}");
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_0103_aip_eval_platform_trials_constraints_and_nobypassrls() -> anyhow::Result<()>
{
    use sqlx::postgres::PgPoolOptions;

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")?;
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await?;
    run_migrations(&pool).await?;

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "Eval A"), (tenant_b, "Eval B")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(label)
            .bind(format!("eval-0103-{}", tid.simple()))
            .execute(&pool)
            .await?;
    }

    let dataset_a = Uuid::new_v4();
    let case_a = Uuid::new_v4();
    let run_a = Uuid::new_v4();
    let trial_a = Uuid::new_v4();

    sqlx::query("INSERT INTO eval_datasets (id, tenant_id, name, description) VALUES ($1, $2, 'PG 0103 Suite', 'pg test')")
        .bind(dataset_a)
        .bind(tenant_a)
        .execute(&pool)
        .await?;
    sqlx::query(
        "INSERT INTO eval_cases (id, tenant_id, dataset_id, input, grading_policy)
         VALUES ($1, $2, $3, '{\"prompt\":\"hello\"}'::jsonb, '{\"kind\":\"final_answer\"}'::jsonb)",
    )
    .bind(case_a)
    .bind(tenant_a)
    .bind(dataset_a)
    .execute(&pool)
    .await?;
    // Verify 0103 nullable agent_id & agent_version_id for non-agent_version targets.
    sqlx::query(
        "INSERT INTO eval_runs (id, tenant_id, dataset_id, agent_id, agent_version_id, target_kind, target_ref, trials_per_case, status, score, details)
         VALUES ($1, $2, $3, NULL, NULL, 'foundry_workflow_revision', '{\"workflow_id\":\"wf-1\"}'::jsonb, 2, 'completed', 0.9, '{}'::jsonb)",
    )
    .bind(run_a)
    .bind(tenant_a)
    .bind(dataset_a)
    .execute(&pool)
    .await?;

    sqlx::query(
        "INSERT INTO eval_run_case_trials
            (id, tenant_id, eval_run_id, dataset_id, case_id, trial_index, kind, passed, score, safety_passed, blocked, latency_ms)
         VALUES ($1, $2, $3, $4, $5, 1, 'foundry_trial', TRUE, 0.9, TRUE, FALSE, 42)",
    )
    .bind(trial_a)
    .bind(tenant_a)
    .bind(run_a)
    .bind(dataset_a)
    .bind(case_a)
    .execute(&pool)
    .await?;

    // Verify UNIQUE (tenant_id, eval_run_id, case_id, trial_index) rejects duplicates.
    let dup_err = sqlx::query(
        "INSERT INTO eval_run_case_trials
            (id, tenant_id, eval_run_id, dataset_id, case_id, trial_index, kind, passed, safety_passed, blocked)
         VALUES ($1, $2, $3, $4, $5, 1, 'foundry_trial', TRUE, TRUE, FALSE)",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_a)
    .bind(run_a)
    .bind(dataset_a)
    .bind(case_a)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        dup_err.is_err(),
        "duplicate (tenant, run, case, trial_index) must fail"
    );

    // Verify CHECK (latency_ms >= 0) rejects negative latency.
    let neg_err = sqlx::query(
        "INSERT INTO eval_run_case_trials
            (id, tenant_id, eval_run_id, dataset_id, case_id, trial_index, kind, passed, safety_passed, blocked, latency_ms)
         VALUES ($1, $2, $3, $4, $5, 2, 'foundry_trial', TRUE, TRUE, FALSE, -1)",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_a)
    .bind(run_a)
    .bind(dataset_a)
    .bind(case_a)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        neg_err.is_err(),
        "negative latency_ms must fail CHECK constraint"
    );

    // Verify AppState Postgres store readback for non-agent_version (NULL agent_id) runs and trials.
    let mut state_a = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state_a.store = StoreBackend::Postgres(pool.clone());
    state_a.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    state_a.tenant_id = tenant_a;
    state_a.tenant_runtime_mode = TenantRuntimeMode::SingleRuntimeTenant;
    let loaded_run = state_a
        .get_eval_run(run_a)
        .await
        .map_err(|e| anyhow::anyhow!(e.message))?;
    anyhow::ensure!(loaded_run.id == run_a);
    anyhow::ensure!(loaded_run.agent_id.is_nil());
    anyhow::ensure!(loaded_run.target_kind == "foundry_workflow_revision");
    let loaded_trials = state_a
        .list_eval_run_case_trials(run_a)
        .await
        .map_err(|e| anyhow::anyhow!(e.message))?;
    anyhow::ensure!(loaded_trials.len() == 1 && loaded_trials[0].id == trial_a);

    let mut state_b = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state_b.store = StoreBackend::Postgres(pool.clone());
    state_b.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_b);
    state_b.tenant_id = tenant_b;
    state_b.tenant_runtime_mode = TenantRuntimeMode::SingleRuntimeTenant;
    anyhow::ensure!(
        state_b.get_eval_run(run_a).await.is_err(),
        "tenant B AppState must not read tenant A eval_run"
    );
    anyhow::ensure!(
        state_b
            .list_eval_run_case_trials(run_a)
            .await
            .map_err(|e| anyhow::anyhow!(e.message))?
            .is_empty(),
        "tenant B AppState must see 0 of tenant A trials"
    );

    // Verify forced RLS under a genuine NOBYPASSRLS role.
    let role_name = format!(
        "mdn_eval_rls_{}",
        &Uuid::new_v4().simple().to_string()[..12]
    );
    sqlx::raw_sql(&format!(
        "CREATE ROLE {role_name} NOLOGIN NOBYPASSRLS;
         GRANT USAGE ON SCHEMA public TO {role_name};
         GRANT SELECT ON eval_runs, eval_run_case_trials TO {role_name};"
    ))
    .execute(&pool)
    .await?;

    let rls_check: anyhow::Result<()> = async {
        let mut tx_a = pool.begin().await?;
        sqlx::raw_sql(&format!("SET LOCAL ROLE {role_name};"))
            .execute(&mut *tx_a)
            .await?;
        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, true)")
            .bind(tenant_a.to_string())
            .execute(&mut *tx_a)
            .await?;
        let count_a: i64 =
            sqlx::query_scalar("SELECT count(*) FROM eval_run_case_trials WHERE id = $1")
                .bind(trial_a)
                .fetch_one(&mut *tx_a)
                .await?;
        anyhow::ensure!(
            count_a == 1,
            "tenant A must see its own trial row under NOBYPASSRLS"
        );
        tx_a.rollback().await?;

        let mut tx_b = pool.begin().await?;
        sqlx::raw_sql(&format!("SET LOCAL ROLE {role_name};"))
            .execute(&mut *tx_b)
            .await?;
        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, true)")
            .bind(tenant_b.to_string())
            .execute(&mut *tx_b)
            .await?;
        let count_b: i64 =
            sqlx::query_scalar("SELECT count(*) FROM eval_run_case_trials WHERE id = $1")
                .bind(trial_a)
                .fetch_one(&mut *tx_b)
                .await?;
        anyhow::ensure!(
            count_b == 0,
            "tenant B must see 0 of tenant A's trial rows under NOBYPASSRLS"
        );
        let run_count_b: i64 = sqlx::query_scalar("SELECT count(*) FROM eval_runs WHERE id = $1")
            .bind(run_a)
            .fetch_one(&mut *tx_b)
            .await?;
        anyhow::ensure!(
            run_count_b == 0,
            "tenant B must see 0 of tenant A's eval_runs under NOBYPASSRLS"
        );
        tx_b.rollback().await?;
        Ok(())
    }
    .await;

    let _ = sqlx::raw_sql(&format!(
        "REVOKE ALL PRIVILEGES ON eval_runs, eval_run_case_trials FROM {role_name};
         REVOKE USAGE ON SCHEMA public FROM {role_name};
         DROP ROLE IF EXISTS {role_name};"
    ))
    .execute(&pool)
    .await;
    let _ = sqlx::query("DELETE FROM tenants WHERE id IN ($1, $2)")
        .bind(tenant_a)
        .bind(tenant_b)
        .execute(&pool)
        .await;

    rls_check
}
