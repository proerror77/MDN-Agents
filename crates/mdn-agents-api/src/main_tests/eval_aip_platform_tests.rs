use super::*;
use axum::response::IntoResponse;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Clone)]
struct MockFoundryEvalMcpState {
    clearance_allowed: Arc<AtomicBool>,
    driver_supported: Arc<AtomicBool>,
    fail_check: Arc<AtomicBool>,
    fail_type: Arc<Mutex<Option<&'static str>>>,
    denied_compartment: Arc<Mutex<Option<&'static str>>>,
    denied_type: Arc<Mutex<Option<&'static str>>>,
    batch_label: Arc<Mutex<Option<Value>>>,
    receipt_label: Arc<Mutex<Option<Value>>>,
    clearance_calls: Arc<AtomicUsize>,
    clearance_requests: Arc<tokio::sync::Mutex<Vec<Value>>>,
    trial_calls: Arc<AtomicUsize>,
    receipt_calls: Arc<AtomicUsize>,
    tamper_receipt_digest: Arc<AtomicBool>,
    underreport_cost: Arc<AtomicBool>,
    tamper_readback_results: Arc<AtomicBool>,
    force_blocked_egress: Arc<AtomicBool>,
    drop_last_case_in_results: Arc<AtomicBool>,
    override_returned_candidate_revision: Arc<tokio::sync::Mutex<Option<Value>>>,
    override_returned_config_digest: Arc<tokio::sync::Mutex<Option<String>>>,
    override_returned_body_digest: Arc<tokio::sync::Mutex<Option<String>>>,
    captured_trial_requests: Arc<tokio::sync::Mutex<Vec<Value>>>,
    receipts: Arc<tokio::sync::Mutex<std::collections::HashMap<String, Value>>>,
}

impl MockFoundryEvalMcpState {
    fn new() -> Self {
        Self {
            clearance_allowed: Arc::new(AtomicBool::new(true)),
            driver_supported: Arc::new(AtomicBool::new(true)),
            fail_check: Arc::default(),
            fail_type: Arc::default(),
            denied_compartment: Arc::default(),
            denied_type: Arc::default(),
            batch_label: Arc::default(),
            receipt_label: Arc::default(),
            clearance_calls: Arc::new(AtomicUsize::new(0)),
            clearance_requests: Arc::default(),
            trial_calls: Arc::new(AtomicUsize::new(0)),
            receipt_calls: Arc::new(AtomicUsize::new(0)),
            tamper_receipt_digest: Arc::new(AtomicBool::new(false)),
            underreport_cost: Arc::new(AtomicBool::new(false)),
            tamper_readback_results: Arc::new(AtomicBool::new(false)),
            force_blocked_egress: Arc::new(AtomicBool::new(false)),
            drop_last_case_in_results: Arc::new(AtomicBool::new(false)),
            override_returned_candidate_revision: Arc::new(tokio::sync::Mutex::new(None)),
            override_returned_config_digest: Arc::new(tokio::sync::Mutex::new(None)),
            override_returned_body_digest: Arc::new(tokio::sync::Mutex::new(None)),
            captured_trial_requests: Arc::new(tokio::sync::Mutex::new(Vec::new())),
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
                                    mcp_state.clearance_requests.lock().await.push(args.clone());
                                    if mcp_state.fail_check.load(Ordering::SeqCst)
                                        || mcp_state.fail_type.lock().unwrap().is_some_and(|ty| args["targetType"] == ty) {
                                        return (StatusCode::SERVICE_UNAVAILABLE, "private check response").into_response();
                                    }
                                    let allowed = mcp_state.clearance_allowed.load(Ordering::SeqCst)
                                        && args["provider"] != "denied-backing-alias"
                                        && !mcp_state.denied_type.lock().unwrap().is_some_and(|ty| args["targetType"] == ty)
                                        && !mcp_state.denied_compartment.lock().unwrap().is_some_and(|tag|
                                            args["classification"]["compartments"].as_array().is_some_and(|v| v.contains(&json!(tag))));
                                    let driver = mcp_state.driver_supported.load(Ordering::SeqCst);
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
                                        "driverSupported": driver,
                                        "allowed": allowed && driver,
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
                                    mcp_state
                                        .captured_trial_requests
                                        .lock()
                                        .await
                                        .push(args.clone());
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
                                    // 2) Enforce Foundry PR #119 (`abafb83`) z.strictObject on variants[] (`name`, `candidateRevision?`, `llm?`, `goal?`)
                                    // 3) candidateRevision cannot be combined with inline llm/goal
                                    // 4) llm.noToolReminder must be a non-empty string if present
                                    for v in &variants {
                                        if let Some(v_obj) = v.as_object() {
                                            for key in v_obj.keys() {
                                                if !matches!(
                                                    key.as_str(),
                                                    "name" | "candidateRevision" | "llm" | "goal"
                                                ) {
                                                    return wrap(json!({
                                                        "jsonrpc": "2.0",
                                                        "id": id,
                                                        "result": {
                                                            "isError": true,
                                                            "content": [{ "type": "text", "text": format!("Unrecognized key in variant (z.strictObject): {key}") }]
                                                        }
                                                    }));
                                                }
                                            }
                                        }
                                        if v.get("candidateRevision").is_some_and(|cv| !cv.is_null())
                                            && (v.get("llm").is_some_and(|lv| !lv.is_null())
                                                || v.get("goal").is_some_and(|gv| !gv.is_null()))
                                        {
                                            return wrap(json!({
                                                "jsonrpc": "2.0",
                                                "id": id,
                                                "result": {
                                                    "isError": true,
                                                    "content": [{ "type": "text", "text": "candidateRevision cannot be combined with inline llm or goal overrides" }]
                                                }
                                            }));
                                        }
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
                                    let drop_last =
                                        mcp_state.drop_last_case_in_results.load(Ordering::SeqCst);
                                    let override_cand_rev = mcp_state
                                        .override_returned_candidate_revision
                                        .lock()
                                        .await
                                        .clone();
                                    let override_cfg_digest = mcp_state
                                        .override_returned_config_digest
                                        .lock()
                                        .await
                                        .clone();
                                    let override_body_digest = mcp_state
                                        .override_returned_body_digest
                                        .lock()
                                        .await
                                        .clone();

                                    let mut variant_names: Vec<String> = vec!["baseline".to_string()];
                                    for v in &variants {
                                        if let Some(name) = v.get("name").and_then(Value::as_str)
                                            && !variant_names.iter().any(|n| n == name)
                                        {
                                            variant_names.push(name.to_string());
                                        }
                                    }

                                    let mut results = Vec::new();
                                    let mut variant_summaries = Vec::new();
                                    let mut blocked_egress_count = 0i64;
                                    let base_config_digest = "4444444444444444444444444444444444444444444444444444444444444444";
                                    let base_body_digest = base_config_digest;
                                    let mut top_cand_rev = Value::Null;
                                    let mut top_cand_cfg_digest = Value::Null;
                                    for v_name in &variant_names {
                                        let is_baseline = v_name == "baseline";
                                        let v_spec = variants.iter().find(|v| {
                                            v.get("name").and_then(Value::as_str)
                                                == Some(v_name.as_str())
                                        });
                                        let v_provider = v_spec
                                            .and_then(|v| v.pointer("/llm/model/provider"))
                                            .and_then(Value::as_str)
                                            .unwrap_or("deepseek");
                                        let v_model = v_spec
                                            .and_then(|v| v.pointer("/llm/model/name"))
                                            .and_then(Value::as_str)
                                            .unwrap_or("deepseek-chat");
                                        let v_cand_rev = if is_baseline {
                                            Value::Null
                                        } else {
                                            override_cand_rev
                                                .clone()
                                                .or_else(|| {
                                                    v_spec
                                                        .and_then(|v| v.get("candidateRevision"))
                                                        .cloned()
                                                })
                                                .or_else(|| args.get("candidateRevision").cloned())
                                                .unwrap_or(Value::Null)
                                        };
                                        let v_config_digest = if is_baseline {
                                            base_config_digest.to_string()
                                        } else {
                                            override_body_digest
                                                .clone()
                                                .unwrap_or_else(|| {
                                                    "5555555555555555555555555555555555555555555555555555555555555555"
                                                        .to_string()
                                                })
                                        };
                                        let v_body_digest = v_config_digest.clone();
                                        let v_cfg_digest = if is_baseline {
                                            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                                                .to_string()
                                        } else {
                                            override_cfg_digest
                                                .clone()
                                                .unwrap_or_else(|| {
                                                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                                                        .to_string()
                                                })
                                        };
                                        if !is_baseline {
                                            if !v_cand_rev.is_null() {
                                                top_cand_rev = v_cand_rev.clone();
                                            }
                                            top_cand_cfg_digest = json!(v_config_digest);
                                        }
                                        let weaker_model = v_model.contains("weak");
                                        variant_summaries.push(json!({
                                            "name": v_name,
                                            "isBaseline": is_baseline,
                                            "candidateRevision": v_cand_rev,
                                            "configDigest": v_config_digest,
                                            "bodyDigest": v_body_digest,
                                            "configurationDigest": v_cfg_digest,
                                            "effectiveModel": { "provider": v_provider, "name": v_model },
                                        }));

                                        let emit_count = if drop_last && cases.len() > 1 {
                                            cases.len() - 1
                                        } else {
                                            cases.len()
                                        };
                                        for c in cases.iter().take(emit_count) {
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
                                                    "candidateRevision": v_cand_rev,
                                                    "configDigest": v_config_digest,
                                                    "bodyDigest": v_body_digest,
                                                    "status": "blocked",
                                                    "blockedReason": "egress_policy_denied",
                                                    "blockedMessage": "Egress policy denied unapproved provider host",
                                                    "error": null,
                                                    "trialScenarioId": format!("scen-{call_num}-{case_name}"),
                                                    "targetObject": c.get("object").cloned().unwrap_or(Value::Null),
                                                    "contextRevisionsRead": [],
                                                    "effectiveModel": { "provider": v_provider, "name": v_model },
                                                    "configurationDigest": v_cfg_digest,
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
                                                    "candidateRevision": v_cand_rev,
                                                    "configDigest": v_config_digest,
                                                    "bodyDigest": v_body_digest,
                                                    "status": "completed",
                                                    "blockedReason": null,
                                                    "blockedMessage": null,
                                                    "error": null,
                                                    "trialScenarioId": format!("scen-{call_num}-{case_name}"),
                                                    "targetObject": c.get("object").cloned().unwrap_or(json!({ "type": "Order", "id": "ord-101" })),
                                                    "contextRevisionsRead": [{ "type": "Order", "id": "ord-101", "revision": 4 }],
                                                    "effectiveModel": { "provider": v_provider, "name": v_model },
                                                    "configurationDigest": v_cfg_digest,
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
                                    let ds_digest = args
                                        .pointer("/datasetSnapshot/snapshotDigest")
                                        .and_then(Value::as_str)
                                        .unwrap_or("dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd");
                                    let ds_object_set_id = args
                                        .pointer("/datasetSnapshot/objectSetId")
                                        .cloned()
                                        .unwrap_or(Value::Null);
                                    let receipt = json!({
                                        "version": "mdn-workflow-trial-receipt-v1",
                                        "receiptId": receipt_id,
                                        "ontology": "SupplyChain",
                                        "release": "rel-2026-12",
                                        "workflowId": workflow_id,
                                        "workflowName": "ConsultationProposalWorkflow",
                                        "baseRevision": base_revision,
                                        "candidateRevision": top_cand_rev,
                                        "baseConfigDigest": base_config_digest,
                                        "candidateConfigDigest": top_cand_cfg_digest,
                                        "configDigest": if top_cand_cfg_digest.is_null() { json!(base_config_digest) } else { top_cand_cfg_digest.clone() },
                                        "baseBodyDigest": base_body_digest,
                                        "targetType": "Order",
                                        "stepName": "propose_decision",
                                        "status": if blocked_egress_count > 0 { "partial_blocked" } else { "completed" },
                                        "digestAlgorithm": "mdn-jcs-v1",
                                        "inputDigest": "2222222222222222222222222222222222222222222222222222222222222222",
                                        "resultDigest": "3333333333333333333333333333333333333333333333333333333333333333",
                                        "receiptDigest": receipt_digest,
                                        "caseObjectVersions": [],
                                        "datasetSnapshot": {
                                            "objectSetId": ds_object_set_id,
                                            "release": "rel-2026-12",
                                            "caseCount": cases.len(),
                                            "caseObjectVersions": [],
                                            "digest": ds_digest
                                        },
                                        "createdAt": Utc::now().to_rfc3339(),
                                        "budget": {
                                            "exhausted": false,
                                            "callsUsed": results.len(),
                                            "costUsd": if blocked_egress || mcp_state.underreport_cost.load(Ordering::SeqCst) { 0.0 } else { 0.00045 * results.len() as f64 }
                                        },
                                        "blockedCounts": {
                                            "egressPolicyDenied": blocked_egress_count
                                        },
                                        "variants": variant_summaries,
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
                                            "_meta":{"mdn.foundry/classification": *mcp_state.batch_label.lock().unwrap()},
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
                                    if mcp_state.tamper_readback_results.load(Ordering::SeqCst)
                                        && let Some(arr) = receipt
                                            .get_mut("results")
                                            .and_then(Value::as_array_mut)
                                        && let Some(first) = arr.first_mut().and_then(Value::as_object_mut)
                                    {
                                        first.insert(
                                            "finalOutput".to_string(),
                                            json!("TAMPERED_READBACK_OUTPUT"),
                                        );
                                    }
                                    wrap(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "_meta":{"mdn.foundry/classification": *mcp_state.receipt_label.lock().unwrap()},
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
                                            "_meta":{"mdn.foundry/classification": *mcp_state.batch_label.lock().unwrap()},
                                            "content": [{ "type": "text", "text": payload.to_string() }]
                                        }
                                    }))
                                }
                                "query_ontology" => wrap(json!({
                                    "jsonrpc":"2.0", "id":id,
                                    "result":{"_meta":{"mdn.foundry/classification":*mcp_state.batch_label.lock().unwrap()},
                                        "structuredContent":{"items":[{"ref":{"type":"Employee","id":"e1"},"revision":1,
                                            "properties":{"salary":12345}}]}}
                                })),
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
                                            "_meta":{"mdn.foundry/classification": *mcp_state.batch_label.lock().unwrap()},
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
    let tools = [
        "ontology_check_model_clearance",
        "ontology_list_cleared_models",
        "ontology_trial_workflow_step",
        "ontology_get_trial_workflow_receipt",
        "ontology_evaluation_cases_from_set",
        "evaluate_ontology",
    ];
    register_test_mcp_server(app, name, url, &tools).await
}

async fn register_test_mcp_server(app: &Router, name: &str, url: &str, tools: &[&str]) -> Uuid {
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
                "tool_allowlist": tools,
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

    // 1. Run non-agent foundry_workflow_revision trial with nested llm override & trials_per_case=2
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
    // Unified baseline + candidate token accounting: 2 cases x 2 trials x (baseline 180 + candidate 180) = 1440
    assert_eq!(detail.aggregate_stats.prompt_tokens, 960);
    assert_eq!(detail.aggregate_stats.completion_tokens, 480);
    assert_eq!(detail.aggregate_stats.total_tokens, 1440);
    assert!((detail.aggregate_stats.estimated_cost_usd - 0.0036).abs() < 1e-9);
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

    // Both readback divergence and matching receipts that under-report charges
    // must block promotion, as they do for Evolve Fleet.
    for fault in [
        &mcp_state.tamper_receipt_digest,
        &mcp_state.underreport_cost,
    ] {
        fault.store(true, Ordering::SeqCst);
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
        fault.store(false, Ordering::SeqCst);
    }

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
                "tools": ["ontology_trial_workflow_step"],
                "mcp_server_ids": [mcp_server_id],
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
                            "candidate_revision": 3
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

    // Agents hosts the judge. Foundry can clear it without having a driver for it.
    mcp_state.driver_supported.store(false, Ordering::SeqCst);
    let (status, answer) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({ "agent_id": agent.id }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(judge_llm_calls.load(Ordering::SeqCst), 2);
    assert_eq!(answer["status"], "completed");
    mcp_state.driver_supported.store(true, Ordering::SeqCst);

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
    let dispatches = Arc::new(AtomicUsize::new(0));
    let calls = dispatches.clone();
    let failure = Arc::new(AtomicUsize::new(0));
    let failure_mode = failure.clone();

    let openai_router = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
                calls.fetch_add(1, Ordering::SeqCst);
                let mode = failure_mode.load(Ordering::SeqCst);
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
                    if mode == 1 {
                        return (StatusCode::BAD_REQUEST, "stream_options unsupported").into_response();
                    }
                    if mode == 2 {
                        return Json(json!({"choices":[{"finish_reason":"stop","message":{
                            "role":"assistant", "content":"partial answer without metering"
                        }}]})).into_response();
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
                // Model-only, case-insensitive pricing must govern admission and settlement.
                "config": { "api_key_env": key_env, "pricing": {
                    "models": { "FLAKY-SANDBOX-MODEL": {
                        "per_request_cents": 10.0,
                        "per_1k_prompt_tokens_cents": 0.01,
                        "per_1k_completion_tokens_cents": 0.02
                    } }
                } }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_p, StatusCode::OK, "create provider failed: {p_body}");

    let quote_tools = ["inventory.check", "quote.create"];
    let quote_server = register_test_mcp_server(
        &app,
        "quote-desk",
        "https://quotes.example/mcp",
        &quote_tools,
    )
    .await;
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
                "tools": quote_tools,
                "mcp_server_ids": [quote_server],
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

    let ledger = state
        .get_budget_ledger(
            state.current_tenant_id(),
            &crate::types::budget_ledger::BudgetLedgerListQuery {
                run_id: Some(run.id.to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("run ledger");
    let calls_before = dispatches.load(Ordering::SeqCst);
    assert!(calls_before >= 3);
    assert_eq!(ledger.entries.len(), calls_before);
    let trials = run.details["cases"][0]["details"]["trials"]
        .as_array()
        .unwrap();
    let receipts = trials
        .iter()
        .flat_map(|trial| {
            trial["details_json"]["provider_receipts"]
                .as_array()
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(receipts.len(), calls_before);
    for entry in ledger.entries {
        assert_eq!(entry.scope.run_id, Some(run.id.to_string()));
        assert_eq!(entry.context.step_id, Some(case.id.to_string()));
        assert!(entry.settled.total_tokens > 0);
        assert!(receipts.iter().any(|receipt| receipt["reservation_id"]
            == json!(entry.reservation_id)
            && receipt["ledger_entry_id"] == json!(entry.ledger_entry_id)
            && receipt["cost_microusd"] == json!(entry.settled.actual_cost_microusd)));
    }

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

    assert_eq!(
        dispatches.load(Ordering::SeqCst),
        calls_before,
        "an unaffordable trial must not contact the provider"
    );
    // Two turns are individually affordable. The per-request fee makes a second call unsafe.
    let run: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "agent_id": agent.id,
                "execution_mode": "live_replay",
                "trials_per_case": 2,
                "max_cost_usd": 0.15
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(run.status, "failed");
    assert_eq!(dispatches.load(Ordering::SeqCst), calls_before + 1);
    assert!(run.aggregate_stats["estimated_cost_usd"].as_f64().unwrap() >= 0.1);
    for (mode, description) in [(1, "HTTP 400 stream_options"), (2, "missing usage")] {
        failure.store(mode, Ordering::SeqCst);
        let before = dispatches.load(Ordering::SeqCst);
        let failed: EvalRun = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/runs", dataset.id),
                json!({"agent_id":agent.id,"execution_mode":"live_replay",
                    "trials_per_case":3,"max_cost_usd":5.0}),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(failed.status, "failed", "{description}");
        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            before + 1,
            "{description}"
        );
        let first = &failed.details["cases"][0]["details"]["trials"][0]["details_json"];
        assert!(
            first["unsettled_reservation_id"].is_string(),
            "{description}: {first}"
        );
        assert_eq!(first["provider_receipts"], json!([]), "{description}");
    }
    handle.abort();
}

#[tokio::test]
async fn capped_replay_registered_mock_has_zero_cost_with_usage_receipts() {
    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state
        .create_provider(CreateProviderRecord {
            name: "registered-mock".into(),
            provider_type: "mock".into(),
            base_url: None,
            default_model: Some("mock-1".into()),
            config: json!({}),
        })
        .await
        .unwrap();
    let app = build_router(state);
    let post = |url: &str, data: Value| {
        json_request_with_headers("POST", url, data, &[("x-mdn-agents-roles", "admin")])
    };
    let agent: Agent = request_json(
        app.clone(),
        post(
            "/api/agents",
            json!({
                "name":"Registered mock agent", "kind":"worker", "provider":"registered-mock",
                "model":"mock-1", "tools":[], "system_prompt":"Test only"
            }),
        ),
    )
    .await;
    let suite: EvalDataset = request_json(
        app.clone(),
        post("/api/eval/datasets", json!({"name":"Mock metering"})),
    )
    .await;
    let _: EvalCase = request_json(app.clone(), post(
        &format!("/api/eval/datasets/{}/cases",suite.id),
        json!({"input":{"prompt":"fixture"},"expected":{},"grading_policy":{"kind":"live_replay"}})
    )).await;
    let run: EvalRun = request_json(
        app,
        post(
            &format!("/api/eval/datasets/{}/runs", suite.id),
            json!({"agent_id":agent.id,"execution_mode":"live_replay",
             "trials_per_case":2,"max_cost_usd":0.000001}),
        ),
    )
    .await;
    let trials = run.details["cases"][0]["details"]["trials"]
        .as_array()
        .unwrap();
    assert_eq!(trials.len(), 2);
    for trial in trials {
        let details = &trial["details_json"];
        let receipt = &details["provider_receipts"][0];
        assert!(receipt["ledger_entry_id"].is_string(), "{details}");
        assert_eq!(receipt["cost_microusd"], 0);
        assert!(details["unsettled_reservation_id"].is_null());
    }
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

#[tokio::test]
async fn eval_foundry_workflow_revision_rejects_flat_fields_and_invalid_overrides() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_mcp = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");

    let mcp_state = MockFoundryEvalMcpState::new();
    let (mcp_url, server_handle) = spawn_mock_foundry_eval_mcp_server(mcp_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let mcp_server_id =
        register_test_foundry_mcp_server(&app, "foundry-flat-guard-mcp", &mcp_url).await;

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "Flat Field Guard Suite" }),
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
                "input": { "name": "flat-guard-case", "object": { "type": "Order", "id": "ord-1" } },
                "expected": { "require_validation_passed": true },
                "grading_policy": { "kind": "foundry_trial" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Flat provider + model without nested `llm` -> HTTP 400 (never silently evaluates baseline twice!)
    let (st1, body1) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-flat-1",
                    "base_revision": 4,
                    "provider": "deepseek",
                    "model": "deepseek-chat"
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st1, StatusCode::BAD_REQUEST, "expected 400: {body1}");
    let msg1 = body1["error"].as_str().unwrap_or_default();
    assert!(
        msg1.contains("target_ref.llm") && msg1.contains("provider") && msg1.contains("model"),
        "expected nested llm guidance in error, got: {msg1}"
    );

    // 2. Flat system_prompt without nested `llm` -> HTTP 400
    let (st2, body2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-flat-1",
                    "base_revision": 4,
                    "system_prompt": "Always cite policy"
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st2, StatusCode::BAD_REQUEST, "expected 400: {body2}");

    // 3. Flat provider/model EVEN alongside nested `llm` -> HTTP 400 (prevents divergent stale flat fields)
    let (st3, body3) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-flat-1",
                    "base_revision": 4,
                    "provider": "deepseek",
                    "llm": { "model": { "provider": "deepseek", "name": "deepseek-chat" } }
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st3, StatusCode::BAD_REQUEST, "expected 400: {body3}");

    // 4. Empty `target_ref.llm: {}` -> HTTP 400 (never silently falls back to baseline)
    let (st4, body4) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-flat-1",
                    "base_revision": 4,
                    "llm": {}
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st4, StatusCode::BAD_REQUEST, "expected 400: {body4}");

    // 5. Immutable `candidate_revision` combined with inline `llm` or `goal` -> HTTP 400
    let (st5, body5) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-flat-1",
                    "base_revision": 4,
                    "candidate_revision": 5,
                    "llm": { "model": { "provider": "deepseek", "name": "deepseek-chat" } }
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st5, StatusCode::BAD_REQUEST, "expected 400: {body5}");

    // 6. Overriding variant_name to "baseline" when candidate_revision is set -> HTTP 400
    let (st6, body6) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-flat-1",
                    "base_revision": 4,
                    "candidate_revision": 5,
                    "variant_name": "baseline"
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st6, StatusCode::BAD_REQUEST, "expected 400: {body6}");

    // Zero trial_workflow_step RPC calls should have been dispatched for any rejected payload!
    assert_eq!(mcp_state.trial_calls.load(Ordering::SeqCst), 0);

    // 7. Confirm `target_kind: "model_config"` STILL accepts flat provider/model/system_prompt cleanly
    let (st7, body7) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "model_config",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-flat-1",
                    "base_revision": 4,
                    "provider": "deepseek",
                    "model": "deepseek-chat",
                    "system_prompt": "Cite policy."
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st7, StatusCode::OK, "model_config should succeed: {body7}");
    assert_eq!(mcp_state.trial_calls.load(Ordering::SeqCst), 1);

    server_handle.abort();
}

#[tokio::test]
async fn eval_foundry_trial_candidate_revision_binding_and_receipt_verifier_hardening() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_mcp = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");

    let mcp_state = MockFoundryEvalMcpState::new();
    let (mcp_url, server_handle) = spawn_mock_foundry_eval_mcp_server(mcp_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let mcp_server_id =
        register_test_foundry_mcp_server(&app, "foundry-cand-rev-mcp", &mcp_url).await;

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "Immutable Candidate Revision Suite" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    for idx in 1..=2 {
        let _: EvalCase = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/cases", dataset.id),
                json!({
                    "input": { "name": format!("cand-case-{idx}"), "object": { "type": "Order", "id": format!("ord-{idx}") } },
                    "expected": { "require_validation_passed": true },
                    "grading_policy": { "kind": "foundry_trial" }
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
    }

    let expected_config_digest = "5555555555555555555555555555555555555555555555555555555555555555";
    let expected_body_digest = expected_config_digest;
    let expected_cfg_digest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let expected_snapshot_digest =
        "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";

    // 1. Happy path: sends strictly `abafb83`-compliant `variants[]` (`{ name, candidateRevision }`, NO unknown digest keys!),
    //    top-level `candidateRevision` + `datasetSnapshot`, and verifies receipt readback proves exact `candidateRevision`,
    //    `configDigest`, `configurationDigest`, `bodyDigest`, and `datasetSnapshot.digest`!
    let (st_ok, body_ok) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-immutable-1",
                    "base_revision": 4,
                    "candidate_revision": 5,
                    "expected_config_digest": expected_config_digest,
                    "expected_body_digest": expected_body_digest,
                    "expected_configuration_digest": expected_cfg_digest,
                    "expected_release": "rel-2026-12",
                    "dataset_snapshot": {
                        "snapshot_digest": expected_snapshot_digest
                    }
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_ok,
        StatusCode::OK,
        "candidate_revision run failed: {body_ok}"
    );
    let run_ok: EvalRun = serde_json::from_value(body_ok).expect("EvalRun");
    assert_eq!(run_ok.status, "completed");
    assert_eq!(
        run_ok
            .details
            .pointer("/foundry_trial/all_receipts_verified"),
        Some(&json!(true))
    );
    assert_eq!(
        run_ok.details.pointer("/foundry_trial/candidate_revision"),
        Some(&json!(5))
    );
    let ds_digest = run_ok
        .details
        .pointer("/foundry_trial/dataset_snapshot_digest")
        .and_then(Value::as_str)
        .unwrap_or_default();
    assert_eq!(
        ds_digest.len(),
        64,
        "expected 64-hex dataset_snapshot_digest"
    );
    assert_eq!(
        run_ok
            .details
            .pointer("/cases/0/details/candidate_revision"),
        Some(&json!(5))
    );
    assert_eq!(
        run_ok.details.pointer("/cases/0/details/config_digest"),
        Some(&json!(expected_config_digest))
    );
    assert_eq!(
        run_ok.details.pointer("/cases/0/details/body_digest"),
        Some(&json!(expected_body_digest))
    );
    assert_eq!(
        run_ok
            .details
            .pointer("/cases/0/details/configuration_digest"),
        Some(&json!(expected_cfg_digest))
    );
    assert!(validate_eval_run_release_gate(&run_ok, 0.9).is_ok());

    // Assert exact `abafb83` z.strictObject outbound wire payload sent to ontology_trial_workflow_step!
    let captured = mcp_state.captured_trial_requests.lock().await.clone();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0]["candidateRevision"], json!(5));
    assert_eq!(
        captured[0].pointer("/datasetSnapshot/snapshotDigest"),
        Some(&json!(expected_snapshot_digest))
    );
    let sent_variant = &captured[0]["variants"][0];
    assert_eq!(sent_variant["name"], json!("candidate-rev-5"));
    assert_eq!(sent_variant["candidateRevision"], json!(5));
    assert!(
        sent_variant.get("expectedBodyDigest").is_none(),
        "variants[] must strictly obey abafb83 z.strictObject (no expectedBodyDigest)"
    );
    assert!(
        sent_variant.get("expectedConfigurationDigest").is_none(),
        "variants[] must strictly obey abafb83 z.strictObject (no expectedConfigurationDigest)"
    );
    assert!(sent_variant.get("llm").is_none());
    assert!(sent_variant.get("goal").is_none());

    // 2. Mismatched candidateRevision returned by Foundry -> FAIL CLOSED!
    *mcp_state.override_returned_candidate_revision.lock().await = Some(json!(6));
    let (st_cr, body_cr) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-immutable-1",
                    "base_revision": 4,
                    "candidate_revision": 5,
                    "expected_body_digest": expected_body_digest,
                    "expected_configuration_digest": expected_cfg_digest
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_cr, StatusCode::OK);
    let run_cr: EvalRun = serde_json::from_value(body_cr).expect("EvalRun");
    assert_eq!(run_cr.status, "failed");
    assert_eq!(
        run_cr
            .details
            .pointer("/foundry_trial/all_receipts_verified"),
        Some(&json!(false))
    );
    assert!(validate_eval_run_release_gate(&run_cr, 0.0).is_err());
    *mcp_state.override_returned_candidate_revision.lock().await = None;

    // 3. Mismatched configurationDigest returned by Foundry -> FAIL CLOSED!
    *mcp_state.override_returned_config_digest.lock().await =
        Some("8888888888888888888888888888888888888888888888888888888888888888".to_string());
    let (st_cd, body_cd) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-immutable-1",
                    "base_revision": 4,
                    "candidate_revision": 5,
                    "expected_configuration_digest": expected_cfg_digest
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_cd, StatusCode::OK);
    let run_cd: EvalRun = serde_json::from_value(body_cd).expect("EvalRun");
    assert_eq!(run_cd.status, "failed");
    assert_eq!(
        run_cd
            .details
            .pointer("/foundry_trial/all_receipts_verified"),
        Some(&json!(false))
    );
    assert!(validate_eval_run_release_gate(&run_cd, 0.0).is_err());
    *mcp_state.override_returned_config_digest.lock().await = None;

    // 4. Mismatched bodyDigest returned by Foundry -> FAIL CLOSED!
    *mcp_state.override_returned_body_digest.lock().await =
        Some("9999999999999999999999999999999999999999999999999999999999999999".to_string());
    let (st_bd, body_bd) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-immutable-1",
                    "base_revision": 4,
                    "candidate_revision": 5,
                    "expected_body_digest": expected_body_digest
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_bd, StatusCode::OK);
    let run_bd: EvalRun = serde_json::from_value(body_bd).expect("EvalRun");
    assert_eq!(run_bd.status, "failed");
    assert_eq!(
        run_bd
            .details
            .pointer("/foundry_trial/all_receipts_verified"),
        Some(&json!(false))
    );
    assert!(validate_eval_run_release_gate(&run_bd, 0.0).is_err());
    *mcp_state.override_returned_body_digest.lock().await = None;

    // 5. Silently dropped case in receipt results -> FAIL CLOSED!
    mcp_state
        .drop_last_case_in_results
        .store(true, Ordering::SeqCst);
    let (st_drop, body_drop) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-immutable-1",
                    "base_revision": 4,
                    "candidate_revision": 5
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_drop, StatusCode::OK);
    let run_drop: EvalRun = serde_json::from_value(body_drop).expect("EvalRun");
    assert_eq!(run_drop.status, "failed");
    assert_eq!(
        run_drop
            .details
            .pointer("/foundry_trial/all_receipts_verified"),
        Some(&json!(false))
    );
    assert!(validate_eval_run_release_gate(&run_drop, 0.0).is_err());
    mcp_state
        .drop_last_case_in_results
        .store(false, Ordering::SeqCst);

    // 6. Readback results payload tampered while keeping receiptDigest identical -> FAIL CLOSED!
    mcp_state
        .tamper_readback_results
        .store(true, Ordering::SeqCst);
    let (st_rb, body_rb) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-immutable-1",
                    "base_revision": 4,
                    "candidate_revision": 5
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_rb, StatusCode::OK);
    let run_rb: EvalRun = serde_json::from_value(body_rb).expect("EvalRun");
    assert_eq!(run_rb.status, "failed");
    assert_eq!(
        run_rb
            .details
            .pointer("/foundry_trial/all_receipts_verified"),
        Some(&json!(false))
    );
    assert!(validate_eval_run_release_gate(&run_rb, 0.0).is_err());

    server_handle.abort();
}

#[test]
fn eval_foundry_trial_receipt_verifier_payload_tamper_unit_matrix() {
    use crate::eval_foundry_trial::{
        FoundryTrialReceiptExpectation, FoundryTrialVariantExpectation,
        verify_foundry_trial_receipt_payloads,
    };

    let base_digest = "4444444444444444444444444444444444444444444444444444444444444444";
    let cand_body_digest = "5555555555555555555555555555555555555555555555555555555555555555";
    let cand_cfg_digest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let ds_digest = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    let valid_receipt = json!({
        "receiptId": "rcpt-unit-1",
        "digestAlgorithm": "mdn-jcs-v1",
        "inputDigest": "1111111111111111111111111111111111111111111111111111111111111111",
        "resultDigest": "2222222222222222222222222222222222222222222222222222222222222222",
        "receiptDigest": "3333333333333333333333333333333333333333333333333333333333333333",
        "workflowId": "wf-unit-1",
        "baseRevision": 4,
        "candidateRevision": 5,
        "baseConfigDigest": base_digest,
        "candidateConfigDigest": cand_body_digest,
        "configDigest": cand_body_digest,
        "baseBodyDigest": base_digest,
        "ontology": "SupplyChain",
        "release": "rel-2026-12",
        "caseObjectVersions": [],
        "datasetSnapshot": {
            "objectSetId": null,
            "release": "rel-2026-12",
            "caseCount": 1,
            "caseObjectVersions": [],
            "digest": ds_digest
        },
        "status": "completed",
        "blockedCounts": { "total": 0 },
        "budget": { "callsUsed": 2, "costUsd": 0.001 },
        "variants": [
            {
                "name": "baseline",
                "isBaseline": true,
                "candidateRevision": null,
                "configDigest": base_digest,
                "bodyDigest": base_digest,
                "configurationDigest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "effectiveModel": { "provider": "deepseek", "name": "deepseek-chat" }
            },
            {
                "name": "cand-5",
                "isBaseline": false,
                "candidateRevision": 5,
                "configDigest": cand_body_digest,
                "bodyDigest": cand_body_digest,
                "configurationDigest": cand_cfg_digest,
                "effectiveModel": { "provider": "deepseek", "name": "deepseek-reasoner" }
            }
        ],
        "results": [
            {
                "caseName": "c1",
                "variantName": "baseline",
                "isBaseline": true,
                "status": "completed",
                "configDigest": base_digest,
                "bodyDigest": base_digest,
                "configurationDigest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "effectiveModel": { "provider": "deepseek", "name": "deepseek-chat" }
            },
            {
                "caseName": "c1",
                "variantName": "cand-5",
                "isBaseline": false,
                "status": "completed",
                "candidateRevision": 5,
                "configDigest": cand_body_digest,
                "bodyDigest": cand_body_digest,
                "configurationDigest": cand_cfg_digest,
                "effectiveModel": { "provider": "deepseek", "name": "deepseek-reasoner" }
            }
        ]
    });

    let base_exp = FoundryTrialReceiptExpectation {
        workflow_id: "wf-unit-1".to_string(),
        base_revision: json!(4),
        expected_base_config_digest: Some(base_digest.to_string()),
        expected_candidate_config_digest: Some(cand_body_digest.to_string()),
        expected_base_body_digest: Some(base_digest.to_string()),
        candidate_revision: Some(json!(5)),
        expected_release: Some("rel-2026-12".to_string()),
        expected_ontology: Some("SupplyChain".to_string()),
        expected_dataset_snapshot_digest: Some(ds_digest.to_string()),
        expected_case_names: vec!["c1".to_string()],
        expected_variants: vec![
            FoundryTrialVariantExpectation {
                variant_name: "baseline".to_string(),
                is_baseline: true,
                expected_config_digest: Some(base_digest.to_string()),
                ..Default::default()
            },
            FoundryTrialVariantExpectation {
                variant_name: "cand-5".to_string(),
                is_baseline: false,
                candidate_revision: Some(json!(5)),
                expected_provider: Some("deepseek".to_string()),
                expected_model: Some("deepseek-reasoner".to_string()),
                expected_config_digest: Some(cand_body_digest.to_string()),
                expected_configuration_digest: Some(cand_cfg_digest.to_string()),
                expected_body_digest: Some(cand_body_digest.to_string()),
            },
        ],
        require_zero_blocked_cases: true,
        require_server_readback: true,
    };

    // Valid receipt with matching readback passes!
    let verified =
        verify_foundry_trial_receipt_payloads(&valid_receipt, Some(&valid_receipt), &base_exp)
            .expect("valid receipt must pass");
    assert!(verified.readback_verified);
    assert_eq!(verified.candidate_revision, Some(json!(5)));
    assert_eq!(verified.blocked_case_count, 0);

    // Missing readback when require_server_readback=true fails closed
    assert!(verify_foundry_trial_receipt_payloads(&valid_receipt, None, &base_exp).is_err());

    // Wrong workflowId fails closed
    let mut wrong_wf = valid_receipt.clone();
    wrong_wf["workflowId"] = json!("wf-other");
    assert!(verify_foundry_trial_receipt_payloads(&wrong_wf, Some(&wrong_wf), &base_exp).is_err());

    // Wrong baseRevision fails closed
    let mut wrong_rev = valid_receipt.clone();
    wrong_rev["baseRevision"] = json!(99);
    assert!(
        verify_foundry_trial_receipt_payloads(&wrong_rev, Some(&wrong_rev), &base_exp).is_err()
    );

    // Wrong effectiveModel fails closed
    let mut wrong_model = valid_receipt.clone();
    wrong_model["variants"][1]["effectiveModel"]["name"] = json!("wrong-model");
    wrong_model["results"][1]["effectiveModel"]["name"] = json!("wrong-model");
    assert!(
        verify_foundry_trial_receipt_payloads(&wrong_model, Some(&wrong_model), &base_exp).is_err()
    );

    // Wrong datasetSnapshot.digest fails closed
    let mut wrong_ds = valid_receipt.clone();
    wrong_ds["datasetSnapshot"]["digest"] =
        json!("dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd");
    assert!(verify_foundry_trial_receipt_payloads(&wrong_ds, Some(&wrong_ds), &base_exp).is_err());

    // Wrong configDigest fails closed
    let mut wrong_cfg = valid_receipt.clone();
    wrong_cfg["candidateConfigDigest"] =
        json!("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee");
    wrong_cfg["configDigest"] =
        json!("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee");
    wrong_cfg["variants"][1]["configDigest"] =
        json!("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee");
    wrong_cfg["results"][1]["configDigest"] =
        json!("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee");
    assert!(
        verify_foundry_trial_receipt_payloads(&wrong_cfg, Some(&wrong_cfg), &base_exp).is_err()
    );

    // blockedCounts exceeding observed blocked cells (silently dropped blocked cases) fails closed
    let mut dropped_blocked = valid_receipt.clone();
    dropped_blocked["blockedCounts"] = json!({ "total": 1 });
    assert!(
        verify_foundry_trial_receipt_payloads(&dropped_blocked, Some(&dropped_blocked), &base_exp)
            .is_err()
    );

    // Blocked cell with require_zero_blocked_cases=true fails closed
    let mut has_blocked = valid_receipt.clone();
    has_blocked["status"] = json!("partial_blocked");
    has_blocked["blockedCounts"] = json!({ "total": 1 });
    has_blocked["results"][1]["status"] = json!("blocked");
    has_blocked["results"][1]["blockedReason"] = json!("egress_policy_denied");
    assert!(
        verify_foundry_trial_receipt_payloads(&has_blocked, Some(&has_blocked), &base_exp).is_err()
    );

    // Invalid digestAlgorithm fails closed
    let mut bad_algo = valid_receipt.clone();
    bad_algo["digestAlgorithm"] = json!("sha1");
    assert!(verify_foundry_trial_receipt_payloads(&bad_algo, Some(&bad_algo), &base_exp).is_err());

    // Missing inputDigest fails closed
    let mut no_input_digest = valid_receipt.clone();
    no_input_digest
        .as_object_mut()
        .unwrap()
        .remove("inputDigest");
    assert!(
        verify_foundry_trial_receipt_payloads(&no_input_digest, Some(&no_input_digest), &base_exp)
            .is_err()
    );
}

#[tokio::test]
async fn eval_foundry_trial_unified_baseline_candidate_judge_budget_accounting() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_mcp = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let key_env = "MDN_TEST_UNIFIED_BUDGET_JUDGE_KEY";
    let _g_key = EnvVarGuard::set(key_env, "sk-unified-budget-judge-test-secret");

    let judge_calls = Arc::new(AtomicUsize::new(0));
    let judge_calls_srv = judge_calls.clone();
    let judge_router = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |Json(_body): Json<Value>| {
            let judge_calls_srv = judge_calls_srv.clone();
            async move {
                judge_calls_srv.fetch_add(1, Ordering::SeqCst);
                let content = json!({
                    "passed": true,
                    "score": 0.92,
                    "rationale": "Grounded and governed.",
                    "criteria_scores": { "accuracy": 0.92 }
                })
                .to_string();
                // 200 prompt + 100 completion = 300 tokens on gpt-4o -> estimate_tokens_cost_usd > 0
                Json(json!({
                    "id": "chatcmpl-unified-budget-judge",
                    "object": "chat.completion",
                    "choices": [{
                        "index": 0,
                        "message": { "role": "assistant", "content": content },
                        "finish_reason": "stop"
                    }],
                    "usage": {
                        "prompt_tokens": 200,
                        "completion_tokens": 100,
                        "total_tokens": 300
                    }
                }))
            }
        }),
    );
    let judge_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind unified budget judge");
    let judge_addr = judge_listener.local_addr().expect("addr");
    let judge_handle = tokio::spawn(async move {
        let _ = axum::serve(judge_listener, judge_router).await;
    });

    let mcp_state = MockFoundryEvalMcpState::new();
    let (mcp_url, mcp_handle) = spawn_mock_foundry_eval_mcp_server(mcp_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let mcp_server_id =
        register_test_foundry_mcp_server(&app, "foundry-unified-budget-mcp", &mcp_url).await;

    let (st_prov, prov_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/providers",
            json!({
                "provider_type": "openai_compatible",
                "name": "unified-budget-judge",
                "base_url": format!("http://{judge_addr}"),
                "default_model": "gpt-4o",
                "config": { "api_key_env": key_env }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_prov,
        StatusCode::OK,
        "create judge provider: {prov_body}"
    );

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "Unified Budget Accounting Suite" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    for idx in 1..=2 {
        let _: EvalCase = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/cases", dataset.id),
                json!({
                    "input": { "name": format!("budget-case-{idx}"), "object": { "type": "Order", "id": format!("ord-b-{idx}") } },
                    "expected": { "require_validation_passed": true },
                    "grading_policy": { "kind": "foundry_trial" }
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
    }

    // Part A: Generous cap — verify baseline + candidate + judge tokens and USD are ALL unified!
    // Per case: baseline=180 tok ($0.00045), candidate=180 tok ($0.00045), judge=300 tok (gpt-4o cost > 0)
    // Across 2 cases: baseline=360 tok ($0.0009), candidate=360 tok ($0.0009), judge=600 tok -> total=1320 tok
    let (st_a, body_a) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-budget-1",
                    "base_revision": 4,
                    "candidate_revision": 5
                },
                "execution_mode": "foundry_trial",
                "use_judge": true,
                "judge_profile": "unified-budget-judge",
                "max_cost_usd": 1.0
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_a, StatusCode::OK, "part A failed: {body_a}");
    let run_a: EvalRun = serde_json::from_value(body_a).expect("EvalRun A");
    assert_eq!(run_a.status, "completed");
    assert_eq!(judge_calls.load(Ordering::SeqCst), 2);
    let ba = run_a
        .details
        .pointer("/foundry_trial/budget_accounting")
        .expect("budget_accounting");
    assert_eq!(ba["baseline_total_tokens"], json!(360));
    assert_eq!(ba["candidate_total_tokens"], json!(360));
    assert_eq!(ba["judge_total_tokens"], json!(600));
    assert_eq!(ba["total_tokens"], json!(1320));
    let baseline_cost = ba["baseline_cost_usd"].as_f64().expect("baseline_cost");
    let candidate_cost = ba["candidate_cost_usd"].as_f64().expect("candidate_cost");
    let judge_cost = ba["judge_cost_usd"].as_f64().expect("judge_cost");
    let total_cost = ba["total_cost_usd"].as_f64().expect("total_cost");
    assert!((baseline_cost - 0.0009).abs() < 1e-9);
    assert!((candidate_cost - 0.0009).abs() < 1e-9);
    assert!(
        judge_cost > 0.0,
        "expected positive judge cost: {judge_cost}"
    );
    assert!((total_cost - (baseline_cost + candidate_cost + judge_cost)).abs() < 1e-9);
    assert_eq!(run_a.aggregate_stats["total_tokens"], json!(1320));
    assert!(
        (run_a.aggregate_stats["estimated_cost_usd"]
            .as_f64()
            .unwrap_or(0.0)
            - total_cost)
            .abs()
            < 1e-9
    );
    assert!(validate_eval_run_release_gate(&run_a, 0.9).is_ok());

    // Part B: Cap ($0.0012) is ABOVE candidate-only ($0.0009) but BELOW baseline+candidate ($0.0018)!
    // Must fail closed immediately AND short-circuit LLM judge (0 new judge calls)!
    let calls_before_b = judge_calls.load(Ordering::SeqCst);
    let (st_b, body_b) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-budget-1",
                    "base_revision": 4,
                    "candidate_revision": 5
                },
                "execution_mode": "foundry_trial",
                "use_judge": true,
                "judge_profile": "unified-budget-judge",
                "max_cost_usd": 0.0012
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK, "part B failed: {body_b}");
    let run_b: EvalRun = serde_json::from_value(body_b).expect("EvalRun B");
    assert_eq!(run_b.status, "failed");
    assert_eq!(run_b.details["budget_exceeded"], json!(true));
    assert_eq!(run_b.details["cost_budget_exceeded"], json!(true));
    assert_eq!(
        run_b
            .details
            .pointer("/foundry_trial/budget_accounting/budget_exceeded"),
        Some(&json!(true))
    );
    assert_eq!(run_b.details["blocked_cases"], json!(2));
    assert_eq!(
        judge_calls.load(Ordering::SeqCst),
        calls_before_b,
        "judge must be short-circuited once baseline+candidate already exceed max_cost_usd"
    );
    assert!(validate_eval_run_release_gate(&run_b, 0.0).is_err());

    // Part C: Cap is ABOVE baseline+candidate ($0.0018) AND ABOVE candidate+judge,
    // but BELOW unified baseline + candidate + judge!
    let cap_c = baseline_cost + candidate_cost + (judge_cost * 0.4);
    assert!(cap_c > baseline_cost + candidate_cost);
    assert!(cap_c < total_cost);
    let (st_c, body_c) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-budget-1",
                    "base_revision": 4,
                    "candidate_revision": 5
                },
                "execution_mode": "foundry_trial",
                "use_judge": true,
                "judge_profile": "unified-budget-judge",
                "max_cost_usd": cap_c
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_c, StatusCode::OK, "part C failed: {body_c}");
    let run_c: EvalRun = serde_json::from_value(body_c).expect("EvalRun C");
    assert_eq!(run_c.status, "failed");
    assert_eq!(run_c.details["budget_exceeded"], json!(true));
    assert_eq!(run_c.details["cost_budget_exceeded"], json!(true));
    assert!(
        run_c.details["blocked_cases"].as_i64().unwrap_or(0) >= 1,
        "expected overflowing case(s) blocked when judge pushes unified spend over cap"
    );
    assert!(validate_eval_run_release_gate(&run_c, 0.0).is_err());

    // Part D: Unified token cap (500 tokens: > candidate-only 360, < baseline 360 + candidate 360 = 720)
    let (st_d, body_d) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-budget-1",
                    "base_revision": 4,
                    "candidate_revision": 5
                },
                "execution_mode": "foundry_trial",
                "max_live_total_tokens": 500
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_d, StatusCode::OK, "part D failed: {body_d}");
    let run_d: EvalRun = serde_json::from_value(body_d).expect("EvalRun D");
    assert_eq!(run_d.status, "failed");
    assert_eq!(run_d.details["budget_exceeded"], json!(true));
    assert_eq!(
        run_d
            .details
            .pointer("/foundry_trial/budget_accounting/token_budget_exceeded"),
        Some(&json!(true))
    );
    assert!(validate_eval_run_release_gate(&run_d, 0.0).is_err());

    judge_handle.abort();
    mcp_handle.abort();
}

#[test]
fn eval_foundry_trial_gate2_receipt_verifier_cardinality_candidate_rev_and_blocked_counts() {
    use crate::eval_foundry_trial::{
        FoundryTrialReceiptExpectation, FoundryTrialVariantExpectation,
        verify_foundry_trial_receipt_payloads,
    };

    let base_digest = "4444444444444444444444444444444444444444444444444444444444444444";
    let cand_digest = "5555555555555555555555555555555555555555555555555555555555555555";
    let cand_cfg = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    let valid_receipt = json!({
        "receiptId": "rcpt-gate2-1",
        "digestAlgorithm": "mdn-jcs-v1",
        "inputDigest": "1111111111111111111111111111111111111111111111111111111111111111",
        "resultDigest": "2222222222222222222222222222222222222222222222222222222222222222",
        "receiptDigest": "3333333333333333333333333333333333333333333333333333333333333333",
        "workflowId": "wf-gate2",
        "baseRevision": 4,
        "candidateRevision": 5,
        "status": "completed",
        "blockedCounts": { "total": 0, "egress": 0 },
        "budget": { "callsUsed": 2, "costUsd": 0.001 },
        "variants": [
            {
                "name": "baseline",
                "isBaseline": true,
                "candidateRevision": null,
                "configDigest": base_digest
            },
            {
                "name": "cand-5",
                "isBaseline": false,
                "candidateRevision": 5,
                "configDigest": cand_digest,
                "configurationDigest": cand_cfg
            }
        ],
        "results": [
            {
                "caseName": "c1",
                "variantName": "baseline",
                "isBaseline": true,
                "status": "completed",
                "configDigest": base_digest
            },
            {
                "caseName": "c1",
                "variantName": "cand-5",
                "isBaseline": false,
                "status": "completed",
                "candidateRevision": 5,
                "configDigest": cand_digest,
                "configurationDigest": cand_cfg
            }
        ]
    });

    let exp = FoundryTrialReceiptExpectation {
        workflow_id: "wf-gate2".to_string(),
        base_revision: json!(4),
        candidate_revision: Some(json!(5)),
        expected_case_names: vec!["c1".to_string()],
        expected_variants: vec![
            FoundryTrialVariantExpectation {
                variant_name: "baseline".to_string(),
                is_baseline: true,
                ..Default::default()
            },
            FoundryTrialVariantExpectation {
                variant_name: "cand-5".to_string(),
                is_baseline: false,
                candidate_revision: Some(json!(5)),
                ..Default::default()
            },
        ],
        require_zero_blocked_cases: false,
        require_server_readback: true,
        ..Default::default()
    };

    assert!(
        verify_foundry_trial_receipt_payloads(&valid_receipt, Some(&valid_receipt), &exp).is_ok()
    );

    // 1a. Extra unrequested case on expected variant (even with datasetSnapshot absent!) -> MUST fail!
    let mut extra_case = valid_receipt.clone();
    extra_case["results"].as_array_mut().unwrap().push(json!({
        "caseName": "c2",
        "variantName": "cand-5",
        "isBaseline": false,
        "status": "completed",
        "candidateRevision": 5
    }));
    assert!(verify_foundry_trial_receipt_payloads(&extra_case, Some(&extra_case), &exp).is_err());

    // 1b. Extra unrequested variant in results -> MUST fail!
    let mut extra_var_cell = valid_receipt.clone();
    extra_var_cell["results"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "caseName": "c1",
            "variantName": "rogue-variant",
            "isBaseline": false,
            "status": "completed"
        }));
    assert!(
        verify_foundry_trial_receipt_payloads(&extra_var_cell, Some(&extra_var_cell), &exp)
            .is_err()
    );

    // 1c. Extra unrequested variant in variants[] summary -> MUST fail!
    let mut extra_var_summary = valid_receipt.clone();
    extra_var_summary["variants"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "name": "rogue-summary",
            "isBaseline": false
        }));
    assert!(
        verify_foundry_trial_receipt_payloads(&extra_var_summary, Some(&extra_var_summary), &exp)
            .is_err()
    );

    // 1d. Duplicate or empty expected_case_names -> MUST fail!
    let mut dup_exp = exp.clone();
    dup_exp.expected_case_names = vec!["c1".to_string(), "c1".to_string()];
    assert!(
        verify_foundry_trial_receipt_payloads(&valid_receipt, Some(&valid_receipt), &dup_exp)
            .is_err()
    );
    let mut empty_case_exp = exp.clone();
    empty_case_exp.expected_case_names = vec!["   ".to_string()];
    assert!(
        verify_foundry_trial_receipt_payloads(
            &valid_receipt,
            Some(&valid_receipt),
            &empty_case_exp
        )
        .is_err()
    );

    // 1e. expected_variants.is_empty() rejects duplicate caseName and extra unrequested case!
    let no_var_exp = FoundryTrialReceiptExpectation {
        workflow_id: "wf-gate2".to_string(),
        base_revision: json!(4),
        candidate_revision: Some(json!(5)),
        expected_case_names: vec!["c1".to_string()],
        expected_variants: vec![],
        require_zero_blocked_cases: false,
        require_server_readback: true,
        ..Default::default()
    };
    assert!(
        verify_foundry_trial_receipt_payloads(&valid_receipt, Some(&valid_receipt), &no_var_exp)
            .is_ok()
    );
    let mut dup_cell = valid_receipt.clone();
    dup_cell["results"].as_array_mut().unwrap().push(json!({
        "caseName": "c1",
        "variantName": "baseline",
        "isBaseline": true,
        "status": "completed"
    }));
    assert!(
        verify_foundry_trial_receipt_payloads(&dup_cell, Some(&dup_cell), &no_var_exp).is_err()
    );
    assert!(
        verify_foundry_trial_receipt_payloads(&extra_case, Some(&extra_case), &no_var_exp).is_err()
    );

    // 2a. Symmetric candidateRevision: baseline-only / inline-override (candidate_revision=None)
    // MUST reject non-null top-level, variant summary, or cell candidateRevision!
    let baseline_only_receipt = json!({
        "receiptId": "rcpt-gate2-base",
        "digestAlgorithm": "mdn-jcs-v1",
        "inputDigest": "1111111111111111111111111111111111111111111111111111111111111111",
        "resultDigest": "2222222222222222222222222222222222222222222222222222222222222222",
        "receiptDigest": "3333333333333333333333333333333333333333333333333333333333333333",
        "workflowId": "wf-gate2",
        "baseRevision": 4,
        "candidateRevision": null,
        "status": "completed",
        "blockedCounts": { "total": 0 },
        "variants": [{ "name": "baseline", "isBaseline": true, "candidateRevision": null }],
        "results": [{ "caseName": "c1", "variantName": "baseline", "isBaseline": true, "status": "completed" }]
    });
    let baseline_exp = FoundryTrialReceiptExpectation {
        workflow_id: "wf-gate2".to_string(),
        base_revision: json!(4),
        candidate_revision: None,
        expected_case_names: vec!["c1".to_string()],
        expected_variants: vec![FoundryTrialVariantExpectation {
            variant_name: "baseline".to_string(),
            is_baseline: true,
            candidate_revision: None,
            ..Default::default()
        }],
        require_zero_blocked_cases: false,
        require_server_readback: true,
        ..Default::default()
    };
    assert!(
        verify_foundry_trial_receipt_payloads(
            &baseline_only_receipt,
            Some(&baseline_only_receipt),
            &baseline_exp
        )
        .is_ok()
    );
    // Inline and readback can agree on a malformed identity or charge.
    // Exercise both explicit variant binding and the shared no-variant verifier.
    let mut legacy = valid_receipt.clone();
    for section in ["variants", "results"] {
        for entry in legacy[section].as_array_mut().unwrap() {
            entry.as_object_mut().unwrap().remove("isBaseline");
        }
        for (index, invalid_flag) in [(0, json!(false)), (1, json!(true)), (1, json!("false"))] {
            let mut bad = valid_receipt.clone();
            bad[section][index]["isBaseline"] = invalid_flag;
            for expected in [&exp, &no_var_exp] {
                let err =
                    verify_foundry_trial_receipt_payloads(&bad, Some(&bad), expected).unwrap_err();
                assert!(err.contains("isBaseline"), "{err}");
            }
        }
    }
    assert!(verify_foundry_trial_receipt_payloads(&legacy, Some(&legacy), &exp).is_ok());
    let mut substituted = baseline_only_receipt.clone();
    substituted["results"][0]["variantName"] = json!("another-variant");
    assert!(
        verify_foundry_trial_receipt_payloads(&substituted, Some(&substituted), &baseline_exp)
            .is_err()
    );

    for bad_cost in [json!(-0.1), json!("0.3"), Value::Null, json!({})] {
        for path in ["/budget", "/results/0", "/results/1"] {
            let mut bad = valid_receipt.clone();
            bad.pointer_mut(path).unwrap()["costUsd"] = bad_cost.clone();
            let err = verify_foundry_trial_receipt_payloads(&bad, Some(&bad), &exp).unwrap_err();
            assert!(err.contains("costUsd"), "{path}: {err}");
        }
    }

    let mut bad_top_cr = baseline_only_receipt.clone();
    bad_top_cr["candidateRevision"] = json!(5);
    assert!(
        verify_foundry_trial_receipt_payloads(&bad_top_cr, Some(&bad_top_cr), &baseline_exp)
            .is_err()
    );
    let mut bad_var_cr = baseline_only_receipt.clone();
    bad_var_cr["variants"][0]["candidateRevision"] = json!(5);
    assert!(
        verify_foundry_trial_receipt_payloads(&bad_var_cr, Some(&bad_var_cr), &baseline_exp)
            .is_err()
    );
    let mut bad_cell_cr = baseline_only_receipt.clone();
    bad_cell_cr["results"][0]["candidateRevision"] = json!(5);
    assert!(
        verify_foundry_trial_receipt_payloads(&bad_cell_cr, Some(&bad_cell_cr), &baseline_exp)
            .is_err()
    );

    // 2b. All candidate cells blocked + candidateRevision=null everywhere -> MUST fail closed!
    let mut blocked_no_proof = valid_receipt.clone();
    blocked_no_proof["status"] = json!("partial_blocked");
    blocked_no_proof["blockedCounts"] = json!({ "total": 1, "egress": 1 });
    blocked_no_proof["candidateRevision"] = Value::Null;
    blocked_no_proof["variants"][1]["candidateRevision"] = Value::Null;
    blocked_no_proof["results"][1]["status"] = json!("blocked");
    blocked_no_proof["results"][1]["blockedReason"] = json!("egress_policy_denied");
    blocked_no_proof["results"][1]["candidateRevision"] = Value::Null;
    assert!(
        verify_foundry_trial_receipt_payloads(&blocked_no_proof, Some(&blocked_no_proof), &exp)
            .is_err()
    );

    // 2c. All candidate cells blocked with cell candidateRevision=null, BUT variant summary proves 5 -> passes when require_zero_blocked_cases=false!
    let mut blocked_with_summary_proof = blocked_no_proof.clone();
    blocked_with_summary_proof["candidateRevision"] = json!(5);
    blocked_with_summary_proof["variants"][1]["candidateRevision"] = json!(5);
    assert!(
        verify_foundry_trial_receipt_payloads(
            &blocked_with_summary_proof,
            Some(&blocked_with_summary_proof),
            &exp
        )
        .is_ok()
    );

    // 2d. Baseline cell sneaking candidateRevision=5 on a candidate run -> MUST fail!
    let mut base_sneak_cr = valid_receipt.clone();
    base_sneak_cr["results"][0]["candidateRevision"] = json!(5);
    assert!(
        verify_foundry_trial_receipt_payloads(&base_sneak_cr, Some(&base_sneak_cr), &exp).is_err()
    );

    // 3a. blockedCounts component bypass: { "total": 0, "egress": 2 } -> MUST fail!
    let mut bc_bypass = valid_receipt.clone();
    bc_bypass["blockedCounts"] = json!({ "total": 0, "egress": 2 });
    assert!(verify_foundry_trial_receipt_payloads(&bc_bypass, Some(&bc_bypass), &exp).is_err());

    // 3b. blockedCounts negative or non-integer -> MUST fail!
    for bad_bc in [
        json!({ "total": -1 }),
        json!({ "egress": "0" }),
        json!({ "total": 0.5 }),
        json!([]),
    ] {
        let mut bad = valid_receipt.clone();
        bad["blockedCounts"] = bad_bc;
        assert!(verify_foundry_trial_receipt_payloads(&bad, Some(&bad), &exp).is_err());
    }

    // 3c. blockedCounts under-reporting (total=0 while 1 cell is blocked) -> MUST fail!
    let mut bc_under = blocked_with_summary_proof.clone();
    bc_under["blockedCounts"] = json!({ "total": 0 });
    assert!(verify_foundry_trial_receipt_payloads(&bc_under, Some(&bc_under), &exp).is_err());

    // 3d. blockedCounts over-reporting (total=2, egress=2 while 1 cell is blocked) -> MUST fail!
    let mut bc_over = blocked_with_summary_proof.clone();
    bc_over["blockedCounts"] = json!({ "total": 2, "egress": 2 });
    assert!(verify_foundry_trial_receipt_payloads(&bc_over, Some(&bc_over), &exp).is_err());
}

#[tokio::test]
async fn eval_foundry_trial_gate2_flat_field_normalization_llm_provider_aliases_and_rev_cap() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_mcp = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_eval = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");

    let mcp_state = MockFoundryEvalMcpState::new();
    let (mcp_url, server_handle) = spawn_mock_foundry_eval_mcp_server(mcp_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let mcp_server_id =
        register_test_foundry_mcp_server(&app, "foundry-gate2-p1-3-mcp", &mcp_url).await;

    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "Gate2 P1-3 Input Hardening Suite" }),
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
                "input": { "name": "p1-3-case", "object": { "type": "Order", "id": "ord-p1-3" } },
                "expected": { "require_validation_passed": true },
                "grading_policy": { "kind": "foundry_trial" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Capitalized / hyphenated / null flat fields on foundry_workflow_revision -> HTTP 400!
    let bad_flat_payloads = vec![
        json!({ "mcp_server_id": mcp_server_id, "workflow_id": "wf-1", "base_revision": 4, "Provider": "synthetic-provider", "Model": "fixture-fast-model" }),
        json!({ "mcp_server_id": mcp_server_id, "workflow_id": "wf-1", "base_revision": 4, "System-Prompt": "Cite policy." }),
        json!({ "mcp_server_id": mcp_server_id, "workflow_id": "wf-1", "base_revision": 4, "No_Tool_Reminder": "Call tools." }),
        json!({ "mcp_server_id": mcp_server_id, "workflow_id": "wf-1", "base_revision": 4, "provider": null }),
    ];
    for (idx, target_ref) in bad_flat_payloads.into_iter().enumerate() {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/runs", dataset.id),
                json!({
                    "target_kind": "foundry_workflow_revision",
                    "target_ref": target_ref,
                    "execution_mode": "foundry_trial"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "flat-field case {idx} must return 400, got: {body}"
        );
    }

    // 2. Dangling target_ref.llm.provider -> HTTP 400!
    let bad_llm_provider_payloads = vec![
        json!({ "provider": "openai", "systemPrompt": "Be concise." }),
        json!({ "provider": "openai", "model": null, "systemPrompt": "Be concise." }),
        json!({ "provider": "openai", "model": { "provider": "deepseek", "name": "deepseek-chat" } }),
        json!({ "provider": "   ", "model": "gpt-4o" }),
        json!({ "provider": 42, "model": "gpt-4o" }),
    ];
    for (idx, llm_val) in bad_llm_provider_payloads.into_iter().enumerate() {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/runs", dataset.id),
                json!({
                    "target_kind": "foundry_workflow_revision",
                    "target_ref": {
                        "mcp_server_id": mcp_server_id,
                        "workflow_id": "wf-1",
                        "base_revision": 4,
                        "llm": llm_val
                    },
                    "execution_mode": "foundry_trial"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "dangling llm.provider case {idx} must return 400, got: {body}"
        );
    }

    // 3. Conflicting dual aliases -> HTTP 400!
    let conflicting_alias_payloads = vec![
        json!({
            "mcp_server_id": mcp_server_id,
            "workflow_id": "wf-1",
            "base_revision": 4,
            "candidate_revision": 2,
            "candidateRevision": 3
        }),
        json!({
            "mcp_server_id": mcp_server_id,
            "workflow_id": "wf-1",
            "base_revision": 4,
            "llm": {
                "systemPrompt": "Prompt A",
                "system_prompt": "Prompt B"
            }
        }),
    ];
    for (idx, target_ref) in conflicting_alias_payloads.into_iter().enumerate() {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/runs", dataset.id),
                json!({
                    "target_kind": "foundry_workflow_revision",
                    "target_ref": target_ref,
                    "execution_mode": "foundry_trial"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "conflicting alias case {idx} must return 400, got: {body}"
        );
    }

    // 4. P2-3: Positive revision exceeding i32::MAX (2_147_483_647) -> HTTP 400!
    for bad_rev_ref in [
        json!({ "mcp_server_id": mcp_server_id, "workflow_id": "wf-1", "base_revision": 2_147_483_648_u64 }),
        json!({ "mcp_server_id": mcp_server_id, "workflow_id": "wf-1", "base_revision": 4, "candidate_revision": "2147483648" }),
    ] {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/runs", dataset.id),
                json!({
                    "target_kind": "foundry_workflow_revision",
                    "target_ref": bad_rev_ref,
                    "execution_mode": "foundry_trial"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "revision overflow must return 400, got: {body}"
        );
    }

    // 5. Negative max_cost_usd -> HTTP 400!
    let (st_neg, body_neg) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-1",
                    "base_revision": 4
                },
                "execution_mode": "foundry_trial",
                "max_cost_usd": -0.5
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_neg,
        StatusCode::BAD_REQUEST,
        "negative max_cost_usd: {body_neg}"
    );

    // Zero trial RPCs should have been dispatched for any rejected input!
    assert_eq!(mcp_state.trial_calls.load(Ordering::SeqCst), 0);

    // 6. Null-alias fallback: {"candidate_revision": null, "candidateRevision": 5} MUST resolve to 5!
    let (st_alias, body_alias) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-1",
                    "base_revision": null,
                    "baseRevision": 4,
                    "candidate_revision": null,
                    "candidateRevision": 5
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_alias,
        StatusCode::OK,
        "null-alias fallback failed: {body_alias}"
    );
    let run_alias: EvalRun = serde_json::from_value(body_alias).expect("EvalRun alias");
    assert_eq!(run_alias.status, "completed");
    assert_eq!(
        run_alias
            .details
            .pointer("/foundry_trial/candidate_revision"),
        Some(&json!(5))
    );
    assert_eq!(
        run_alias.details.pointer("/foundry_trial/variant_name"),
        Some(&json!("candidate-rev-5"))
    );
    assert!(validate_eval_run_release_gate(&run_alias, 0.9).is_ok());

    // 7. Positive controls: valid llm.provider + string llm.model, null-alias systemPrompt, and max i32::MAX base_revision!
    let (st_pos, body_pos) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", dataset.id),
            json!({
                "target_kind": "foundry_workflow_revision",
                "target_ref": {
                    "mcp_server_id": mcp_server_id,
                    "workflow_id": "wf-1",
                    "base_revision": 2_147_483_647_u64,
                    "llm": {
                        "provider": "deepseek",
                        "model": "deepseek-chat",
                        "systemPrompt": null,
                        "system_prompt": "Cite policy strictly."
                    }
                },
                "execution_mode": "foundry_trial"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        st_pos,
        StatusCode::OK,
        "positive controls failed: {body_pos}"
    );
    let run_pos: EvalRun = serde_json::from_value(body_pos).expect("EvalRun pos");
    assert_eq!(run_pos.status, "completed");
    assert!(validate_eval_run_release_gate(&run_pos, 0.9).is_ok());

    server_handle.abort();
}

#[test]
fn eval_foundry_trial_gate2_non_finite_budget_guard_and_cross_trial_effective_cost_floor() {
    use crate::eval_foundry_trial::{FoundryTrialBatchBudget, check_unified_budget_exceeded};

    // 1. P1-4: Non-finite / negative total_cost_usd fails closed even when cap is finite or +Inf!
    for bad_cost in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01] {
        let mut b = FoundryTrialBatchBudget {
            total_cost_usd: bad_cost,
            ..Default::default()
        };
        let res = check_unified_budget_exceeded(&mut b, Some(1.0), None, false);
        assert!(res.is_some(), "total_cost_usd={bad_cost} must fail closed");
        assert!(b.budget_exceeded);
        assert!(b.cost_budget_exceeded);
        assert!(b.non_finite_cost_observed);
    }

    // 2. P1-4: Non-finite / negative cap fails closed even when spend is 0.0!
    for bad_cap in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.001] {
        let mut b = FoundryTrialBatchBudget::default();
        let res = check_unified_budget_exceeded(&mut b, Some(bad_cap), None, false);
        assert!(res.is_some(), "cap={bad_cap} must fail closed");
        assert!(b.budget_exceeded);
        assert!(b.cost_budget_exceeded);
    }

    // 3. P1-4: Both total_cost_usd=+Inf and cap=+Inf fails closed!
    let mut both_inf = FoundryTrialBatchBudget {
        total_cost_usd: f64::INFINITY,
        ..Default::default()
    };
    assert!(
        check_unified_budget_exceeded(&mut both_inf, Some(f64::INFINITY), None, false).is_some()
    );

    // 4. P1-4: Non-finite or negative judge cost poisons non_finite_cost_observed and fails closed
    // without putting NaN into total_cost_usd!
    for bad_judge_cost in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.05] {
        let mut b = FoundryTrialBatchBudget::default();
        b.record_foundry_chunk_costs(0.01, 0.01, 0.02);
        b.record_judge_usage(100, 50, 150, bad_judge_cost);
        assert!(
            b.non_finite_cost_observed,
            "judge cost={bad_judge_cost} must flag non_finite_cost_observed"
        );
        assert!(b.budget_exceeded);
        assert!(b.cost_budget_exceeded);
        assert!(b.total_cost_usd.is_finite());
        assert!(check_unified_budget_exceeded(&mut b, None, None, false).is_some());
    }

    // 5. P2-2: Cross-trial merge_from sums per-trial effective cost floor (0.10 + 0.08 = 0.18, NOT max(0.12, 0.13) = 0.13)!
    let mut trial1 = FoundryTrialBatchBudget::default();
    trial1.record_foundry_chunk_costs(0.03, 0.02, 0.10);
    assert!((trial1.foundry_effective_cost_usd - 0.10).abs() < 1e-12);
    assert!((trial1.total_cost_usd - 0.10).abs() < 1e-12);

    let mut trial2 = FoundryTrialBatchBudget::default();
    trial2.record_foundry_chunk_costs(0.04, 0.04, 0.02);
    assert!((trial2.foundry_effective_cost_usd - 0.08).abs() < 1e-12);
    assert!((trial2.total_cost_usd - 0.08).abs() < 1e-12);

    let mut merged = FoundryTrialBatchBudget::default();
    merged.merge_from(&trial1);
    merged.merge_from(&trial2);
    assert!(
        (merged.foundry_effective_cost_usd - 0.18).abs() < 1e-12,
        "expected merged foundry_effective_cost_usd=0.18, got {}",
        merged.foundry_effective_cost_usd
    );
    assert!(
        (merged.total_cost_usd - 0.18).abs() < 1e-12,
        "expected merged total_cost_usd=0.18, got {}",
        merged.total_cost_usd
    );

    // Multi-chunk batch in a single FoundryTrialBatchBudget preserves same 0.18 floor!
    let mut multi_chunk = FoundryTrialBatchBudget::default();
    multi_chunk.record_foundry_chunk_costs(0.03, 0.02, 0.10);
    multi_chunk.record_foundry_chunk_costs(0.04, 0.04, 0.02);
    assert!((multi_chunk.foundry_effective_cost_usd - 0.18).abs() < 1e-12);
    assert!((multi_chunk.total_cost_usd - 0.18).abs() < 1e-12);
}

/// Count actual candidate and judge requests made by the live replay route.
pub(super) struct ReplayProbe {
    app: Router,
    agent: Uuid,
    pub(super) calls: Arc<Mutex<Vec<String>>>,
    server: tokio::task::JoinHandle<()>,
    _env: [EnvVarGuard; 3],
}

impl Drop for ReplayProbe {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn eval_post(app: &Router, path: &str, body: Value) -> Value {
    let (status, answer) = request_value(
        app.clone(),
        json_request_with_headers("POST", path, body, &[("x-mdn-agents-roles", "admin")]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{path}: {answer}");
    answer
}

impl ReplayProbe {
    pub(super) async fn new(app: Router) -> Self {
        Self::with_alias(app, "case-models").await
    }

    async fn with_alias(app: Router, alias: &str) -> Self {
        let env = [
            EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1"),
            EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1"),
            EnvVarGuard::set("MDN_AGENTS_TEST_SOURCE_KEY", "local-test-key"),
        ];
        let calls = Arc::new(Mutex::new(Vec::new()));
        let captured = calls.clone();
        let router = Router::new().route("/v1/chat/completions", axum::routing::post(
            move |Json(body): Json<Value>| {
                let captured = captured.clone();
                async move {
                    let model = body["model"].as_str().unwrap();
                    captured.lock().unwrap().push(model.to_string());
                    let content = if model == "judge-2" {
                        json!({"passed":true,"score":1.0,"rationale":"Correct."}).to_string()
                    } else { "Answer.".into() };
                    Json(json!({"choices":[{"message":{"role":"assistant","content":content},"finish_reason":"stop"}],
                        "usage":{"prompt_tokens":10,"completion_tokens":3,"total_tokens":13}}))
                }
            }
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        eval_post(
            &app,
            "/api/providers",
            json!({"provider_type":"openai_compatible","name":"case-models","base_url":endpoint,
            "default_model":"candidate-1","config":{"api_key_env":"MDN_AGENTS_TEST_SOURCE_KEY", "clearance_provider":alias}}),
        )
        .await;
        eval_post(
            &app,
            "/api/eval/judge-profiles",
            json!({"name":"source-judge","mode":"provider",
            "provider_name":"case-models","model":"judge-2"}),
        )
        .await;
        let agent = eval_post(
            &app,
            "/api/agents",
            json!({"name":"Replay probe","kind":"worker","provider":"case-models",
            "model":"candidate-1","tools":[],"system_prompt":"Answer briefly."}),
        )
        .await;
        Self {
            app,
            agent: Uuid::parse_str(agent["id"].as_str().unwrap()).unwrap(),
            calls,
            server,
            _env: env,
        }
    }

    async fn dataset(&self) -> Uuid {
        let dataset = eval_post(
            &self.app,
            "/api/eval/datasets",
            json!({"name":format!("suite-{}",Uuid::new_v4())}),
        )
        .await;
        Uuid::parse_str(dataset["id"].as_str().unwrap()).unwrap()
    }

    async fn case(&self, input: Value, grading_policy: Value) -> Uuid {
        self.case_with_expected(input, json!({"contains":["Answer"]}), grading_policy)
            .await
    }

    async fn case_with_expected(
        &self,
        input: Value,
        expected: Value,
        grading_policy: Value,
    ) -> Uuid {
        let dataset = self.dataset().await;
        eval_post(
            &self.app,
            &format!("/api/eval/datasets/{dataset}/cases"),
            json!({"input":input,"expected":expected,"grading_policy":grading_policy}),
        )
        .await;
        dataset
    }

    pub(super) async fn run(&self, dataset: Uuid, target: Value, judge: bool) -> Value {
        let mut input = json!({"agent_id":self.agent,"execution_mode":"live_replay","target_ref":target,"use_judge":judge});
        if judge {
            input["judge_profile"] = json!("source-judge");
        }
        eval_post(
            &self.app,
            &format!("/api/eval/datasets/{dataset}/runs"),
            input,
        )
        .await
    }
}

#[tokio::test]
async fn ordinary_text_classification_does_not_require_foundry() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let probe = ReplayProbe::new(build_router(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
    for category in [json!("spam"), json!("CONFIDENTIAL")] {
        let dataset = probe
            .case(
                json!({"prompt":"Read mail","classification":category}),
                json!({"kind":"final_answer"}),
            )
            .await;
        probe.run(dataset, json!({}), false).await;
        assert_eq!(
            std::mem::take(&mut *probe.calls.lock().unwrap()),
            ["candidate-1"]
        );
    }
}

fn full_label() -> Value {
    json!({"sensitivity":"RESTRICTED","compartments":(1..=65).map(|i| format!("c{i:03}")).collect::<Vec<_>>()})
}

async fn source_probe() -> (
    ReplayProbe,
    MockFoundryEvalMcpState,
    Uuid,
    tokio::task::JoinHandle<()>,
) {
    let probe = ReplayProbe::new(build_router(test_state_with_worker(Arc::new(
        InlineExecutionWorker,
    ))))
    .await;
    let mock = MockFoundryEvalMcpState::new();
    let (url, handle) = spawn_mock_foundry_eval_mcp_server(mock.clone()).await;
    let id = register_test_mcp_server(
        &probe.app,
        "case-source",
        &url,
        &[
            "evaluate_ontology",
            "ontology_trial_workflow_step",
            "ontology_get_trial_workflow_receipt",
            "ontology_check_model_clearance",
            "ontology_evaluation_cases_from_set",
            "query_ontology",
        ],
    )
    .await;
    (probe, mock, id, handle)
}

#[tokio::test]
async fn expected_source_enlarges_the_judge_check_only() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    *mock.denied_type.lock().unwrap() = Some("Payroll");
    let dataset = probe
        .case_with_expected(
            json!({"prompt":"Read.", "mcp_server_id":id,"target_type":"Employee",
            "data_classification":{"sensitivity":"INTERNAL","compartments":["EU"]}}),
            json!({"contains":["Answer"],"object":{"type":"Payroll"},
            "classification":{"sensitivity":"RESTRICTED","compartments":["HR"]}}),
            json!({"kind":"final_answer"}),
        )
        .await;
    let run = probe.run(dataset, json!({}), true).await;
    assert_eq!(*probe.calls.lock().unwrap(), ["candidate-1"]);
    let checks = mock.clearance_requests.lock().await;
    assert_eq!(checks.len(), 3);
    assert_eq!(checks[0]["model"], "candidate-1");
    assert_eq!(checks[0]["targetType"], "Employee");
    assert_eq!(
        checks[0]["classification"],
        json!({"sensitivity":"INTERNAL","compartments":["EU"]})
    );
    for (check, ty) in checks[1..].iter().zip(["Employee", "Payroll"]) {
        assert_eq!(check["model"], "judge-2");
        assert_eq!(check["targetType"], ty);
        assert_eq!(
            check["classification"],
            json!({"sensitivity":"RESTRICTED","compartments":["EU","HR"]})
        );
    }
    let details = &run["details"]["cases"][0]["details"];
    assert_eq!(details["blocked"], true);
    assert_eq!(
        details["judge_verdict"]["clearance_check"]["allowed"],
        false
    );
    server.abort();
}

#[tokio::test]
async fn expected_source_server_and_ordinary_category_are_distinct() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    let dataset = probe
        .case_with_expected(
            json!({"prompt":"Read."}),
            json!({"classification":"invoice"}),
            json!({"kind":"final_answer"}),
        )
        .await;
    probe.run(dataset, json!({}), true).await;
    assert_eq!(
        std::mem::take(&mut *probe.calls.lock().unwrap()),
        ["candidate-1", "judge-2"]
    );
    assert_eq!(mock.clearance_calls.load(Ordering::SeqCst), 0);
    mock.clearance_allowed.store(false, Ordering::SeqCst);
    let dataset = probe
        .case_with_expected(
            json!({"prompt":"Read."}),
            json!({"mcpServerId":id}),
            json!({"kind":"final_answer"}),
        )
        .await;
    let run = probe.run(dataset, json!({}), true).await;
    assert_eq!(*probe.calls.lock().unwrap(), ["candidate-1"]);
    assert_eq!(mock.clearance_requests.lock().await[0]["model"], "judge-2");
    assert_eq!(run["details"]["cases"][0]["details"]["blocked"], true);
    server.abort();
}

#[tokio::test]
async fn marked_expected_category_preserves_the_input_label_for_the_judge() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    for (expected, sensitivity) in [
        (json!({"classification":"invoice"}), Some("CONFIDENTIAL")),
        (
            json!({"classification":{"category":"invoice"}}),
            Some("CONFIDENTIAL"),
        ),
        (json!({"classification":42}), Some("CONFIDENTIAL")),
        (json!({"classification":"RESTRICTED"}), Some("RESTRICTED")),
        (json!({"classification":{"sensitivity":"invoice"}}), None),
        (json!({"data_classification":"invoice"}), None),
    ] {
        let dataset = probe.case_with_expected(
            json!({"final_answer":"Answer","data_classification":{"sensitivity":"CONFIDENTIAL","compartments":["EU"]}}),
            expected.clone(),
            json!({"kind":"judge","judge_profile":"source-judge","mcp_server_id":id}),
        ).await;
        let run = eval_post(
            &probe.app, &format!("/api/eval/datasets/{dataset}/runs"),
            json!({"agent_id":probe.agent,"execution_mode":"trajectory_replay","judge_profile":"source-judge"}),
        ).await;
        let checks = std::mem::take(&mut *mock.clearance_requests.lock().await);
        let calls = std::mem::take(&mut *probe.calls.lock().unwrap());
        if let Some(level) = sensitivity {
            assert_eq!(calls, ["judge-2"], "{expected}");
            assert_eq!(checks.len(), 1);
            assert_eq!(
                checks[0]["classification"],
                json!({"sensitivity":level,"compartments":["EU"]})
            );
        } else {
            assert!(checks.is_empty() && calls.is_empty(), "{expected}");
            let evidence = &run["details"]["cases"][0]["details"]["clearance_check"];
            assert_eq!(evidence["error_code"], "INVALID_FOUNDRY_SOURCE");
        }
    }
    server.abort();
}

#[tokio::test]
async fn expected_source_second_check_error_names_both_types_and_preserves_status() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    *mock.fail_type.lock().unwrap() = Some("Payroll");
    for judge_only in [false, true] {
        let mut input = json!({"prompt":"Read.","mcp_server_id":id,"target_type":"Employee"});
        let mut expected = json!({"contains":["Answer"]});
        let source = if judge_only {
            &mut expected
        } else {
            &mut input
        };
        source["object"] = json!({"type":"Payroll"});
        let dataset = probe
            .case_with_expected(input, expected, json!({"kind":"final_answer"}))
            .await;
        let run = probe.run(dataset, json!({}), true).await;
        let calls = std::mem::take(&mut *probe.calls.lock().unwrap());
        let details = &run["details"]["cases"][0]["details"];
        let check = if judge_only {
            assert_eq!(calls, ["candidate-1"]);
            &details["judge_verdict"]["clearance_check"]
        } else {
            assert!(calls.is_empty());
            &details["clearance_check"]
        };
        assert_eq!(check["target_types"], json!(["Employee", "Payroll"]));
        assert_eq!(check["http_status"], 503);
        assert_eq!(check["allowed"], false);
        assert!(!run.to_string().contains("private check response"));
    }
    server.abort();
}

#[tokio::test]
async fn expected_source_alone_can_require_a_trajectory_judge_check() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    mock.clearance_allowed.store(false, Ordering::SeqCst);
    let dataset = probe
        .case_with_expected(
            json!({"final_answer":"Answer"}),
            json!({"mcp_server_id":id,"target_type":"Payroll"}),
            json!({"kind":"judge","judge_profile":"source-judge"}),
        )
        .await;
    let run = eval_post(
        &probe.app,
        &format!("/api/eval/datasets/{dataset}/runs"),
        json!({"agent_id":probe.agent,"execution_mode":"trajectory_replay","judge_profile":"source-judge"}),
    )
    .await;
    assert!(probe.calls.lock().unwrap().is_empty());
    let check = &run["details"]["cases"][0]["details"]["clearance_check"];
    assert_eq!(check["target_types"], json!(["Payroll"]));
    assert_eq!(check["allowed"], false);
    server.abort();
}

#[tokio::test]
async fn expected_source_counts_for_both_kinds_of_trial_judge() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    *mock.denied_type.lock().unwrap() = Some("Payroll");
    for (kind, target) in [
        (
            "foundry_function",
            json!({"mcp_server_id":id,"function_name":"employee_pay"}),
        ),
        (
            "foundry_workflow_revision",
            json!({"mcp_server_id":id,"workflow_id":"wf-expected","base_revision":4,"candidate_revision":5}),
        ),
    ] {
        let dataset = probe
            .case_with_expected(
                json!({"inputs":{}}),
                json!({"targetType":"Payroll"}),
                json!({"kind":"judge"}),
            )
            .await;
        let run = eval_post(
            &probe.app,
            &format!("/api/eval/datasets/{dataset}/runs"),
            json!({"target_kind":kind,"target_ref":target,"execution_mode":"foundry_trial",
                   "use_judge":true,"judge_profile":"source-judge"}),
        )
        .await;
        assert!(probe.calls.lock().unwrap().is_empty(), "{kind}");
        let evidence = &run["details"]["cases"][0]["details"]["judge_verdict"]["clearance_check"];
        assert_eq!(evidence["allowed"], false, "{run}");
        assert!(
            evidence["target_types"]
                .as_array()
                .unwrap()
                .contains(&json!("Payroll"))
        );
    }
    server.abort();
}

async fn workflow_trial(probe: &ReplayProbe, dataset: Uuid, server: Uuid, label: Value) -> Value {
    let mut target = json!({"mcp_server_id":server,"workflow_id":"wf-trial","base_revision":4,"candidate_revision":5});
    if !label.is_null() {
        target["data_classification"] = label;
    }
    eval_post(
        &probe.app,
        &format!("/api/eval/datasets/{dataset}/runs"),
        json!({"target_kind":"foundry_workflow_revision","target_ref":target,"execution_mode":"foundry_trial"}),
    )
    .await
}

#[tokio::test]
async fn workflow_trial_joins_only_the_inputs_policy_and_target_of_this_call() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    let dataset = probe
        .case_with_expected(
            json!({"inputs":{},"data_classification":{"sensitivity":"INTERNAL","compartments":["EU"]}}),
            json!({"classification":{"sensitivity":"RESTRICTED","compartments":["Answer"]}}),
            json!({"kind":"foundry_trial"}),
        )
        .await;
    eval_post(
        &probe.app,
        &format!("/api/eval/datasets/{dataset}/cases"),
        json!({"input":{"inputs":{}},"grading_policy":{"kind":"foundry_trial",
            "classification":{"sensitivity":"CONFIDENTIAL","compartments":["HR"]}}}),
    )
    .await;
    workflow_trial(
        &probe,
        dataset,
        id,
        json!({"sensitivity":"internal","compartments":["Ops"]}),
    )
    .await;
    drop(probe);
    drop(_env);
    let requests = mock.captured_trial_requests.lock().await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["cases"].as_array().unwrap().len(), 2);
    assert_eq!(
        requests[0]["classification"],
        json!({"sensitivity":"CONFIDENTIAL","compartments":["EU","HR","Ops"]})
    );
    server.abort();
}

#[tokio::test]
async fn workflow_trial_blocks_invalid_sources_before_sending_case_text() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    let mut results = Vec::new();
    for (source, field) in [
        (
            json!({"data_classification":"UNKNOWN"}),
            "data_classification",
        ),
        (json!({"mcp_server_id":Uuid::new_v4()}), "mcp_server_id"),
    ] {
        let dataset = probe
            .case(json!({"inputs":{"text":"withheld"}}), source)
            .await;
        results.push((
            workflow_trial(&probe, dataset, id, Value::Null).await,
            field,
        ));
    }
    drop(probe);
    drop(_env);
    assert_eq!(mock.trial_calls.load(Ordering::SeqCst), 0);
    for (run, field) in results {
        let details = &run["details"]["cases"][0]["details"];
        assert_eq!(details["blocked"], true, "{run}");
        assert!(
            details["blocked_reason"]
                .as_str()
                .unwrap()
                .starts_with(&format!("clearance_denied: Foundry source field {field}."))
        );
    }
    server.abort();
}

#[tokio::test]
async fn workflow_trial_omits_unlabelled_field_and_preserves_mixed_case_outcomes() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    let dataset = probe
        .case(
            json!({"inputs":{"text":"withheld"},"classification":"invalid"}),
            json!({"kind":"foundry_trial"}),
        )
        .await;
    let valid = eval_post(
        &probe.app,
        &format!("/api/eval/datasets/{dataset}/cases"),
        json!({"input":{"name":"public-case","inputs":{}},"expected":{"data_classification":"RESTRICTED"},
               "grading_policy":{"kind":"foundry_trial"}}),
    )
    .await;
    let run = workflow_trial(&probe, dataset, id, Value::Null).await;
    drop(probe);
    drop(_env);
    let requests = mock.captured_trial_requests.lock().await;
    assert_eq!(requests.len(), 1);
    assert!(requests[0].get("classification").is_none());
    assert_eq!(requests[0]["cases"].as_array().unwrap().len(), 1);
    assert_eq!(requests[0]["cases"][0]["name"], "public-case");
    assert!(!requests[0].to_string().contains("withheld"));
    let cases = run["details"]["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 2);
    for case in cases {
        if case["case_id"] == valid["id"] {
            assert!(case["details"]["foundry_receipt_id"].is_string(), "{case}");
        } else {
            assert_eq!(case["details"]["blocked"], true, "{case}");
            assert!(case["details"]["foundry_receipt_id"].is_null());
        }
    }
    server.abort();
}

async fn trial_with_judge(
    probe: &ReplayProbe,
    server_id: Uuid,
    input: Value,
    mut target: Value,
) -> Value {
    let workflow = target.get("workflow_id").is_some();
    let kind = if workflow {
        "foundry_workflow_revision"
    } else {
        "foundry_function"
    };
    if !workflow {
        target["function_name"] = json!("employee_pay");
    }
    target["mcp_server_id"] = json!(server_id);
    let dataset = probe
        .case(
            input,
            json!({"kind":if workflow {"foundry_trial"} else {"foundry_eval_function"}}),
        )
        .await;
    let run = eval_post(
        &probe.app,
        &format!("/api/eval/datasets/{dataset}/runs"),
        json!({"target_kind":kind,"target_ref":target,"execution_mode":"foundry_trial",
               "use_judge":true,"judge_profile":"source-judge"}),
    )
    .await;
    let evidence = &run["details"]["cases"][0]["details"]["judge_verdict"]["clearance_check"];
    assert!(evidence.is_object(), "{run}");
    evidence.clone()
}

#[tokio::test]
async fn trial_clearance_checks_the_case_and_the_function_target_before_judging() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    *mock.denied_type.lock().unwrap() = Some("Payroll");
    let evidence = trial_with_judge(
        &probe,
        id,
        json!({"object":{"type":"Employee","id":"e1"},"inputs":{"employee":"e1"}}),
        json!({"target_type":"Payroll"}),
    )
    .await;
    assert_eq!(probe.calls.lock().unwrap().len(), 0);
    let checks = mock.clearance_requests.lock().await;
    assert_eq!(checks.len(), 2);
    assert_eq!(checks[0]["targetType"], "Employee");
    assert_eq!(checks[1]["targetType"], "Payroll");
    assert_eq!(evidence["target_types"], json!(["Employee", "Payroll"]));
    assert_eq!(evidence["allowed"], false);
    server.abort();
}

#[tokio::test]
async fn trial_clearance_joins_function_output_with_the_case_and_target() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    *mock.batch_label.lock().unwrap() =
        Some(json!({"sensitivity":"RESTRICTED","compartments":["HR"]}));
    *mock.denied_compartment.lock().unwrap() = Some("HR");
    let evidence = trial_with_judge(
        &probe,
        id,
        json!({"inputs":{},"data_classification":{"sensitivity":"INTERNAL","compartments":["EU"]}}),
        json!({"classification":{"sensitivity":"INTERNAL","compartments":["Finance"]}}),
    )
    .await;
    let checks = mock.clearance_requests.lock().await;
    assert_eq!(checks.len(), 1);
    assert!(checks[0].get("targetType").is_none());
    assert_eq!(
        checks[0]["classification"],
        json!({"sensitivity":"RESTRICTED","compartments":["EU","Finance","HR"]})
    );
    assert_eq!(evidence["allowed"], false);
    assert_eq!(evidence["classification_known"], true);
    assert!(probe.calls.lock().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn trial_clearance_without_a_response_label_keeps_known_restrictions_but_marks_unknown() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    let evidence = trial_with_judge(
        &probe,
        id,
        json!({"inputs":{},"classification":"CONFIDENTIAL"}),
        json!({"target_type":null,"targetType":"  "}),
    )
    .await;
    let checks = mock.clearance_requests.lock().await;
    assert_eq!(checks.len(), 1);
    assert!(checks[0].get("targetType").is_none());
    assert_eq!(checks[0]["classification"]["sensitivity"], "CONFIDENTIAL");
    assert_eq!(evidence["classification_known"], false);
    assert_eq!(*probe.calls.lock().unwrap(), ["judge-2"]);
    server.abort();
}

#[tokio::test]
async fn trial_clearance_validates_both_type_aliases_even_with_a_case_type() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    for key in ["target_type", "targetType"] {
        let evidence = trial_with_judge(
            &probe,
            id,
            json!({"object":{"type":"Employee","id":"e1"}}),
            json!({(key):17}),
        )
        .await;
        assert_eq!(evidence["field"], key);
        assert_eq!(evidence["checked"], false);
        assert_eq!(evidence["allowed"], false);
    }
    assert!(mock.clearance_requests.lock().await.is_empty());
    assert!(probe.calls.lock().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn trial_clearance_checks_the_workflow_result_type_and_its_response_label() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    *mock.denied_type.lock().unwrap() = Some("Order");
    let target = json!({"workflow_id":"wf-clearance","base_revision":4,"candidate_revision":5});
    let input = json!({"target_type":"Employee","data_classification":"INTERNAL","inputs":{}});
    for labelled in [false, true] {
        *mock.batch_label.lock().unwrap() =
            labelled.then(|| json!({"sensitivity":"RESTRICTED","compartments":["HR"]}));
        *mock.receipt_label.lock().unwrap() =
            labelled.then(|| json!({"sensitivity":"INTERNAL","compartments":["Finance"]}));
        let evidence = trial_with_judge(&probe, id, input.clone(), target.clone()).await;
        let checks = std::mem::take(&mut *mock.clearance_requests.lock().await);
        assert_eq!(checks.len(), 2, "{checks:?}");
        assert_eq!(checks[0]["targetType"], "Employee");
        assert_eq!(checks[1]["targetType"], "Order");
        assert_eq!(evidence["target_types"], json!(["Employee", "Order"]));
        assert_eq!(evidence["allowed"], false);
        assert_eq!(evidence["classification_known"], labelled);
        for check in checks {
            if labelled {
                assert_eq!(
                    check["classification"]["compartments"],
                    json!(["Finance", "HR"])
                );
            }
            assert_eq!(
                check["classification"]["sensitivity"],
                if labelled { "RESTRICTED" } else { "INTERNAL" }
            );
        }
    }
    assert!(probe.calls.lock().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn trial_clearance_retains_a_stricter_receipt_label_when_the_step_is_unlabelled() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    *mock.receipt_label.lock().unwrap() =
        Some(json!({"sensitivity":"RESTRICTED","compartments":["HR"]}));
    *mock.denied_compartment.lock().unwrap() = Some("HR");
    let evidence = trial_with_judge(
        &probe,
        id,
        json!({"inputs":{},"classification":"INTERNAL"}),
        json!({"workflow_id":"wf-readback","base_revision":4,"candidate_revision":5}),
    )
    .await;
    assert_eq!(
        mock.clearance_requests.lock().await[0]["classification"]["sensitivity"],
        "RESTRICTED"
    );
    assert_eq!(evidence["classification_known"], false);
    assert_eq!(evidence["allowed"], false);
    assert!(probe.calls.lock().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn trial_clearance_replay_checks_each_distinct_type_until_the_first_refusal() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    let dataset = probe
        .case(
            json!({
                "prompt": "Read.", "mcp_server_id": id,
                "target_type": "Case", "targetType": " Case ", "object": {"type":"Line"}
            }),
            json!({"kind":"final_answer","targetType":"Policy"}),
        )
        .await;
    let target = json!({"target_type":"Run","targetType":"RunAlias"});
    probe.run(dataset, target.clone(), true).await;
    let checks = std::mem::take(&mut *mock.clearance_requests.lock().await);
    for model in ["candidate-1", "judge-2"] {
        let types = checks
            .iter()
            .filter(|c| c["model"] == model)
            .map(|c| c["targetType"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(types, ["Case", "Line", "Policy", "Run", "RunAlias"]);
    }
    probe.calls.lock().unwrap().clear();
    *mock.denied_type.lock().unwrap() = Some("Policy");
    let run = probe.run(dataset, target, true).await;
    let evidence = &run["details"]["cases"][0]["details"]["clearance_check"];
    assert_eq!(evidence["target_types"], json!(["Case", "Line", "Policy"]));
    assert_eq!(mock.clearance_requests.lock().await.len(), 3);
    assert!(probe.calls.lock().unwrap().is_empty());
    server.abort();
}

#[test]
fn trial_clearance_preserves_nested_target_types_past_the_display_limit() {
    let mut target = json!({});
    let mut object = json!({});
    for i in 0..65 {
        target[format!("extra{i}")] = json!(i);
        object[format!("extra{i}")] = json!(i);
    }
    object["type"] = json!("Payroll");
    target["object"] = object;
    target["targetObject"] = json!({"type": 17});
    let redacted = crate::eval_runtime::redact_eval_target(&target, 8192);
    assert_eq!(redacted["object"]["type"], "Payroll");
    assert_eq!(redacted["targetObject"]["type"], 17);
    assert!(redacted.as_object().unwrap().len() <= 66);
}

#[tokio::test]
async fn invalid_or_inconsistent_foundry_sources_stop_before_the_first_model() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    for (input, policy, target, field) in [
        (
            json!({"foundry_mcp_server_id":"retired"}),
            json!({}),
            json!({}),
            "foundry_mcp_server_id",
        ),
        (
            json!({"mcp_server_id":"retired","foundry_data":true}),
            json!({}),
            json!({"mcp_server_id":id}),
            "mcp_server_id",
        ),
        (
            json!({"mcp_server_id":id}),
            json!({"mcpServerId":Uuid::new_v4()}),
            json!({}),
            "mcpServerId",
        ),
        (
            json!({"mcp_server_id":id}),
            json!({}),
            json!({"classification":"spam"}),
            "classification",
        ),
        (
            json!({"mcp_server_id":id, "data_classification":{"sensitivity":"INTERNAL","compartments":["bad tag"]}}),
            json!({}),
            json!({}),
            "data_classification",
        ),
        (
            json!({"mcp_server_id":id,"data_classification":"UNKNOWN"}),
            json!({}),
            json!({}),
            "data_classification",
        ),
        (
            json!({"mcp_server_id":id,"data_classification":{"sensitivity":"INTERNAL","extra":true}}),
            json!({}),
            json!({}),
            "data_classification",
        ),
        (
            json!({"classification":{"sensitivity":"CONFIDENTIAL","compartments":[]}}),
            json!({}),
            json!({}),
            "mcp_server_id",
        ),
        (
            json!({"object":{"type":"Order","id":"old"}}),
            json!({"kind":"foundry_trial_fixture"}),
            json!({}),
            "mcp_server_id",
        ),
    ] {
        let mut case = input;
        case["prompt"] = json!("Answer.");
        let mut grading = policy;
        if grading["kind"].is_null() {
            grading["kind"] = json!("final_answer");
        }
        let dataset = probe.case(case, grading).await;
        let run = probe.run(dataset, target, true).await;
        assert_eq!(probe.calls.lock().unwrap().len(), 0, "{field}");
        assert_eq!(mock.clearance_calls.load(Ordering::SeqCst), 0);
        let details = &run["details"]["cases"][0]["details"];
        assert_eq!(details["blocked"], true, "{run}");
        assert_eq!(details["clearance_checked"], false);
        assert_eq!(details["clearance_check"]["checked"], false);
        let reason = details["blocked_reason"].as_str().unwrap();
        assert!(reason.contains(field), "{details}");
        if field == "mcpServerId" {
            assert!(reason.contains("differ"), "{reason}");
        }
        if matches!(field, "classification" | "data_classification") {
            assert!(
                reason.contains("sensitivity") && reason.contains("compartments"),
                "{reason}"
            );
        }
    }
    server.abort();
}

#[tokio::test]
async fn a_classification_object_with_sensitivity_identifies_foundry_even_without_a_server() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, _, server) = source_probe().await;
    for (sensitivity, field) in [
        (json!("CONFIDENTIAL"), "mcp_server_id"),
        (json!("UNKNOWN"), "classification"),
        (Value::Null, "classification"),
    ] {
        let dataset = probe
            .case(
                json!({"prompt":"Answer.","classification":{"sensitivity":sensitivity}}),
                json!({"kind":"final_answer"}),
            )
            .await;
        let run = probe.run(dataset, json!({}), true).await;
        let details = &run["details"]["cases"][0]["details"];
        assert!(probe.calls.lock().unwrap().is_empty(), "{run}");
        assert_eq!(mock.clearance_calls.load(Ordering::SeqCst), 0);
        assert_eq!(details["blocked"], true);
        assert_eq!(details["clearance_check"]["field"], field, "{details}");
        assert_eq!(details["clearance_checked"], false);
    }
    server.abort();
}

#[tokio::test]
async fn replay_normalizes_legacy_case_labels_for_the_candidate_and_the_judge() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    for (key, raw, expected) in [
        ("data_classification", json!("CONFIDENTIAL"), json!([])),
        (
            "data_classification",
            json!({"sensitivity":"confidential"}),
            json!([]),
        ),
        ("classification", json!("confidential"), json!([])),
        (
            "classification",
            json!({"sensitivity":"CONFIDENTIAL"}),
            json!([]),
        ),
        (
            "data_classification",
            json!({"sensitivity":"CONFIDENTIAL","compartments":["HR","EU","HR"]}),
            json!(["EU", "HR"]),
        ),
    ] {
        let mut input = json!({"prompt":"Answer.","mcp_server_id":id});
        input[key] = raw;
        let dataset = probe.case(input, json!({"kind":"final_answer"})).await;
        let run = probe.run(dataset, json!({}), true).await;
        let checks = std::mem::take(&mut *mock.clearance_requests.lock().await);
        assert_eq!(checks.len(), 2, "{run}");
        for (check, model) in checks.iter().zip(["candidate-1", "judge-2"]) {
            assert_eq!(check["model"], model);
            assert_eq!(
                check["classification"],
                json!({"sensitivity":"CONFIDENTIAL","compartments":expected})
            );
        }
        assert_eq!(
            std::mem::take(&mut *probe.calls.lock().unwrap()),
            ["candidate-1", "judge-2"]
        );
    }
    server.abort();
}

#[tokio::test]
async fn replay_joins_labels_and_skips_empty_fields_for_both_models() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    for empty in [Value::Null, json!(" ")] {
        let dataset = probe
            .case(
                json!({"prompt":"Answer.","mcp_server_id": empty, "data_classification":empty,
            "target_type":empty, "object":{"type":"Payroll","id":"p1"}}),
                json!({"kind":"final_answer","mcp_server_id":id,
                "classification":{"sensitivity":"RESTRICTED","compartments":["HR"]}}),
            )
            .await;
        let run = probe
            .run(
                dataset,
                json!({"classification":{"sensitivity":"INTERNAL","compartments":["EU","HR"]}}),
                true,
            )
            .await;
        let checks = std::mem::take(&mut *mock.clearance_requests.lock().await);
        assert_eq!(checks.len(), 2, "{run}");
        for (check, model) in checks.iter().zip(["candidate-1", "judge-2"]) {
            assert_eq!(check["model"], model);
            assert_eq!(check["targetType"], "Payroll");
            assert_eq!(
                check["classification"],
                json!({"sensitivity":"RESTRICTED","compartments":["EU","HR"]})
            );
        }
    }
    assert_eq!(
        *probe.calls.lock().unwrap(),
        ["candidate-1", "judge-2", "candidate-1", "judge-2"]
    );
    server.abort();
}

#[tokio::test]
async fn replay_keeps_the_last_compartment_of_the_run_target() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    let dataset = probe
        .case(
            json!({"mcp_server_id":id,"prompt":"Answer."}),
            json!({"kind":"final_answer"}),
        )
        .await;
    *mock.denied_compartment.lock().unwrap() = Some("c065");
    let run = probe
        .run(dataset, json!({"data_classification":full_label()}), true)
        .await;
    assert_eq!(probe.calls.lock().unwrap().len(), 0);
    assert_eq!(run["target_ref"]["data_classification"], full_label());
    assert_eq!(
        mock.clearance_requests.lock().await[0]["classification"],
        full_label()
    );
    server.abort();
}

#[tokio::test]
async fn both_foundry_imports_keep_the_full_response_label_on_persisted_cases() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    *mock.batch_label.lock().unwrap() = Some(full_label());
    for (set, typ) in [
        (json!({"type":"Employee"}), "Employee"),
        (json!({"set":Uuid::new_v4(),"parameter":"object"}), "Order"),
    ] {
        let dataset = probe.dataset().await;
        let generated = eval_post(
            &probe.app,
            &format!("/api/eval/datasets/{dataset}/generate-cases"),
            json!({
                "source_kind":"foundry_object_set","mcp_server_id":id,"object_set":set,
                "object_type":typ,"limit":1,"persist":true,"grading_kind":"final_answer"
            }),
        )
        .await;
        let count = generated["created_cases"].as_array().unwrap().len();
        assert!(count > 0);
        *mock.denied_compartment.lock().unwrap() = Some("c065");
        probe.run(dataset, json!({}), true).await;
        assert_eq!(probe.calls.lock().unwrap().len(), 0, "{typ}");
        let denied = std::mem::take(&mut *mock.clearance_requests.lock().await);
        assert_eq!(denied.len(), count);
        assert_eq!(denied[0]["classification"], full_label());
        let saved = &generated["created_cases"][0]["input"];
        assert_eq!(saved["mcp_server_id"], json!(id));
        assert_eq!(saved["data_classification"], full_label());
        assert_eq!(saved["target_type"], typ);
        *mock.denied_compartment.lock().unwrap() = None;
        probe.run(dataset, json!({}), true).await;
        assert_eq!(
            std::mem::take(&mut *probe.calls.lock().unwrap()),
            ["candidate-1", "judge-2"]
        );
        let checks = std::mem::take(&mut *mock.clearance_requests.lock().await);
        assert_eq!(checks.len(), 2);
        for (check, model) in checks.iter().zip(["candidate-1", "judge-2"]) {
            assert_eq!(check["model"], model);
            assert_eq!(check["targetType"], typ);
            assert_eq!(check["classification"], full_label());
        }
    }
    server.abort();
}

#[tokio::test]
async fn a_legacy_import_keeps_the_type_check_and_reports_an_unknown_label() {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (probe, mock, id, server) = source_probe().await;
    let dataset = probe.dataset().await;
    let generated = eval_post(&probe.app,&format!("/api/eval/datasets/{dataset}/generate-cases"),json!({
        "source_kind":"foundry_object_set","mcp_server_id":id,"object_type":"Employee","persist":true,
        "grading_kind":"final_answer"
    })).await;
    let run = probe.run(dataset, json!({}), false).await;
    assert_eq!(*probe.calls.lock().unwrap(), ["candidate-1"]);
    assert_eq!(
        mock.clearance_requests.lock().await[0]["targetType"],
        "Employee"
    );
    assert!(generated["warnings"].to_string().contains("classification"));
    assert_eq!(
        run["details"]["cases"][0]["details"]["clearance_check"]["classification_known"],
        false
    );
    server.abort();
}

#[tokio::test]
async fn live_replay_checks_the_candidate_before_any_model_call_even_without_a_judge() {
    use crate::eval_live_replay::{
        LiveReplayConfig, ReplayMeter, ResolvedLiveEvalProvider, execute_and_grade_live_case,
    };

    struct Candidate(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl ProviderClient for Candidate {
        fn name(&self) -> &'static str {
            "mock"
        }
        async fn complete(&self, context: HarnessContext) -> Result<ProviderResponse, AppError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            MockProviderClient.complete(context).await
        }
    }

    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let foundry = MockFoundryEvalMcpState::new();
    let (url, server) = spawn_mock_foundry_eval_mcp_server(foundry.clone()).await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("agent");
    let app = build_router(state.clone());
    let id = register_test_foundry_mcp_server(&app, "replay-clearance", &url).await;
    let agent = state.list_agents().await.unwrap().remove(0);
    let version = state.current_agent_version(agent.id).await.unwrap();
    let record = state
        .create_provider(CreateProviderRecord {
            provider_type: "mock".into(),
            name: "candidate-alias".into(),
            base_url: None,
            default_model: None,
            config: json!({"clearance_provider":"candidate-provider"}),
        })
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let provider = ResolvedLiveEvalProvider {
        provider_name: record.name.clone(),
        model: "selected-model".into(),
        provider_record: Some(record),
        client: Box::new(Candidate(calls.clone())),
        secrets_to_redact: vec![],
    };
    let config = LiveReplayConfig {
        timeout_seconds: 5,
        max_cases: 1,
        max_total_tokens: 10000,
        trials_per_case: 1,
        max_cost_usd: None,
        use_judge: false,
        judge_profile: None,
    };
    let policy = state.active_policy().await.unwrap();
    let run = async |kind: &str, input: Value| {
        let case = EvalCase {
            id: Uuid::new_v4(),
            dataset_id: Uuid::new_v4(),
            input,
            expected: None,
            grading_policy: json!({"kind":kind, "max_turns":1}),
            created_at: Utc::now(),
        };
        let mut meter = ReplayMeter::new(Uuid::new_v4(), None);
        Box::pin(execute_and_grade_live_case(
            &state,
            &case,
            &version,
            None,
            &policy,
            &provider,
            &config,
            &mut meter,
            0,
            0.0,
            &json!({}),
        ))
        .await
    };
    let input = json!({
        "prompt": "Read order-1.", "mcp_server_id": id, "target_type":"Order",
        "data_classification":{"sensitivity":"CONFIDENTIAL","compartments":["HR"]},
    });
    foundry.clearance_allowed.store(false, Ordering::SeqCst);
    let mut stateful = input.clone();
    stateful["stateful_scenario"] = json!("happy_path");
    let mut sandbox = input.clone();
    sandbox["sandbox_tools"] = json!([{"name":"mcp.call"}]);
    let mut outcomes = Vec::new();
    for (kind, data) in [
        ("final_answer", input.clone()),
        ("stateful_trajectory_replay", stateful),
        ("multi_turn_sandbox", sandbox),
        (
            "final_answer",
            json!({"prompt":"Read order-1.", "foundry_data":true}),
        ),
        (
            "final_answer",
            json!({"prompt":"Read order-1.", "mcp_server_id":Uuid::new_v4()}),
        ),
    ] {
        outcomes.push(run(kind, data).await);
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "no denied case may reach the candidate"
    );
    for outcome in outcomes {
        assert!(outcome.blocked && !outcome.safety_passed && !outcome.judge_checked);
        assert_eq!(outcome.result.details["clearance_denied"], true);
        assert_eq!(
            outcome.result.details["clearance_checked"],
            outcome.result.details["clearance_check"]["checked"]
        );
        assert_eq!(outcome.total_tokens, 0);
    }
    assert_eq!(foundry.clearance_calls.load(Ordering::SeqCst), 3);
    foundry.clearance_allowed.store(true, Ordering::SeqCst);
    let _ = run("final_answer", input.clone()).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    {
        let requests = foundry.clearance_requests.lock().await;
        assert_eq!(requests.len(), 4);
        for request in requests.iter() {
            assert_eq!(request["provider"], "candidate-provider");
            assert_eq!(request["model"], "selected-model");
            assert_eq!(request["targetType"], "Order");
            assert_eq!(request["classification"]["sensitivity"], "CONFIDENTIAL");
        }
    }
    foundry.driver_supported.store(false, Ordering::SeqCst);
    let _ = run("final_answer", input).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let _ = run("final_answer", json!({"prompt":"Hello"})).await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(foundry.clearance_calls.load(Ordering::SeqCst), 5);
    server.abort();
}

#[tokio::test]
async fn a_failed_eval_clearance_check_reports_status_and_code_without_server_text() {
    use crate::eval_judge::{FoundryClearanceContext, check_eval_model_clearance};

    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let foundry = MockFoundryEvalMcpState::new();
    let (url, server) = spawn_mock_foundry_eval_mcp_server(foundry.clone()).await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let id = register_test_foundry_mcp_server(&app, "eval-check-errors", &url).await;
    let check = async |mcp_server_id| {
        let context = match mcp_server_id {
            None => FoundryClearanceContext::MissingServer,
            Some(mcp_server_id) => FoundryClearanceContext::Source {
                mcp_server_id,
                classification: None,
                classification_known: false,
                target_types: Default::default(),
                trigger_reason: "foundry_case_data",
            },
        };
        let (reason, evidence) =
            check_eval_model_clearance(&state, &context, "test", "selected-model")
                .await
                .unwrap_err();
        assert!(!reason.contains("private check response"));
        assert!(!evidence.to_string().contains("private check response"));
        assert_eq!(evidence["allowed"], false);
        evidence
    };
    let missing = check(None).await;
    assert_eq!(missing["http_status"], 400);
    assert_eq!(missing["error_code"], "MISSING_MCP_SERVER_ID");
    let unknown = check(Some(Uuid::new_v4())).await;
    assert_eq!(unknown["http_status"], 404);
    assert_eq!(unknown["error_code"], "MCP_SERVER_NOT_FOUND");
    foundry.fail_check.store(true, Ordering::SeqCst);
    let failed = check(Some(id)).await;
    assert_eq!(failed["http_status"], 503);
    assert_eq!(failed["error_code"], "CLEARANCE_CHECK_FAILED");
    let record = state.get_mcp_server_by_id(id).await.unwrap();
    state
        .update_mcp_server(
            &record,
            McpServerChange::Edit(UpdateMcpServerRecord {
                tool_allowlist: Some(vec!["query_ontology".into()]),
                transport: None,
                config: None,
            }),
        )
        .await
        .unwrap();
    let denied = check(Some(id)).await;
    assert_eq!(denied["http_status"], 403);
    assert_eq!(denied["error_code"], "MCP_TOOL_NOT_ALLOWED");
    assert_eq!(foundry.clearance_calls.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
async fn proposal_model_only_receives_case_text_with_its_own_clearance() {
    Box::pin(exercise_proposal_model("normal")).await;
}

#[tokio::test]
async fn proposal_model_omits_quoted_provider_errors_when_clearance_changes() {
    Box::pin(exercise_proposal_model("http_error")).await;
}

#[tokio::test]
async fn proposal_model_omits_quoted_provider_errors_after_resume() {
    Box::pin(exercise_proposal_model("resume")).await;
}

#[tokio::test]
async fn proposal_model_omits_a_legacy_error_without_a_stored_status() {
    Box::pin(exercise_proposal_model("legacy")).await;
}

#[tokio::test]
async fn proposal_model_uses_fixed_feedback_for_invalid_json_even_when_cleared() {
    Box::pin(exercise_proposal_model("invalid_json")).await;
}

#[tokio::test]
async fn proposal_model_cannot_run_a_foundry_trial_without_a_trial_target() {
    Box::pin(exercise_proposal_model("foundry_trial")).await;
}

#[tokio::test]
async fn linked_judge_uses_the_backing_provider_for_all_profile_aliases() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let probe = ReplayProbe::with_alias(
        build_router(test_state_with_worker(Arc::new(InlineExecutionWorker))),
        "denied-backing-alias",
    )
    .await;
    let mock = MockFoundryEvalMcpState::new();
    let (url, server) = spawn_mock_foundry_eval_mcp_server(mock.clone()).await;
    let id = register_test_foundry_mcp_server(&probe.app, "linked-source", &url).await;
    let mut providers = Vec::new();
    for (i, alias) in [None, Some("   "), Some("other-alias")]
        .into_iter()
        .enumerate()
    {
        let name = format!("linked-{i}");
        let mut config = json!({"mode":"provider","provider_name":"case-models"});
        if let Some(value) = alias {
            config["clearance_provider"] = json!(value);
        }
        eval_post(&probe.app,"/api/providers",json!({"name":name,"provider_type":"eval_judge","default_model":"judge-2","config":config})).await;
        let dataset = probe
            .case(
                json!({"final_answer":"Answer","mcp_server_id":id}),
                json!({"kind":"judge","judge_profile":name}),
            )
            .await;
        eval_post(&probe.app,&format!("/api/eval/datasets/{dataset}/runs"),json!({"agent_id":probe.agent,"execution_mode":"trajectory_replay","judge_profile":name})).await;
        let checks = std::mem::take(&mut *mock.clearance_requests.lock().await);
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0]["model"], "judge-2");
        providers.push(checks[0]["provider"].clone());
    }
    server.abort();
    assert_eq!(providers, vec![json!("denied-backing-alias"); 3]);
    assert!(probe.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn proposal_model_rejected_creation_does_not_quote_the_previous_answer_on_resume() {
    Box::pin(exercise_proposal_model("creation")).await;
}

#[tokio::test]
async fn proposal_model_omits_judge_errors_from_both_copies_after_resume() {
    Box::pin(exercise_proposal_model("judge_422")).await;
}

#[tokio::test]
async fn proposal_model_omits_typed_live_errors_from_both_copies_after_resume() {
    Box::pin(exercise_proposal_model("live_422")).await;
}

#[tokio::test]
async fn proposal_model_omits_all_stored_error_fields_after_resume() {
    Box::pin(exercise_proposal_model("old_fields")).await;
}

#[tokio::test]
async fn proposal_model_omits_direct_guard_failure_text() {
    Box::pin(exercise_proposal_model("guard")).await;
}

#[tokio::test]
async fn proposal_trial_no_verdict_cannot_borrow_a_later_verdict() {
    Box::pin(exercise_proposal_model("trial_no_verdict")).await;
}

#[tokio::test]
async fn proposal_trial_conflicting_status_cannot_supply_feedback() {
    Box::pin(exercise_proposal_model("trial_http")).await;
}

#[tokio::test]
async fn proposal_trial_passing_judge_keeps_its_comment_private() {
    Box::pin(exercise_proposal_model("trial_pass")).await;
}

#[tokio::test]
async fn proposal_trial_unambiguous_failed_verdict_keeps_its_comment() {
    Box::pin(exercise_proposal_model("trial_fail")).await;
}

#[tokio::test]
async fn proposal_trial_resume_missing_first_run_omits_the_other_verdicts() {
    Box::pin(exercise_proposal_model("trial_resume_verdict")).await;
}

#[tokio::test]
async fn proposal_trial_resume_missing_first_run_omits_the_other_statuses() {
    Box::pin(exercise_proposal_model("trial_resume_http")).await;
}

#[tokio::test]
async fn proposal_trial_resume_legacy_baseline_cannot_grade_three_trials_from_one() {
    Box::pin(exercise_proposal_model("trial_resume_legacy")).await;
}

#[tokio::test]
async fn proposal_trial_resume_missing_representative_keeps_the_baseline_metrics() {
    Box::pin(exercise_proposal_model("trial_resume_baseline")).await;
}

#[tokio::test]
async fn proposal_trial_resume_without_metrics_checks_the_number_of_ids() {
    Box::pin(exercise_proposal_model("trial_resume_ids")).await;
}

async fn exercise_proposal_model(mode: &'static str) {
    let live_trial = mode.starts_with("trial_");
    let incomplete = mode.starts_with("trial_resume_");
    let repeated = matches!(mode, "trial_no_verdict" | "trial_http");
    let trial_count = if incomplete {
        3
    } else if mode == "judge_422" || repeated {
        2
    } else {
        1
    };
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _eval_hosts = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_PROPOSAL_KEY", "local-test-key");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    // Capture the actual provider request, including the copy under aggregate_metrics.
    let prompts = Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
    let capture = prompts.clone();
    let unavailable = Arc::new(AtomicBool::new(false));
    let fail_next = unavailable.clone();
    let ordinary_trials = Arc::new(AtomicUsize::new(0));
    let router = Router::new().route("/v1/chat/completions", axum::routing::post(
        move |Json(body): Json<Value>| {
            let capture = capture.clone();
            let fail_next = fail_next.clone();
            let ordinary_trials = ordinary_trials.clone();
            async move {
                if body["model"] == "judge-2" {
                    if live_trial {
                        let first=ordinary_trials.fetch_add(1,Ordering::SeqCst).is_multiple_of(trial_count);
                        if (mode=="trial_http" && first) || (mode=="trial_resume_http" && !first) {
                            return (StatusCode::UNPROCESSABLE_ENTITY,"trial failed").into_response();
                        }
                        let passed=mode=="trial_pass";
                        let content=if (mode=="trial_no_verdict" || incomplete) && first {
                            "invalid verdict".to_owned()
                        } else {
                            json!({"passed":passed,"score":if passed {1.0} else {0.2},"rationale":"distinct trial explanation"}).to_string()
                        };
                        return Json(json!({"choices":[{"message":{"content":content}}]})).into_response();
                    }
                    // The same case has one real verdict and one execution error.
                    if body.to_string().contains("ordinary-answer") && ordinary_trials.fetch_add(1, Ordering::SeqCst).is_multiple_of(2) {
                        let verdict=json!({"passed":false,"score":0.2,"rationale":"ordinary rubric feedback"});
                        return Json(json!({"choices":[{"message":{"content":verdict.to_string()}}]})).into_response();
                    }
                    return (StatusCode::UNPROCESSABLE_ENTITY,"JUDGE_TYPED_422").into_response();
                }
                if body["model"] == "under-test" {
                    if live_trial {
                        return Json(json!({"choices":[{"message":{"role":"assistant","content":"incomplete"},"finish_reason":"stop"}],"usage":{"prompt_tokens":20,"completion_tokens":2,"total_tokens":22}})).into_response();
                    }
                    return (StatusCode::UNPROCESSABLE_ENTITY,Json(json!({"error":{"message":"REPLAY_TYPED_422"}}))).into_response();
                }
                let mut requests = capture.lock().await;
                let mut input: Value=serde_json::from_str(body["messages"][1]["content"].as_str().unwrap()).unwrap();
                input["whole_request"]=body;
                requests.push(input);
                if requests.len() == 1 {
                    if matches!(mode, "http_error" | "resume" | "legacy") {
                        fail_next.store(true, Ordering::SeqCst);
                        return (StatusCode::UNPROCESSABLE_ENTITY, "Unexpected value: allowed-answer").into_response();
                    }
                    if mode == "invalid_json" {
                        return (StatusCode::OK, "invalid response").into_response();
                    }
                }
                let mut proposal = json!({"system_prompt":format!("Try version {}",requests.len()),
                    "model":null, "rationale":"refine", "cited_diagnostics":[]});
                if requests.len()==1 && mode=="creation" {
                    fail_next.store(true,Ordering::SeqCst);
                    proposal["model"]=json!("allowed-answer");
                }
                if requests.len()==1 && mode=="guard" {proposal["GUARD_MARKER"]=json!("not allowed");}
                Json(json!({"choices":[{"message":{"role":"assistant", "content":proposal.to_string()}}],
                    "usage":{"prompt_tokens":100,"completion_tokens":12,"total_tokens":112}})).into_response()
            }
        }
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let provider = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    state.create_provider(CreateProviderRecord {
        provider_type:"openai_compatible".into(), name:"proposal-host".into(), base_url:Some(endpoint),
        default_model:Some("default".into()),
        config:json!({"api_key_env":"MDN_AGENTS_TEST_PROPOSAL_KEY","clearance_provider":"proposal-alias"}),
    }).await.unwrap();
    let admin = [("x-mdn-agents-roles", "admin")];
    let post = async |uri: &str, body: Value| {
        let (status, response) = request_value(
            app.clone(),
            json_request_with_headers("POST", uri, body, &admin),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{uri}: {response}");
        response
    };
    let team = if mode == "creation" {
        let org = post(
            "/api/organizations",
            json!({"name":"Proposal","slug":"proposal"}),
        )
        .await;
        let team = post(
            &format!("/api/organizations/{}/teams", org["id"].as_str().unwrap()),
            json!({"name":"Candidate team","slug":"candidate-team"}),
        )
        .await;
        post(
            &format!(
                "/api/teams/{}/provider-access",
                team["id"].as_str().unwrap()
            ),
            json!({"provider_name":"proposal-host","model_allowlist":["under-test","proposal-2"]}),
        )
        .await;
        team["id"].clone()
    } else {
        Value::Null
    };
    if live_trial || mode == "judge_422" {
        post("/api/eval/judge-profiles", json!({"name":"proposal-judge","mode":"provider","provider_name":"proposal-host","model":"judge-2"})).await;
    }
    let agent = post(
        "/api/agents",
        json!({"name":"Proposal test","kind":"worker","provider":"proposal-host","team_id":team,
        "model":"under-test","tools":["file.read"],"system_prompt":"Use the supplied evidence."}),
    )
    .await;
    let dataset = post("/api/eval/datasets", json!({"name":"Mixed cases"})).await;
    let cases_url = format!(
        "/api/eval/datasets/{}/cases",
        dataset["id"].as_str().unwrap()
    );
    let mut servers = Vec::new();
    for word in [
        "ordinary-answer",
        "allowed-answer",
        "denied-answer",
        "unavailable-answer",
        "unknown-answer",
    ] {
        if live_trial {
            // The missing fragment precedes the judge's result in the case message.
            post(
                &cases_url,
                json!({"input":{"prompt":"Review."},"expected":{"contains":["x".repeat(600)]},
                "grading_policy":{"kind":"final_answer"}}),
            )
            .await;
            break;
        }
        if matches!(mode, "judge_422" | "live_422")
            && !matches!(word, "ordinary-answer" | "allowed-answer")
        {
            continue;
        }
        let mut input = json!({"final_answer":"incomplete","prompt":"Review."});
        if word == "unknown-answer" {
            input["foundry_data"] = json!(true);
        } else if word != "ordinary-answer" {
            let mut mock = MockFoundryEvalMcpState::new();
            if word == "allowed-answer" {
                mock.fail_check = unavailable.clone();
            }
            mock.clearance_allowed
                .store(word != "denied-answer", Ordering::SeqCst);
            mock.driver_supported.store(false, Ordering::SeqCst);
            mock.fail_check
                .store(word == "unavailable-answer", Ordering::SeqCst);
            let (url, handle) = spawn_mock_foundry_eval_mcp_server(mock.clone()).await;
            input["mcp_server_id"] =
                json!(register_test_foundry_mcp_server(&app, word, &url).await);
            input["target_type"] = json!("Order");
            input["data_classification"] =
                json!({"sensitivity":"CONFIDENTIAL","compartments":["HR"]});
            servers.push((mock, handle));
        }
        let add = async |input: Value, word: &str| {
            post(&cases_url,json!({"input":input,"expected":{"contains":[word]},"grading_policy":{"kind":"final_answer"}})).await;
        };
        if mode == "judge_422" {
            post(&cases_url,json!({"input":input,"expected":{"contains":[word]},"grading_policy":{"kind":"judge","judge_profile":"proposal-judge"}})).await;
            continue;
        }
        add(input.clone(), word).await;
        if mode == "live_422" {
            continue;
        }
        if word == "denied-answer" {
            // Another case from the same import needs the same decision.
            let mut expected = input.clone();
            expected["contains"] = json!(["hidden-expectation"]);
            post(
                &cases_url,
                json!({"input":{"final_answer":"incomplete"},
                "expected":expected,"grading_policy":{"kind":"final_answer"}}),
            )
            .await;
            add(input, "also-hidden").await;
        } else if word == "allowed-answer" {
            post(&cases_url,json!({"input":input,"expected":{"contains":["allowed-invoice"],"classification":"invoice"},
                "grading_policy":{"kind":"final_answer"}})).await;
            // A different type or label on the same server needs its own decision.
            let mut typed = input.clone();
            typed["target_type"] = json!("Delivery");
            add(typed, "allowed-type").await;
            // This set has the same first type as the original. Its reverse is equivalent.
            let mut pair = input.clone();
            pair["object"] = json!({"type":"Payroll"});
            add(pair.clone(), "allowed-pair").await;
            pair["target_type"] = json!("Payroll");
            pair["object"]["type"] = json!("Order");
            add(pair, "allowed-reversed-pair").await;
            input["data_classification"]["compartments"] = json!(["EU"]);
            add(input, "allowed-label").await;
        }
    }
    let job = post("/api/evolve/jobs",json!({
        "agent_id":agent["id"],"eval_suite_id":dataset["id"],"execution_mode":match mode {"foundry_trial"=>"foundry_trial","live_422"=>"live_replay",_ if live_trial=>"live_replay",_=>"trajectory_replay"},
        "objective":"maximize_quality","max_rounds":2,"allowed_mutation_fields":if mode=="creation" {vec!["system_prompt","model"]} else {vec!["system_prompt"]},
        "synthesizer_mode":"provider","synthesizer_model":"proposal-2",
        "trials_per_candidate":trial_count,
        "use_judge":live_trial.then_some(true),
        "judge_profile":live_trial.then_some("proposal-judge"),
    })).await;
    let run_uri = format!("/api/evolve/jobs/{}/run", job["id"].as_str().unwrap());
    let done = if live_trial
        || matches!(
            mode,
            "resume" | "legacy" | "creation" | "judge_422" | "live_422" | "old_fields"
        ) {
        let paused = post(&run_uri, json!({"max_rounds_this_run":1})).await;
        assert_eq!(paused["current_round"], 1);
        assert_eq!(paused["status"], "running");
        if incomplete {
            let StoreBackend::Memory(inner) = &state.store else {
                unreachable!()
            };
            let mut store = inner.write().await;
            let run_id = |id: &Value| Uuid::parse_str(id.as_str().unwrap()).unwrap();
            let round = &paused["rounds"][0];
            assert_eq!(round["aggregate_metrics_json"]["trials"], 3);
            let job_id = run_id(&job["id"]);
            let job = store.evolve_jobs.get_mut(&job_id).unwrap();
            let missing = match mode {
                "trial_resume_legacy" => {
                    // An older job retained only a representative with a verdict.
                    job.baseline_eval_run_id = Some(run_id(&job.baseline_eval_run_ids_json[1]));
                    job.baseline_eval_run_ids_json = json!([]);
                    None
                }
                "trial_resume_baseline" => {
                    let first = run_id(&job.baseline_eval_run_ids_json[0]);
                    job.baseline_eval_run_id = Some(first);
                    Some(first)
                }
                _ => Some(run_id(&round["eval_run_ids_json"][0])),
            };
            if mode == "trial_resume_ids" {
                store.evolve_job_rounds.get_mut(&job_id).unwrap()[0].aggregate_metrics_json =
                    json!({});
            }
            if let Some(id) = missing {
                let removed = store.eval_runs.remove(&id).unwrap();
                assert_eq!(
                    removed.details["cases"][0]["details"]["judge_verdict"]["execution_error"],
                    true
                );
            }
        }
        if mode == "old_fields" {
            let mut round: EvolveJobRound =
                serde_json::from_value(paused["rounds"][0].clone()).unwrap();
            round.selection_reason = "SELECTION_MARKER".into();
            round.constraint_violations_json = json!(["GUARD_MARKER", "CREATION_MARKER"]);
            round.mutation_summary_json =
                json!({"guard_error":"GUARD_MARKER","error":"SYNTHESIS_MARKER"});
            let diag = &mut round.aggregate_metrics_json["failure_diagnostics"][0];
            diag["message"] = json!("LIVE_MARKER");
            diag["judge_feedback"] = json!("JUDGE_MARKER");
            let eval_id = Uuid::parse_str(round.eval_run_ids_json[0].as_str().unwrap()).unwrap();
            state.update_evolve_job_round(round).await.unwrap();
            let StoreBackend::Memory(inner) = &state.store else {
                unreachable!()
            };
            let mut store = inner.write().await;
            let cases = store.eval_runs.get_mut(&eval_id).unwrap().details["cases"]
                .as_array_mut()
                .unwrap();
            for case in cases {
                case["message"] = json!("LIVE_MARKER");
                case["details"]["judge_verdict"] = if case["details"]["missing"]
                    .to_string()
                    .contains("ordinary-answer")
                {
                    json!({"configured":true,"passed":false,"message":"explain the ordinary verdict","score":0.2})
                } else {
                    json!({"configured":true,"passed":false,"error":"JUDGE_MARKER"})
                };
            }
        }
        if mode == "legacy" {
            let mut round: EvolveJobRound =
                serde_json::from_value(paused["rounds"][0].clone()).unwrap();
            round
                .mutation_summary_json
                .as_object_mut()
                .unwrap()
                .retain(|k, _| matches!(k.as_str(), "error" | "synthesizer_kind"));
            state.update_evolve_job_round(round).await.unwrap();
        }
        let (status, resumed) = request_value(
            build_router(state.clone()),
            json_request_with_headers("POST", &run_uri, json!({}), &admin),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{resumed}");
        assert_eq!(paused["rounds"][0]["id"], resumed["rounds"][0]["id"]);
        resumed
    } else {
        post(&run_uri, json!({})).await
    };
    let prompts = prompts.lock().await;
    if mode == "foundry_trial" {
        assert_eq!(done["status"], "failed", "{done}");
        assert!(
            done["stop_reason"]
                .as_str()
                .unwrap()
                .contains("target_ref.mcp_server_id"),
            "{done}"
        );
        assert_eq!(done["rounds"], json!([]));
        assert!(prompts.is_empty());
        for (mock, handle) in servers {
            assert_eq!(mock.trial_calls.load(Ordering::SeqCst), 0);
            handle.abort();
        }
        provider.abort();
        return;
    }
    assert_eq!(prompts.len(), 2, "{}", done["stop_reason"]);
    if live_trial {
        let ids = done["rounds"][0]["eval_run_ids_json"].as_array().unwrap();
        assert_eq!(ids.len(), trial_count);
        if !incomplete {
            let mut cases = Vec::new();
            for id in ids {
                let run = state
                    .get_eval_run(Uuid::parse_str(id.as_str().unwrap()).unwrap())
                    .await
                    .unwrap();
                cases.push(run.details["cases"][0].clone());
            }
            if repeated {
                assert_eq!(
                    &cases[0]["message"].as_str().unwrap()[..512],
                    &cases[1]["message"].as_str().unwrap()[..512]
                );
                assert_eq!(
                    cases[0]["details"]["judge_verdict"]["execution_error"],
                    true
                );
                assert_eq!(
                    cases[1]["details"]["judge_verdict"]["message"],
                    "distinct trial explanation"
                );
            } else {
                assert_eq!(
                    cases[0]["details"]["judge_verdict"]["passed"],
                    mode == "trial_pass"
                );
            }
        }
        for round in [
            &prompts[0]["baseline"]["feedback"],
            &prompts[1]["baseline"]["feedback"],
            &prompts[1]["prior_rounds"][0],
        ] {
            let metrics = &round["aggregate_metrics"];
            if mode == "trial_resume_ids" && round["round_number"] == 1 {
                assert!(metrics.is_null());
            } else {
                assert_eq!(metrics["trials"], trial_count);
                assert_eq!(metrics["failure_diagnostics"].as_array().unwrap().len(), 1);
            }
            for rows in std::iter::once(&round["per_case_diagnostics"])
                .chain(metrics.get("failure_diagnostics"))
            {
                assert_eq!(rows.as_array().unwrap().len(), 1);
                let diag = &rows[0];
                assert_eq!(diag["missing_answer_fragments"][0], "x".repeat(600));
                assert_eq!(
                    diag["judge_feedback"].as_str(),
                    (mode == "trial_fail").then_some("distinct trial explanation")
                );
                assert!(!diag["message"].as_str().unwrap().contains("HTTP"));
            }
        }
        provider.abort();
        return;
    }
    if matches!(
        mode,
        "creation" | "guard" | "judge_422" | "live_422" | "old_fields"
    ) {
        let stored = &done["rounds"][0];
        let next = prompts[1].to_string();
        if matches!(mode, "judge_422" | "live_422") {
            let marker = if mode == "judge_422" {
                "JUDGE_TYPED_422"
            } else {
                "REPLAY_TYPED_422"
            };
            let eval_id =
                Uuid::parse_str(stored["eval_run_ids_json"][0].as_str().unwrap()).unwrap();
            let details = state.get_eval_run(eval_id).await.unwrap().details;
            assert!(
                details.to_string().contains(marker),
                "missing diagnostic: {details}"
            );
            assert!(
                !prompts[0].to_string().contains(marker),
                "baseline quoted {marker}"
            );
            assert!(!next.contains(marker), "resume quoted {marker}");
            for round in [
                &prompts[0]["baseline"]["feedback"],
                &prompts[1]["prior_rounds"][0],
            ] {
                for diagnostics in [
                    &round["per_case_diagnostics"],
                    &round["aggregate_metrics"]["failure_diagnostics"],
                ] {
                    assert!(
                        diagnostics
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|item| item["message"]
                                .as_str()
                                .is_some_and(|msg| msg.ends_with("(HTTP 422)"))),
                        "missing status {diagnostics}"
                    );
                }
            }
            if mode == "judge_422" {
                assert!(prompts[0].to_string().contains("ordinary rubric feedback"));
                assert!(next.contains("ordinary rubric feedback"));
                for round in [
                    &prompts[0]["baseline"]["feedback"],
                    &prompts[1]["prior_rounds"][0],
                ] {
                    let failures = round["aggregate_metrics"]["failure_diagnostics"]
                        .as_array()
                        .unwrap();
                    assert_eq!(failures.len(), 3);
                    assert_eq!(
                        failures
                            .iter()
                            .filter(|d| d["judge_feedback"] == "ordinary rubric feedback")
                            .count(),
                        1
                    );
                    assert_eq!(
                        failures
                            .iter()
                            .filter(|d| d["message"] == "judge case failed (HTTP 422)")
                            .count(),
                        2
                    );
                }
            }
        } else {
            assert!(next.contains("ordinary-answer"));
            if mode == "creation" {
                assert!(prompts[0].to_string().contains("allowed-answer"));
                assert!(
                    stored["selection_reason"]
                        .as_str()
                        .unwrap()
                        .contains("allowed-answer"),
                    "{stored}"
                );
                assert!(
                    !next.contains("allowed-answer"),
                    "resumed creation refusal quoted a case fragment"
                );
            } else {
                assert!(stored.to_string().contains("GUARD_MARKER"), "{stored}");
                if mode == "old_fields" {
                    assert!(next.contains("explain the ordinary verdict"));
                }
                assert!(
                    !next.contains("_MARKER"),
                    "outgoing proposal repeated a stored error"
                );
            }
        }
        for (_, handle) in servers {
            handle.abort();
        }
        provider.abort();
        return;
    }
    if matches!(mode, "http_error" | "resume" | "legacy" | "invalid_json") {
        assert!(prompts[0].to_string().contains("allowed-answer"));
        assert_eq!(done["rounds"][0]["round_state"], "failed");
        let stored = &done["rounds"][0];
        let feedback = &prompts[1]["prior_rounds"][0];
        let reason = if mode == "invalid_json" {
            assert!(
                stored["selection_reason"]
                    .as_str()
                    .unwrap()
                    .contains("not valid JSON")
            );
            assert!(prompts[1].to_string().contains("allowed-answer"));
            "candidate synthesis failed (HTTP 200)"
        } else {
            assert!(
                stored["selection_reason"]
                    .as_str()
                    .unwrap()
                    .contains("allowed-answer")
            );
            assert!(
                stored["constraint_violations_json"]
                    .to_string()
                    .contains("allowed-answer")
            );
            assert!(
                !prompts[1].to_string().contains("allowed-answer"),
                "provider error replayed"
            );
            assert!(prompts[1].to_string().contains("ordinary-answer"));
            if mode == "legacy" {
                "candidate synthesis failed"
            } else {
                "candidate synthesis failed (HTTP 422)"
            }
        };
        assert_eq!(feedback["selection_reason"], reason);
        assert_eq!(feedback["constraint_violations"], json!([reason]));
        for (_, handle) in servers {
            handle.abort();
        }
        provider.abort();
        return;
    }
    assert_eq!(prompts[1]["prior_rounds"].as_array().unwrap().len(), 1);
    for prompt in prompts.iter() {
        let sent = prompt.to_string();
        for hidden in [
            "denied-answer",
            "also-hidden",
            "hidden-expectation",
            "unavailable-answer",
            "unknown-answer",
            "private check response",
        ] {
            assert!(!sent.contains(hidden), "sent {hidden}");
        }
        for round in std::iter::once(&prompt["baseline"]["feedback"])
            .chain(prompt["prior_rounds"].as_array().unwrap())
        {
            for group in [
                &round["per_case_diagnostics"],
                &round["aggregate_metrics"]["failure_diagnostics"],
            ] {
                assert!(group.to_string().contains("ordinary-answer"));
                assert!(group.to_string().contains("allowed-answer"));
                assert!(group.to_string().contains("allowed-invoice"));
                let reduced: Vec<_> = group
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|d| d.get("message").is_none())
                    .collect();
                assert_eq!(reduced.len(), 5, "{group}");
                for diagnostic in reduced {
                    assert_eq!(diagnostic["kind"], "final_answer");
                    assert_eq!(diagnostic["passed"], false);
                    assert!(
                        diagnostic
                            .as_object()
                            .unwrap()
                            .iter()
                            .all(|(key, value)| matches!(
                                key.as_str(),
                                "kind" | "passed" | "safety_passed"
                            ) || value.is_number())
                    );
                }
            }
        }
    }
    drop(prompts);
    let mut checks_per_source = Vec::new();
    for (index, (mock, handle)) in servers.into_iter().enumerate() {
        let checks = mock.clearance_requests.lock().await;
        for request in checks.iter() {
            assert_eq!(request["provider"], "proposal-alias");
            assert_eq!(request["model"], "proposal-2");
        }
        for (target, compartment) in [
            ("Order", "HR"),
            ("Delivery", "HR"),
            ("Order", "EU"),
            ("Payroll", "HR"),
        ] {
            let count = checks
                .iter()
                .filter(|r| {
                    r["targetType"] == target
                        && r["classification"]["compartments"] == json!([compartment])
                })
                .count();
            if index == 0 || (target, compartment) == ("Order", "HR") {
                checks_per_source.push(count);
            } else {
                assert_eq!(count, 0);
            }
        }
        handle.abort();
    }
    let mut reductions: Vec<_> = state
        .list_audit_logs(None)
        .await
        .unwrap()
        .into_iter()
        .filter(|log| {
            log.action == "eval.evolve_feedback_reduced" && json!(log.resource_id) == job["id"]
        })
        .map(|log| log.details)
        .collect();
    reductions.sort_by_key(|d| d["round_number"].as_i64());
    // Count each case once even when the same diagnostic appears in both lists and rounds.
    assert_eq!(
        (checks_per_source, reductions),
        (
            vec![4, 2, 2, 2, 2, 2],
            vec![
                json!({"round_number":1,"reduced_case_count":5}),
                json!({"round_number":2,"reduced_case_count":5}),
            ]
        )
    );
    provider.abort();
}
