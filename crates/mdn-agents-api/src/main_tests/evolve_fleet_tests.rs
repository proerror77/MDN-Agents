use super::*;
use axum::http::HeaderMap as AxumHeaderMap;
use axum::response::IntoResponse;
use axum::routing::post;

const MOCK_EVOLVE_RELEASE: &str =
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[derive(Clone)]
struct MockEvolveFoundryState {
    published_revision: Arc<tokio::sync::Mutex<u64>>,
    clearance_allowed: Arc<std::sync::atomic::AtomicBool>,
    trial_mode: Arc<tokio::sync::Mutex<String>>,
    calls: Arc<tokio::sync::Mutex<Vec<(String, Value)>>>,
    receipts: Arc<tokio::sync::Mutex<std::collections::HashMap<String, Value>>>,
    staged_revisions: Arc<tokio::sync::Mutex<std::collections::HashMap<u64, (String, String)>>>,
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
                "ontology_inspect_workflow_evidence" => {
                    assert_eq!(args["_ontology"], "MDNCompany");
                    let mut step = json!({"name":"Check","action":"Check","input":{}});
                    if !matches!(
                        state.trial_mode.lock().await.as_str(),
                        "related" | "related_denied"
                    ) {
                        step["repeat"] = json!(2);
                    } else {
                        step["input"] = json!({"lead":{"object":true}});
                    }
                    json!({"owner":"org:demo","ontology":"MDNCompany","release":MOCK_EVOLVE_RELEASE,
                        "workflows":[{"workflowId":args["workflowId"],"name":"Triage","baseRevision":3,"expectedGeneration":"2",
                            "targetType":"Lead","bodyDigest":"b".repeat(64),"body":{"steps":[step]},"runs":[]}]})
                }
                "ontology_trial_workflow_graph" => {
                    let variant = &args["variants"][0];
                    let id = Uuid::new_v4();
                    let mut cells = vec![];
                    for case in args["cases"].as_array().unwrap() {
                        for (name, count) in
                            [("baseline", 2), (variant["name"].as_str().unwrap(), 1)]
                        {
                            cells.push(json!({"caseName":case["name"],"split":case["split"],"variant":name,"passed":true,
                                "actionCount":count,"latencyMs":5,"failedAssertions":[],"skippedSteps":[],"status":"ok",
                                "resultDigest":"c".repeat(64)}));
                        }
                    }
                    let mut receipt = json!({"owner":"org:demo","actorOwner":"requester","createdAt":"2026-02-10T00:00:00Z",
                        "receiptId":id,"workflowId":args["workflowId"],"baseRevision":3,"baseBodyDigest":"b".repeat(64),
                        "publicationGeneration":"2","ontology":"MDNCompany","release":MOCK_EVOLVE_RELEASE,"targetType":"Lead",
                        "variants":[{"name":variant["name"],"steps":variant["steps"],"candidateBodyDigest":"a".repeat(64)}],
                        "cases":args["cases"],"cells":cells});
                    if variant["name"] == "related0" {
                        receipt["relatedContractDigest"] = json!("a".repeat(64));
                        for cell in receipt["cells"].as_array_mut().unwrap() {
                            let important = cell["caseName"]
                                .as_str()
                                .unwrap()
                                .ends_with("-counterexample");
                            cell["relatedBeforeDigest"] = json!("d".repeat(64));
                            cell["relatedAfterDigest"] = json!("e".repeat(64));
                            cell["relatedCounterexample"] = json!(important);
                            cell["actionCount"] = json!(1);
                            if !important && cell["variant"] == "related0" {
                                cell["actionCount"] = json!(0);
                                cell["skippedSteps"] = json!(["Check"]);
                            }
                        }
                    }
                    receipt["receiptDigest"] =
                        json!(crate::eval_foundry_trial::compute_jcs_sha256_hex(&receipt));
                    state
                        .receipts
                        .lock()
                        .await
                        .insert(id.to_string(), receipt.clone());
                    receipt
                }
                "ontology_get_workflow_graph_receipt" => {
                    state.receipts.lock().await[args["receiptId"].as_str().unwrap()].clone()
                }
                "ontology_preview_workflow_structure" => {
                    assert_eq!(args["_ontology"], "MDNCompany");
                    assert_eq!(args["functions"], json!(["ReadLead"]));
                    json!({"workflowId":args["workflowId"],"baseRevision":3,"release":MOCK_EVOLVE_RELEASE,
                        "baseBodyDigest":"1".repeat(64),"structureDigest":"3".repeat(64),
                        "ontology":"MDNCompany","candidateBody":{"proposal":{"functions":["ReadLead"]},"prompt":"not for readback"},"candidateBodyDigest":"2".repeat(64),
                        "validation":{"mode":"static"}})
                }
                "ontology_inspect_workflow_adoption" => {
                    assert_eq!(args["_ontology"], "MDNCompany");
                    assert_eq!(args["baseRevision"], 3);
                    assert_eq!(args["candidateRevision"], 4);
                    assert_eq!(args["expectedGeneration"], "9");
                    json!({"workflowId":args["workflowId"],"baseRevision":3,"candidateRevision":4,
                        "publicationGeneration":"9","publishedRevision":4,"status":"published",
                        "baseline":null,"candidate":{"started":0},"rollback":null})
                }
                "ontology_inspect_workflow_revisions" => {
                    let pub_rev = *state.published_revision.lock().await;
                    let explicit_req_rev = args.get("revision").and_then(Value::as_u64);
                    let req_rev = explicit_req_rev.unwrap_or(pub_rev);
                    let mode = state.trial_mode.lock().await.clone();
                    let staged_map = state.staged_revisions.lock().await;
                    let (pub_body_digest, pub_cfg_digest) = staged_map
                        .get(&pub_rev)
                        .cloned()
                        .unwrap_or_else(|| ("1".repeat(64), "a".repeat(64)));
                    let (mut snap_body_digest, snap_cfg_digest) = staged_map
                        .get(&req_rev)
                        .cloned()
                        .unwrap_or_else(|| (pub_body_digest.clone(), pub_cfg_digest.clone()));
                    if mode == "stage_readback_mismatch" && req_rev > pub_rev {
                        snap_body_digest = "0".repeat(64);
                    }
                    // Mirror real MDN-Foundry inspect_workflow_revisions:
                    // - When `revision` is omitted (as in verify-apply), return `revisions[]` with
                    //   bodyDigest/configDigest and no top-level publishedBodyDigest/snapshot.
                    // - When `revision` is specified, return `snapshot` with canonical `configDigest`
                    //   and distinct llm-only `configurationDigest` to verify configDigest precedence.
                    let mut revisions = vec![json!({
                        "revision": pub_rev,
                        "bodyDigest": pub_body_digest,
                        "configDigest": pub_cfg_digest,
                    })];
                    for (&rev, (bd, cd)) in staged_map.iter() {
                        if rev != pub_rev {
                            revisions.push(json!({
                                "revision": rev,
                                "bodyDigest": bd,
                                "configDigest": cd,
                            }));
                        }
                    }
                    let mut out = json!({
                        "workflowId": args["workflowId"],
                        "ontology": "MDNCompany",
                        "release": MOCK_EVOLVE_RELEASE,
                        "name": "OutreachFollowUpProposalWorkflow",
                        "draftRevision": pub_rev.max(req_rev),
                        "publishedRevision": pub_rev,
                        "publicationGeneration": if mode=="republished" {"10"} else {"9"},
                        "publishedRelease": MOCK_EVOLVE_RELEASE,
                        "publishedTarget": { "targetType": "CustomerLead" },
                        "revisions": revisions
                    });
                    if explicit_req_rev.is_some() {
                        out["snapshot"] = json!({
                            "revision": req_rev,
                            "bodyDigest": snap_body_digest,
                            "configDigest": snap_cfg_digest,
                            "configurationDigest": if req_rev == pub_rev { snap_cfg_digest } else { "8".repeat(64) },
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
                        });
                    }
                    out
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
                            { "name": "  enterprise-renewal  ", "evidence": [{ "object": { "type": "CustomerLead", "id": "lead-1" } }], "inputs": { "object": { "type": "CustomerLead", "id": "lead-1" }, "stage": "follow_up" } },
                            { "name": "smb-trial-checkin", "evidence": [{ "object": { "type": "CustomerLead", "id": "lead-2" } }], "inputs": { "object": { "type": "CustomerLead", "id": "lead-2" }, "stage": "follow_up" } },
                            { "name": "dormant-reactivation", "evidence": [{ "object": { "type": "CustomerLead", "id": "lead-3" } }], "inputs": { "object": { "type": "CustomerLead", "id": "lead-3" }, "stage": "follow_up" } }
                        ]
                    })
                }
                "ontology_check_model_clearance" => {
                    let mode = state.trial_mode.lock().await.clone();
                    let allowed = state
                        .clearance_allowed
                        .load(std::sync::atomic::Ordering::SeqCst)
                        && args["model"] != "excluded-choice"
                        && !(args["targetType"] == "Payroll"
                            && (args["model"] == "limited-model"
                                || (mode == "deny_baseline_payroll"
                                    && args["model"] == "deepseek-chat")))
                        && !(args["targetType"] == "Dependency" && mode == "related_denied")
                        && !(args["targetType"] == "Payroll"
                            && matches!(
                                mode.as_str(),
                                "suite_marked_type"
                                    | "suite_object"
                                    | "suite_inputs_object"
                                    | "suite_row_type"
                            ))
                        && !(args["classification"]["sensitivity"] == "RESTRICTED"
                            && matches!(
                                mode.as_str(),
                                "deny_restricted_batch"
                                    | "suite_readback_label"
                                    | "suite_step_label"
                            ));
                    let provider = args["provider"].as_str().unwrap_or("deepseek");
                    let model = args["model"].as_str().unwrap_or("deepseek-flash");
                    json!({
                        "owner": "mdn-company",
                        "ontology": "MDNCompany",
                        "release": MOCK_EVOLVE_RELEASE,
                        "provider": provider,
                        "model": model,
                        "cleared": allowed,
                        "driverSupported": allowed,
                        "allowed": allowed,
                        "reason": if allowed { Value::Null } else if args["model"] == "excluded-choice" {json!("LIMIT_MARKER")} else { json!("model_clearance_denied") },
                        "policyDigest": "1111111111111111111111111111111111111111111111111111111111111111",
                        "allowedModels": if allowed { json!([{ "provider": provider, "model": model }]) } else { json!([]) }
                    })
                }
                "ontology_trial_workflow_step" => {
                    let mode = state.trial_mode.lock().await.clone();
                    let variants = args["variants"].as_array().cloned().unwrap_or_default();
                    // Enforce MDN-Foundry abafb83 z.strictObject on variants[] items!
                    for v in &variants {
                        if let Some(vobj) = v.as_object() {
                            let allowed_v_keys = ["name", "candidateRevision", "llm", "goal"];
                            if vobj.keys().any(|k| !allowed_v_keys.contains(&k.as_str())) {
                                return Json(json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "isError": true,
                                        "content": [{ "type": "text", "text": "strict schema validation failed: unrecognized key in variants[]" }]
                                    }
                                }))
                                .into_response();
                            }
                        }
                    }
                    let cases = args["cases"].as_array().cloned().unwrap_or_default();
                    let mut variant_summaries = Vec::new();
                    let mut results = Vec::new();
                    let mut blocked_total = 0i64;
                    let mut total_cost = 0.0f64;

                    for v in &variants {
                        let vname = v["name"].as_str().unwrap_or("baseline");
                        let is_base = vname == "baseline";
                        let mut eff_model = if is_base {
                            json!({ "provider": "deepseek", "name": "deepseek-chat" })
                        } else {
                            v.pointer("/llm/model").cloned().unwrap_or_else(
                                || json!({ "provider": "deepseek", "name": "deepseek-chat" }),
                            )
                        };
                        if !is_base && mode == "wrong_provider_case" {
                            eff_model["provider"] = json!("DeepSeek");
                        }
                        let var_cfg_digest = if is_base {
                            "a".repeat(64)
                        } else {
                            "b".repeat(64)
                        };
                        let var_body_digest = if is_base {
                            "1".repeat(64)
                        } else {
                            "f".repeat(64)
                        };

                        let (case_cost, case_lat, val_pass, blocked_this) =
                            if mode == "blocked_egress" && !is_base {
                                (0.0, 50.0, false, true)
                            } else if mode == "round_two_regression"
                                && args.pointer("/datasetSnapshot/snapshotDigest").is_some()
                            {
                                if is_base {
                                    (0.09, 1150.0, true, false)
                                } else {
                                    (0.11, 1700.0, false, false)
                                }
                            } else if is_base {
                                (0.08, 1200.0, true, false)
                            } else {
                                (0.03, 520.0, true, false)
                            };

                        let mut completed = 0i64;
                        let mut blocked = 0i64;
                        for (ci, c) in cases.iter().enumerate() {
                            let wire_name = c["name"].as_str().unwrap_or("case").trim();
                            let cname = if mode == "round_two_regression" && ci == 0 {
                                format!("  {wire_name}  ")
                            } else {
                                wire_name.to_string()
                            };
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
                                    "configDigest": var_cfg_digest,
                                    "configurationDigest": if is_base { var_cfg_digest.clone() } else { "8".repeat(64) },
                                    "bodyDigest": var_body_digest,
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
                                    "configDigest": var_cfg_digest,
                                    "configurationDigest": if is_base { var_cfg_digest.clone() } else { "8".repeat(64) },
                                    "bodyDigest": var_body_digest,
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
                            "configDigest": var_cfg_digest,
                            "configurationDigest": if is_base { var_cfg_digest.clone() } else { "8".repeat(64) },
                            "bodyDigest": var_body_digest,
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

                    let receipt_id = Uuid::new_v4().to_string();
                    let mut receipt = json!({
                        "version": "mdn-workflow-trial-receipt-v1",
                        "receiptId": receipt_id,
                        "ontology": "MDNCompany",
                        "release": MOCK_EVOLVE_RELEASE,
                        "workflowId": args["workflowId"],
                        "workflowName": "OutreachFollowUpProposalWorkflow",
                        "baseRevision": args["baseRevision"],
                        "candidateRevision": Value::Null,
                        "baseBodyDigest": "1".repeat(64),
                        "baseConfigDigest": "a".repeat(64),
                        "candidateConfigDigest": "b".repeat(64),
                        "configDigest": "b".repeat(64),
                        "datasetSnapshot": {
                            "objectSetId": args.pointer("/datasetSnapshot/objectSetId").cloned().unwrap_or(Value::Null),
                            "release": MOCK_EVOLVE_RELEASE,
                            "caseCount": cases.len(),
                            "caseObjectVersions": [],
                            "digest": args.pointer("/datasetSnapshot/snapshotDigest").cloned().unwrap_or_else(|| json!("7".repeat(64)))
                        },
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
                    });
                    // Both the immediate response and persisted copy contain the same
                    // error. Readback equality alone must never authorize scoring.
                    match mode.as_str() {
                        "suite_readback_label"
                        | "suite_step_label"
                        | "suite_row_type"
                        | "suite_checkpoint" => {
                            receipt["results"][0]["finalOutput"] = json!("OUTPUT_FROM_READBACK");
                            if matches!(mode.as_str(), "suite_row_type" | "suite_checkpoint") {
                                receipt["results"][0]["targetType"] = json!("Payroll");
                            }
                        }
                        "suite_failed_row" => {
                            let row = receipt["results"]
                                .as_array_mut()
                                .unwrap()
                                .iter_mut()
                                .find(|r| r["isBaseline"] == false)
                                .unwrap();
                            row["status"] = json!("failed");
                            row["error"] = json!("ERROR_FROM_READBACK");
                            row["validation"] = json!({"passed":false});
                            row.as_object_mut().unwrap().remove("finalOutput");
                            let candidate = receipt["variants"]
                                .as_array_mut()
                                .unwrap()
                                .iter_mut()
                                .find(|r| r["isBaseline"] == false)
                                .unwrap();
                            candidate["completedCases"] = json!(0);
                            candidate["failedCases"] = json!(1);
                        }
                        "duplicate_cell" => {
                            let first = receipt["results"][0].clone();
                            receipt["results"].as_array_mut().unwrap().push(first);
                        }
                        "dropped_on_exhaustion" => {
                            receipt["budget"]["exhausted"] = json!(true);
                            receipt["results"].as_array_mut().unwrap().pop();
                        }
                        "wrong_effective_model" => {
                            receipt["results"][0]["effectiveModel"]["name"] = json!("other");
                        }
                        "wrong_baseline_flag" => receipt["results"][0]["isBaseline"] = json!(false),
                        "wrong_base_config" => receipt["baseConfigDigest"] = json!("0".repeat(64)),
                        "wrong_revision" => receipt["results"][0]["candidateRevision"] = json!(9),
                        "mismatched_blocked" => receipt["variants"][0]["blockedCases"] = json!(1),
                        "missing_cost" => receipt["results"][0]["costUsd"] = Value::Null,
                        "underreported_cost" => receipt["budget"]["costUsd"] = json!(0.0),
                        "bad_budget" => receipt["budget"]["exhausted"] = json!("false"),
                        "bad_tokens" => receipt["results"][0]["tokens"]["total"] = json!(-1),
                        "disagree_config" => {
                            receipt["results"][0]["configDigest"] = json!("3".repeat(64))
                        }
                        _ => {}
                    }
                    state
                        .receipts
                        .lock()
                        .await
                        .insert(receipt_id, receipt.clone());
                    receipt
                }
                "ontology_get_trial_workflow_receipt" => {
                    let mode = state.trial_mode.lock().await.clone();
                    let rid = args["receiptId"].as_str().unwrap_or_default();
                    if mode == "missing_receipt_readback" {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "isError": true,
                                "content": [{ "type": "text", "text": format!("trial receipt {rid} not found") }]
                            }
                        }))
                        .into_response();
                    }
                    let Some(mut receipt) = state.receipts.lock().await.get(rid).cloned() else {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "isError": true,
                                "content": [{ "type": "text", "text": format!("trial receipt {rid} not found") }]
                            }
                        }))
                        .into_response();
                    };
                    if mode == "tamper_receipt_readback" {
                        receipt["resultDigest"] = json!("0".repeat(64));
                    }
                    receipt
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
                    let cand_rev = req_base + 1;
                    let body_digest = "f".repeat(64);
                    let cfg_digest = if mode == "stage_digest_mismatch" {
                        "9".repeat(64)
                    } else {
                        "b".repeat(64)
                    };
                    state
                        .staged_revisions
                        .lock()
                        .await
                        .insert(cand_rev, (body_digest.clone(), cfg_digest.clone()));
                    json!({
                        "workflowId": args["workflowId"],
                        "baseRevision": req_base,
                        "candidateRevision": cand_rev,
                        "bodyDigest": body_digest,
                        "configDigest": cfg_digest,
                        "configurationDigest": "8".repeat(64),
                        "targetType": "CustomerLead",
                        "release": MOCK_EVOLVE_RELEASE,
                        "source": "evolve_candidate"
                    })
                }
                "ontology_prepare_evolve_ontology_branch" => {
                    assert_eq!(args["_ontology"], "MDNCompany");
                    assert_eq!(args["ontologyRelease"], MOCK_EVOLVE_RELEASE);
                    assert_eq!(args["baseBodyDigest"], "1".repeat(64));
                    assert_eq!(args["baseRevision"], 3);
                    assert_eq!(args["change"]["value_type"], "string");
                    assert_eq!(args["requestedBy"], "alice-requester");
                    let mut reply = args.clone();
                    reply.as_object_mut().unwrap().remove("_ontology");
                    reply["ontology"] = args["_ontology"].clone();
                    reply["branchId"] = json!("a09df573-9aa4-4c23-ad70-290f364bb1cf");
                    reply["branchRevision"] = json!(2);
                    reply["candidateDigest"] = json!("6".repeat(64));
                    reply["status"] = json!("submitted");
                    reply["requiresIndependentApproval"] = json!(true);
                    match state.trial_mode.lock().await.as_str() {
                        "wrong_branch" => reply["trialReceiptId"] = json!(Uuid::new_v4()),
                        "wrong_requester" => reply["requestedBy"] = json!("someone-else"),
                        _ => {}
                    }
                    reply
                }
                "ontology_analyze_change_impact" if args.get("changedProperties").is_some() => {
                    assert_eq!(args["_ontology"], "MDNCompany");
                    assert_eq!(args["ontologyRelease"], MOCK_EVOLVE_RELEASE);
                    assert_eq!(
                        args["changedProperties"],
                        json!([{"objectType":"Lead","property":"intent"}])
                    );
                    let mut report = json!({"ontology":args["_ontology"],"ontologyRelease":args["ontologyRelease"],
                        "affectedProperties":args["changedProperties"],"affectedRids":["rid:Lead.intent"]});
                    report["impactDigest"] = json!(crate::compute_artifact_digest(&report));
                    report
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

            let mode = state.trial_mode.lock().await.clone();
            let meta = (tool_name == "ontology_evaluation_cases_from_set"
                || (matches!(mode.as_str(), "suite_readback_label" | "suite_checkpoint") && tool_name == "ontology_get_trial_workflow_receipt")
                || (mode == "suite_step_label" && tool_name == "ontology_trial_workflow_step")).then(|| {
                json!({
                    "mdn.foundry/classification":{"sensitivity":"RESTRICTED","compartments":["HR"]}
                })
            });
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "_meta":meta,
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
        receipts: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        staged_revisions: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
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
                    "ontology_inspect_workflow_evidence","ontology_trial_workflow_graph","ontology_get_workflow_graph_receipt",
                    "ontology_analyze_change_impact",
                    "ontology_preview_workflow_structure",
                    "ontology_inspect_workflow_adoption",
                    "ontology_create_branch","ontology_update_branch","ontology_prepare_branch",
                    "ontology_prepare_evolve_ontology_branch",
                    "ontology_inspect_workflow_revisions",
                    "ontology_evaluation_cases_from_set",
                    "ontology_check_model_clearance",
                    "ontology_trial_workflow_step",
                    "ontology_get_trial_workflow_receipt",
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
        spawn_mock_evolve_foundry(3, true, "round_two_regression").await;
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
        assert!(tool_names.contains(&"ontology_get_trial_workflow_receipt"));
        assert!(tool_names.contains(&"ontology_create_workflow_candidate_revision"));
        let receipt_readback_pos = tool_names
            .iter()
            .position(|t| *t == "ontology_get_trial_workflow_receipt")
            .expect("trial receipt readback called");
        assert!(
            trial_pos < receipt_readback_pos,
            "ontology_get_trial_workflow_receipt must verify receipt right after ontology_trial_workflow_step"
        );
        // The object-set response is stricter than the run, including on reuse.
        for (tool, args) in calls.iter() {
            if matches!(
                tool.as_str(),
                "ontology_check_model_clearance" | "ontology_trial_workflow_step"
            ) {
                assert_eq!(
                    args["classification"],
                    json!({"sensitivity":"RESTRICTED","compartments":["HR"]}),
                    "{tool} must retain the generated cases' label"
                );
            }
        }
        // Verify Foundry trialBudgetSchema maxCostUsd <= 100 clamp & maxCalls >= 1
        let trial_args = &calls[trial_pos].1;
        // Iteration 1 must NOT send local EvalCase hash as datasetSnapshot.snapshotDigest;
        // it sends objectSetId and pins Foundry's authoritative receipt.datasetSnapshot.digest for iter 2+!
        assert_eq!(
            trial_args.pointer("/datasetSnapshot/objectSetId"),
            Some(&json!(object_set_uuid))
        );
        assert!(
            trial_args
                .pointer("/datasetSnapshot/snapshotDigest")
                .is_none(),
            "iteration 1 must not assert local EvalCase hash as Foundry datasetSnapshot.snapshotDigest: {trial_args}"
        );
        let second_trial_args = calls
            .iter()
            .skip(trial_pos + 1)
            .find(|(t, _)| t == "ontology_trial_workflow_step")
            .map(|(_, a)| a);
        if let Some(iter2_args) = second_trial_args {
            assert_eq!(
                iter2_args.pointer("/datasetSnapshot/snapshotDigest"),
                Some(&json!("7".repeat(64))),
                "iteration 2+ must pin Foundry's authoritative datasetSnapshot.digest"
            );
        }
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
        assert_eq!(sent_cases[0]["name"], "foundry-seed-1-enterprise-renewal");
        assert_eq!(sent_cases[0]["object"]["id"], json!("lead-1"));
    }

    // Reuse the saved Test Creation suite through the normal live replay API.
    {
        let dataset = Uuid::parse_str(detail["run"]["eval_dataset_id"].as_str().unwrap()).unwrap();
        let probe = super::eval_aip_platform_tests::ReplayProbe::new(app.clone()).await;
        let before = foundry_state.calls.lock().await.len();
        foundry_state
            .clearance_allowed
            .store(false, std::sync::atomic::Ordering::SeqCst);
        probe.run(dataset, json!({}), true).await;
        assert_eq!(probe.calls.lock().unwrap().len(), 0);
        foundry_state
            .clearance_allowed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        probe.run(dataset, json!({}), true).await;
        assert_eq!(probe.calls.lock().unwrap().len(), 6);
        let calls = foundry_state.calls.lock().await;
        let checks: Vec<_> = calls[before..]
            .iter()
            .filter(|(tool, _)| tool == "ontology_check_model_clearance")
            .collect();
        assert_eq!(checks.len(), 9);
        assert_eq!(
            checks
                .iter()
                .filter(|(_, args)| args["model"] == "judge-2")
                .count(),
            3
        );
        for (_, args) in checks {
            assert_eq!(args["targetType"], "CustomerLead");
            assert_eq!(
                args["classification"],
                json!({"sensitivity":"RESTRICTED","compartments":["HR"]})
            );
        }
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

    // Closed-loop Findings #1 & #3: Every specialist node has a real managed child Session (origin=handoff),
    // persisted session_events, child+parent Artifacts, and atomic handoff completion!
    for node in nodes {
        let role = node["role"].as_str().unwrap();
        if role == "orchestrator" {
            continue;
        }
        let child_sid = Uuid::parse_str(
            node["specialist_session_id"]
                .as_str()
                .expect("specialist node must carry specialist_session_id"),
        )
        .unwrap();
        assert_ne!(child_sid, session_id);
        let child_sess = state
            .get_session(child_sid)
            .await
            .expect("child session persisted");
        assert_eq!(
            child_sess.origin,
            crate::types::session::SessionOriginKind::Handoff
        );
        assert_eq!(
            child_sess.origin_ref.as_deref(),
            Some(session_id.to_string().as_str())
        );
        assert!(child_sess.agent_version_id.is_some());
        assert_eq!(child_sess.status, SessionStatus::Terminated);
        let child_events = state.list_events(child_sid).await.unwrap();
        assert!(
            child_events
                .iter()
                .any(|e| e.event_type == "evolve_fleet.specialist_turn_started")
        );
        assert!(
            child_events
                .iter()
                .any(|e| e.event_type == "evolve_fleet.specialist_turn_completed")
        );
        assert!(!child_events.iter().any(|e| e.event_type == "user.message"));
        let hid = Uuid::parse_str(node["handoff_event_id"].as_str().unwrap()).unwrap();
        let handoff = state.get_agent_handoff_event(hid).await.unwrap();
        assert_eq!(handoff.status, "completed");
        let completion = handoff
            .completion
            .expect("handoff completion committed atomically");
        assert_eq!(completion.specialist_session_id, Some(child_sid));
        assert_eq!(completion.artifacts.len(), 1);
    }

    // Closed-loop Findings #6, #7, #8: Unified FleetRun -> DatasetSnapshot -> EvalRun -> CaseTrial -> FoundryReceipt -> CandidateRevision chain!
    assert_eq!(detail["run"]["candidate_stage_status"], json!("verified"));
    // Round two regresses. The proposal must cite the paired first-round EvalRuns,
    // while the audit log and spend still account for both trials.
    let run = &detail["run"];
    let best = &run["best_candidate"];
    let evidence = &run["evidence_summary"];
    assert_eq!(run["current_iteration"], 2);
    assert_eq!(best["iteration"], 1);
    assert_eq!(evidence["trial_receipt_ids"].as_array().unwrap().len(), 2);
    assert_eq!(run["foundry_receipt_id"], evidence["trial_receipt_ids"][0]);
    assert_eq!(run["foundry_receipt_id"], best["trial_receipt_id"]);
    assert_eq!(run["foundry_receipt_digest"], best["trial_receipt_digest"]);
    assert_eq!(run["baseline_metrics"]["median_cost_usd"], json!(0.08));
    assert_eq!(run["baseline_metrics"], evidence["baseline_metrics"]);
    for key in [
        "baseline_eval_run_id",
        "candidate_eval_run_id",
        "dataset_snapshot_digest",
    ] {
        assert_eq!(run[key], best[key], "{key}");
        assert_eq!(run[key], evidence[key], "{key}");
    }
    let ds_digest = detail["run"]["dataset_snapshot_digest"].as_str().unwrap();
    assert_eq!(ds_digest, "7".repeat(64));
    assert_eq!(
        detail["proposal"]["artifact"]["candidateConfigDigest"],
        json!("b".repeat(64)),
        "canonical configDigest must take precedence over llm-only configurationDigest"
    );
    let base_eval_id =
        Uuid::parse_str(detail["run"]["baseline_eval_run_id"].as_str().unwrap()).unwrap();
    let cand_eval_id =
        Uuid::parse_str(detail["run"]["candidate_eval_run_id"].as_str().unwrap()).unwrap();
    assert_ne!(base_eval_id, cand_eval_id);
    let base_eval = state
        .get_eval_run(base_eval_id)
        .await
        .expect("baseline eval_run persisted");
    let cand_eval = state
        .get_eval_run(cand_eval_id)
        .await
        .expect("candidate eval_run persisted");
    assert_eq!(base_eval.target_kind, "foundry_workflow_revision");
    assert_eq!(cand_eval.target_kind, "foundry_workflow_revision");
    let base_trials = state.list_eval_run_case_trials(base_eval_id).await.unwrap();
    let cand_trials = state.list_eval_run_case_trials(cand_eval_id).await.unwrap();
    assert_eq!(base_trials.len(), 3);
    assert_eq!(cand_trials.len(), 3);
    for trials in [&base_trials, &cand_trials] {
        assert!(trials.iter().any(|trial| {
            trial.details_json["case_name"] == "foundry-seed-1-enterprise-renewal"
        }));
    }
    assert_eq!(
        base_trials[0].foundry_receipt_id.as_deref(),
        detail["run"]["foundry_receipt_id"].as_str()
    );
    assert_eq!(
        cand_trials[0].foundry_receipt_digest.as_deref(),
        detail["run"]["foundry_receipt_digest"].as_str()
    );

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

    // Closed-loop Finding #9: generic /continue is forbidden (409) for workflow_revision proposals!
    let (cont_st, cont_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/continue"),
            json!({ "expected_artifact_digest": prop_digest }),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(cont_st, StatusCode::CONFLICT, "{cont_body}");

    // Closed-loop Finding #9: apply-receipt BEFORE Foundry actually publishes candidateRevision=4
    // MUST NOT blindly mark 'applied' — stays 'awaiting_verification' with verified_by_readback=false!
    let (unverified_st, unverified_prop) = request_value(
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
                "published_revision": 4, "result":{"publicationGeneration":"9"}
            }),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(unverified_st, StatusCode::OK, "{unverified_prop}");
    assert_eq!(unverified_prop["status"], json!("awaiting_verification"));
    assert_eq!(
        unverified_prop["execution_receipt"]["verified_by_readback"],
        json!(false)
    );
    assert_eq!(
        unverified_prop["execution_receipt"]["verification_status"],
        json!("verification_mismatch")
    );
    // Linked run MUST NOT be marked applied yet!
    let run_unverified = state.get_evolve_fleet_run(run_id).await.unwrap();
    assert_eq!(run_unverified.status, "proposal_ready");

    // A republish of the exact same revision must not verify the original receipt.
    *foundry_state.published_revision.lock().await = 4;
    *foundry_state.trial_mode.lock().await = "republished".into();
    let (mismatch, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/verify-apply"),
            json!({"expected_artifact_digest":prop_digest}),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(mismatch, StatusCode::CONFLICT);
    assert_eq!(
        state.get_evolve_fleet_run(run_id).await.unwrap().status,
        "proposal_ready"
    );
    *foundry_state.trial_mode.lock().await = "normal".into();

    // Now Foundry actually publishes revision 4 -> POST /api/fde/proposals/{id}/verify-apply verifies
    // live readback and promotes BOTH proposal AND linked evolve_fleet_run to 'applied'!
    *foundry_state.published_revision.lock().await = 4;
    let (verify_st, applied) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/verify-apply"),
            json!({ "expected_artifact_digest": prop_digest }),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(verify_st, StatusCode::OK, "{applied}");
    assert_eq!(applied["status"], json!("applied"));
    assert_eq!(
        applied["execution_receipt"]["verified_by_readback"],
        json!(true)
    );
    assert_eq!(
        applied["execution_receipt"]["verification_status"],
        json!("verified")
    );
    assert_eq!(
        applied["execution_receipt"]["verified_published_revision"],
        json!("4")
    );
    assert_eq!(
        applied["execution_receipt"]["verified_published_digest"],
        json!("f".repeat(64))
    );
    assert_eq!(
        applied["execution_receipt"]["published_revision"],
        json!("4")
    );
    assert_eq!(applied["execution_receipt"]["stale_base"], json!(false));
    assert_eq!(
        applied["execution_receipt"]["verified_publication_generation"],
        "9"
    );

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
    let (status, report) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{run_id}/recommendations/inspect-adoption"),
            json!({}),
            &requester_headers,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["result"]["status"], "published");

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

async fn run_classified_suite(
    mode: &str,
    pay: Value,
    first_model: &str,
    execution: Value,
) -> (Value, Vec<(String, Value)>) {
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let (addr, foundry, handle) = spawn_mock_evolve_foundry(3, true, mode).await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let (_, server) = create_evolve_test_team_and_mcp(app.clone(), addr).await;
    let dataset = state
        .create_eval_dataset(CreateEvalDataset {
            name: "Workflow input labels".into(),
            description: None,
        })
        .await
        .unwrap();
    // list_eval_cases returns the newest cases first. Only the last two are selected.
    for (name, input, grading_policy) in [
        (
            "unused",
            json!({"targetType":"Archive","data_classification":"RESTRICTED"}),
            json!({}),
        ),
        (
            "pay",
            pay,
            json!({"data_classification":{"sensitivity":"CONFIDENTIAL","compartments":["HR"]}}),
        ),
        (
            "invoice",
            json!({"target_type":"Invoice","data_classification":{"sensitivity":"INTERNAL","compartments":["EU"]}}),
            json!({}),
        ),
    ] {
        let mut input = input;
        input["name"] = json!(name);
        input["inputs"]["text"] = json!(name);
        state
            .create_eval_case(
                dataset.id,
                CreateEvalCase {
                    input,
                    grading_policy,
                    expected: Some(
                        json!({"data_classification":"RESTRICTED","target_type":"Answer"}),
                    ),
                },
            )
            .await
            .unwrap();
    }
    let headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "fleet-requester"),
    ];
    let run: Value = request_json(app.clone(), json_request_with_headers("POST", "/api/evolve/runs", json!({
        "target":{"mcp_server_id":server.id,"workflow_id":"OutreachFollowUpProposalWorkflow","base_revision":3},
        "goal":{"kind":"reduce_cost","text":"Reduce cost"},
        "validation":{"kind":"suite","dataset_id":dataset.id,"count":2},
        "limits":{"allowed_models":[{"provider":"deepseek","name":first_model},{"provider":"deepseek","name":"deepseek-flash"}],
            "allowed_prompt_fields":["systemPrompt"],"max_cases":3,"max_iterations":1,"max_spend_usd":5.0},
        "data_classification":json!({"sensitivity":"internal","compartments":["Ops"]}).to_string()
    }), &headers)).await;
    let path = format!("/api/evolve/runs/{}/execute", run["id"].as_str().unwrap());
    let detail = request_json(
        app,
        json_request_with_headers("POST", &path, execution, &headers),
    )
    .await;
    let calls = foundry.calls.lock().await.clone();
    handle.abort();
    (detail, calls)
}

#[tokio::test]
async fn fleet_trial_checks_every_model_for_selected_types_with_the_wire_label() {
    let pay = json!({
        "object":{"type":"Payroll","id":"p1"},
        "inputs":{"object":{"type":"OtherInput","id":"i1"}},
        "evidence":[{"object":{"type":"OtherEvidence","id":"e1"},"revision":1}]
    });
    let (_, calls) = run_classified_suite("normal", pay, "limited-model", json!({})).await;
    let trial = &calls
        .iter()
        .find(|(tool, _)| tool == "ontology_trial_workflow_step")
        .unwrap()
        .1;
    let label = json!({"sensitivity":"CONFIDENTIAL","compartments":["EU","HR","Ops"]});
    assert_eq!(trial["classification"], label);
    assert_eq!(trial["cases"].as_array().unwrap().len(), 2);
    assert!(!trial["cases"].to_string().contains("unused"));
    for model in ["deepseek-chat", "limited-model", "deepseek-flash"] {
        let mut types = Vec::new();
        for (_, args) in calls.iter().filter(|(tool, args)| {
            tool == "ontology_check_model_clearance" && args["model"] == model
        }) {
            assert_eq!(args["classification"], label);
            types.push(args["targetType"].as_str().unwrap());
        }
        types.sort_unstable();
        assert_eq!(types, ["CustomerLead", "Invoice", "Payroll"], "{model}");
    }
    assert_eq!(trial["variants"].as_array().unwrap().len(), 2);
    assert_eq!(
        trial["variants"][1]["llm"]["model"]["name"],
        "deepseek-flash"
    );
}

async fn assert_payroll_stops_baseline(pay: Value) {
    let (detail, calls) =
        run_classified_suite("deny_baseline_payroll", pay, "limited-model", json!({})).await;
    assert!(calls.iter().any(|(tool, args)| {
        tool == "ontology_check_model_clearance"
            && args["model"] == "deepseek-chat"
            && args["targetType"] == "Payroll"
    }));
    assert!(
        !calls
            .iter()
            .any(|(tool, _)| tool == "ontology_trial_workflow_step")
    );
    assert_eq!(detail["run"]["status"], "failed");
    assert!(
        detail["run"]["stop_reason"]
            .as_str()
            .unwrap()
            .contains("baseline model deepseek/deepseek-chat failed Foundry check_model_clearance")
    );
}

#[tokio::test]
async fn fleet_trial_stops_when_only_the_second_case_type_denies_the_baseline() {
    assert_payroll_stops_baseline(json!({"object":{"type":"Payroll","id":"p1"}})).await;
}

#[tokio::test]
async fn fleet_trial_checks_inputs_object_before_evidence() {
    assert_payroll_stops_baseline(json!({
        "inputs":{"object":{"type":"Payroll","id":"p1"}},
        "evidence":[{"object":{"type":"CustomerLead","id":"lead-1"},"revision":1}]
    }))
    .await;
}

#[tokio::test]
async fn fleet_trial_checks_first_evidence_object() {
    assert_payroll_stops_baseline(json!({
        "evidence":[{"object":{"type":"Payroll","id":"p1"},"revision":1}]
    }))
    .await;
}

#[tokio::test]
async fn fleet_trial_does_not_look_past_an_untyped_binding() {
    let pay = json!({
        "inputs":{"object":{"$ref":"record"}},
        "evidence":[{"object":{"type":"Payroll","id":"p1"},"revision":1}]
    });
    let (_, calls) =
        run_classified_suite("deny_baseline_payroll", pay, "limited-model", json!({})).await;
    assert!(
        calls
            .iter()
            .any(|(tool, _)| tool == "ontology_trial_workflow_step")
    );
    assert!(!calls.iter().any(|(tool, args)| {
        tool == "ontology_check_model_clearance" && args["targetType"] == "Payroll"
    }));
}

#[tokio::test]
async fn fleet_trial_sends_the_exact_cleared_pair_for_each_override() {
    let pay = json!({"object":{"type":"Payroll","id":"p1"}});
    let execution = json!({"candidate_overrides":[
        {"name":"model-case","model":{"provider":"deepseek","name":"limited-model"}},
        {"name":"provider-case","model":{"provider":"DeepSeek","name":"deepseek-flash"}}
    ]});
    let (detail, calls) = run_classified_suite("normal", pay, "Limited-Model", execution).await;
    let (_, trial) = calls
        .iter()
        .find(|(tool, _)| tool == "ontology_trial_workflow_step")
        .unwrap();
    assert_eq!(trial["variants"].as_array().unwrap().len(), 3);
    for (index, name) in [(1, "Limited-Model"), (2, "deepseek-flash")] {
        let model = &trial["variants"][index]["llm"]["model"];
        assert_eq!(model, &json!({"provider":"deepseek","name":name}));
        assert!(calls.iter().any(|(tool, args)| {
            tool == "ontology_check_model_clearance"
                && args["targetType"] == "Payroll"
                && args["provider"] == model["provider"]
                && args["model"] == model["name"]
        }));
    }
    assert!(detail["run"]["foundry_receipt_id"].is_string());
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

    // Even a cheaper candidate with a passing median must be disqualified by
    // one missing validation or failed mandatory assertion.
    for (validation, assertions) in [
        (Value::Null, json!([])),
        (
            json!({"passed": true}),
            json!([{"passed": true}, {"passed": false}]),
        ),
        (json!({"passed": true}), json!([{"kind":"tool_called"}])),
        (json!({"passed": true}), json!({"passed":true})),
    ] {
        let mut bad = receipt.clone();
        let mut cell = bad["results"][1].clone();
        cell["caseName"] = json!("bad");
        cell["validation"] = validation;
        cell["assertions"] = assertions;
        assert!(
            !crate::eval_foundry_trial::foundry_case_validation_failures(&cell, true).is_empty()
        );
        assert_eq!(
            crate::eval_foundry_trial::foundry_case_validation_failures(&cell, false).is_empty(),
            cell["validation"].is_null()
        );
        let mut good = bad["results"][1].clone();
        good["caseName"] = json!("other");
        bad["results"].as_array_mut().unwrap().extend([good, cell]);
        let scored = score_foundry_trial_receipt_tool(
            &bad,
            &migrate_goal,
            &default_constraints_for_goal(&migrate_goal),
        )
        .unwrap();
        assert!(scored.winning_variant_name.is_none());
        let cand = scored
            .candidates
            .iter()
            .find(|c| c.name == "migrated-parity")
            .unwrap();
        assert_eq!(cand.validation_pass_rate, 2.0 / 3.0);
        assert!(!cand.constraints_passed);
        assert_eq!(cand.aggregate_metrics.failure_diagnostics.len(), 1);
    }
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
                    "ontology_trial_workflow_step",
                    "ontology_get_trial_workflow_receipt"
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
    assert_eq!(
        ns_detail["run"]["candidate_stage_status"],
        json!("staging_failed")
    );
    assert!(
        ns_detail["run"]["evidence_summary"]["blocking_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("staging_tool_not_allowlisted"))
    );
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
async fn evolve_fleet_closed_loop_pack_binding_receipt_tamper_staging_mismatch_and_cas_cancel() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    // 1. Pack-bound specialist & orchestrator agent resolution (Finding #1):
    // Install + stage packs/aip-evolve, execute a run, and verify every specialist binds to the
    // materialized pack agent + pinned agent_version_id!
    let (foundry_addr, _foundry_state, foundry_handle) =
        spawn_mock_evolve_foundry(3, true, "normal").await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let pack_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packs/aip-evolve");
    let manifest_path = std::fs::canonicalize(pack_dir.join("package.yaml"))
        .expect("canonicalize aip-evolve package.yaml")
        .display()
        .to_string();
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
    let staged: WorkflowPackInstallation = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-packs/installations/{}/stage", installed.id),
            json!({ "reason": "bind aip-evolve agents for closed-loop test" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(staged.status, "staged");
    let pack_bindings = state
        .list_workflow_pack_bindings(installed.id)
        .await
        .expect("list pack bindings");

    let (_team, server) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr).await;
    let alice_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-pack-requester"),
    ];
    let created_pack_run: Value = request_json(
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
                "goal": { "kind": "reduce_cost", "text": "Use pack-bound specialists" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": {
                    "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }],
                    "allowed_prompt_fields": ["systemPrompt"],
                    "max_iterations": 1,
                    "max_cases": 5,
                    "max_spend_usd": 5.0
                }
            }),
            &alice_headers,
        ),
    )
    .await;
    let pack_run_id = Uuid::parse_str(created_pack_run["id"].as_str().unwrap()).unwrap();
    let pack_detail: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{pack_run_id}/execute"),
            json!({}),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(pack_detail["run"]["status"], json!("proposal_ready"));
    let pack_nodes = pack_detail["nodes"].as_array().unwrap();
    for node in pack_nodes {
        let role = node["role"].as_str().unwrap();
        if role == "orchestrator" {
            continue;
        }
        assert_eq!(
            node["metrics"]["from_workflow_pack"],
            json!(true),
            "specialist '{role}' must bind from installed aip-evolve pack: {node}"
        );
        assert_eq!(
            node["metrics"]["pack_installation_id"],
            json!(installed.id.to_string())
        );
        let binding_key = role.replace('_', "-");
        let expected_binding = pack_bindings
            .iter()
            .find(|b| b.binding_type == "agent" && b.binding_key == binding_key)
            .expect("pack binding for role");
        assert_eq!(
            node["metrics"]["agent_version_id"],
            json!(expected_binding.target_id.unwrap().to_string()),
            "specialist '{role}' must pin exact pack AgentVersion"
        );
    }
    foundry_handle.abort();

    // 2. Fail-closed tampered trial receipt readback (Finding #7):
    let (tamper_addr, tamper_state, tamper_handle) =
        spawn_mock_evolve_foundry(3, true, "tamper_receipt_readback").await;
    let (_t2, tamper_server) = create_evolve_test_team_and_mcp(app.clone(), tamper_addr).await;
    for (mode, reason) in [
        ("tamper_receipt_readback", "digest mismatch"),
        ("duplicate_cell", "duplicate cell"),
        ("dropped_on_exhaustion", "omitted result"),
        ("wrong_effective_model", "effectiveModel"),
        ("wrong_provider_case", "effectiveModel.provider"),
        ("wrong_baseline_flag", "isBaseline"),
        ("wrong_base_config", "baseConfigDigest"),
        ("wrong_revision", "candidateRevision"),
        ("mismatched_blocked", "blockedCases"),
        ("missing_cost", "costUsd"),
        ("underreported_cost", "under-reports"),
        ("bad_budget", "budget.exhausted"),
        ("bad_tokens", "tokens.total"),
        ("disagree_config", "configDigest"),
    ] {
        *tamper_state.trial_mode.lock().await = mode.to_string();
        let tamper_run: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/evolve/runs",
                json!({
                    "target": { "mcp_server_id": tamper_server.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                    "goal": { "kind": "reduce_cost", "text": "Tampered receipt check" },
                    "validation": { "kind": "representative_cases", "count": 2 },
                    "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }], "max_iterations": 1 }
                }),
                &alice_headers,
            ),
        )
        .await;
        let tamper_run_id = Uuid::parse_str(tamper_run["id"].as_str().unwrap()).unwrap();
        let (tamper_exec_st, tamper_err) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/evolve/runs/{tamper_run_id}/execute"),
                json!({}),
                &alice_headers,
            ),
        )
        .await;
        assert_eq!(
            tamper_exec_st,
            StatusCode::BAD_GATEWAY,
            "{mode}: {tamper_err}"
        );
        assert!(
            tamper_err.to_string().contains(reason),
            "{mode}: {tamper_err}"
        );
        let tamper_after = state.get_evolve_fleet_run(tamper_run_id).await.unwrap();
        assert_eq!(tamper_after.status, "failed");
        assert!(tamper_after.baseline_eval_run_id.is_none());
        assert!(tamper_after.candidate_eval_run_id.is_none());
        assert!(tamper_after.fde_proposal_id.is_none());
        assert!(tamper_after.execution_lease_id.is_none());
        let tamper_insights = state
            .list_evolve_fleet_insights(tamper_run_id)
            .await
            .unwrap();
        assert!(
            tamper_insights
                .iter()
                .any(|i| i.category == "trial_receipt_verification_failed"),
            "tampered receipt readback must record trial_receipt_verification_failed insight"
        );
    }
    assert!(tamper_state.staged_revisions.lock().await.is_empty());
    tamper_handle.abort();

    // 3. Fail-closed candidate staging digest mismatch (Finding #8):
    let (mismatch_addr, _mismatch_state, mismatch_handle) =
        spawn_mock_evolve_foundry(3, true, "stage_digest_mismatch").await;
    let (_t3, mismatch_server) = create_evolve_test_team_and_mcp(app.clone(), mismatch_addr).await;
    let mismatch_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": { "mcp_server_id": mismatch_server.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                "goal": { "kind": "reduce_cost", "text": "Stage mismatch check" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }], "max_iterations": 1 }
            }),
            &alice_headers,
        ),
    )
    .await;
    let mismatch_run_id = mismatch_run["id"].as_str().unwrap();
    let (mis_st, mis_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{mismatch_run_id}/execute"),
            json!({}),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(mis_st, StatusCode::OK, "{mis_detail}");
    assert_eq!(mis_detail["run"]["status"], json!("failed"));
    assert_eq!(
        mis_detail["run"]["candidate_stage_status"],
        json!("staging_failed")
    );
    assert!(mis_detail["run"]["fde_proposal_id"].is_null());
    assert!(mis_detail["proposal"].is_null());
    assert!(
        mis_detail["run"]["evidence_summary"]["blocking_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("staged_configuration_digest_mismatch"))
    );
    mismatch_handle.abort();

    // 4. CAS concurrent execute 409 + cancel-while-running protection (Finding #10):
    let (cas_addr, _cas_state, cas_handle) = spawn_mock_evolve_foundry(3, true, "normal").await;
    let (_t4, cas_server) = create_evolve_test_team_and_mcp(app.clone(), cas_addr).await;
    let cas_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/runs",
            json!({
                "target": { "mcp_server_id": cas_server.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                "goal": { "kind": "reduce_cost", "text": "CAS concurrency check" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }], "max_iterations": 1 }
            }),
            &alice_headers,
        ),
    )
    .await;
    let cas_run_id = Uuid::parse_str(cas_run["id"].as_str().unwrap()).unwrap();
    let lease_a = Uuid::new_v4().to_string();
    let claimed = state
        .claim_evolve_fleet_run_for_execution(cas_run_id, &lease_a)
        .await
        .expect("claim run");
    assert_eq!(claimed.status, "running");
    assert_eq!(
        claimed.execution_lease_id.as_deref(),
        Some(lease_a.as_str())
    );
    assert_eq!(claimed.version, 2);

    // Concurrent /execute while already running MUST return 409 Conflict (run_already_running)!
    let (dup_exec_st, dup_exec_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{cas_run_id}/execute"),
            json!({}),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(dup_exec_st, StatusCode::CONFLICT, "{dup_exec_body}");

    // Cancel while running MUST succeed, bump version, and clear execution_lease_id!
    let (cancel_running_st, cancelled_running) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{cas_run_id}/cancel"),
            json!({ "reason": "operator aborted running fleet" }),
            &alice_headers,
        ),
    )
    .await;
    assert_eq!(cancel_running_st, StatusCode::OK, "{cancelled_running}");
    assert_eq!(cancelled_running["status"], json!("cancelled"));
    assert!(cancelled_running["execution_lease_id"].is_null());
    assert_eq!(cancelled_running["version"], json!(3));

    // Late in-flight executor attempting a CAS write with its old lease/version MUST fail closed
    // and MUST NEVER overwrite 'cancelled'!
    let mut stale_writer = claimed.clone();
    stale_writer.status = "proposal_ready".to_string();
    let late_write = state
        .update_evolve_fleet_run_cas(stale_writer, claimed.version, Some(&lease_a))
        .await;
    assert!(
        late_write.is_err(),
        "stale lease CAS write must fail closed after cancel"
    );
    let after_late_write = state.get_evolve_fleet_run(cas_run_id).await.unwrap();
    assert_eq!(after_late_write.status, "cancelled");
    assert_eq!(after_late_write.version, 3);
    cas_handle.abort();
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
        "eval_runs",
        "eval_run_case_trials",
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

    let (foundry_addr, foundry_state, foundry_handle) =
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
                    "ontology_get_trial_workflow_receipt",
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
    assert_eq!(detail_a["run"]["candidate_stage_status"], json!("verified"));
    assert!(
        detail_a["run"]["dataset_snapshot_digest"]
            .as_str()
            .is_some()
    );
    assert!(detail_a["run"]["baseline_eval_run_id"].as_str().is_some());
    assert!(detail_a["run"]["candidate_eval_run_id"].as_str().is_some());
    assert!(detail_a["run"]["foundry_receipt_id"].as_str().is_some());
    assert!(detail_a["run"]["foundry_receipt_digest"].as_str().is_some());
    assert!(detail_a["run"]["version"].as_i64().unwrap() >= 2);
    assert!(detail_a["run"]["checkpoint"].is_object());
    assert!(!detail_a["nodes"].as_array().unwrap().is_empty());
    assert!(!detail_a["insights"].as_array().unwrap().is_empty());
    assert!(!detail_a["artifacts"].as_array().unwrap().is_empty());

    // Provision Tenant B and execute a real fleet run inside Tenant B to prove bidirectional
    // forced RLS isolation across BOTH tenants under NOBYPASSRLS!
    let org_b: Organization = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/organizations",
            tenant_b,
            "admin",
            "admin-b",
            json!({ "name": "Org B", "slug": format!("org-b-{}", &Uuid::new_v4().to_string()[..8]) }),
        ),
    )
    .await;
    let team_b: Team = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/organizations/{}/teams", org_b.id),
            tenant_b,
            "admin",
            "admin-b",
            json!({ "name": "Team B", "slug": format!("team-b-{}", &Uuid::new_v4().to_string()[..8]) }),
        ),
    )
    .await;
    let (grant_b_st, _) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/teams/{}/provider-access", team_b.id),
            tenant_b,
            "admin",
            "admin-b",
            json!({ "provider_name": "deepseek", "model_allowlist": ["deepseek-chat", "deepseek-flash"] }),
        ),
    )
    .await;
    assert_eq!(grant_b_st, StatusCode::OK);
    let server_b: McpServerRecord = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_b.id),
            tenant_b,
            "admin",
            "admin-b",
            json!({
                "name": "foundry-b",
                "transport": "streamable_http",
                "config": { "endpoint": format!("http://{foundry_addr}/mcp"), "pinned_ontology": "MDNCompany" },
                "tool_allowlist": [
                    "ontology_inspect_workflow_revisions",
                    "ontology_check_model_clearance",
                    "ontology_trial_workflow_step",
                    "ontology_get_trial_workflow_receipt",
                    "ontology_create_workflow_candidate_revision"
                ],
                "status": "active"
            }),
        ),
    )
    .await;
    let run_b: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/evolve/runs",
            tenant_b,
            "admin",
            "bob-b",
            json!({
                "target": { "mcp_server_id": server_b.id, "workflow_id": "OutreachFollowUpProposalWorkflow", "base_revision": 3 },
                "goal": { "kind": "reduce_cost", "text": "Cut cost on PG Tenant B" },
                "validation": { "kind": "representative_cases", "count": 2 },
                "limits": { "allowed_models": [{ "provider": "deepseek", "name": "deepseek-flash" }], "max_iterations": 1 }
            }),
        ),
    )
    .await;
    let run_b_id = Uuid::parse_str(run_b["id"].as_str().unwrap()).unwrap();

    // CAS concurrency + cancel-while-running verification on real PG17 (Tenant B):
    let lease_b = Uuid::new_v4().to_string();
    let mut state_b = state.clone();
    state_b.tenant_id = tenant_b;
    let claimed_b = scope_request_tenant_id(tenant_b, async {
        state_b
            .claim_evolve_fleet_run_for_execution(run_b_id, &lease_b)
            .await
    })
    .await
    .expect("PG17 claim run_b");
    let dup_claim_b = scope_request_tenant_id(tenant_b, async {
        state_b
            .claim_evolve_fleet_run_for_execution(run_b_id, "second-lease")
            .await
    })
    .await;
    assert!(
        dup_claim_b.is_err(),
        "PG17 concurrent claim while running must fail with 409"
    );
    let mut wrong_ver = claimed_b.clone();
    wrong_ver.stop_reason = Some("stale".to_string());
    let wrong_ver_res = scope_request_tenant_id(tenant_b, async {
        state_b
            .update_evolve_fleet_run_cas(wrong_ver, claimed_b.version - 1, Some(&lease_b))
            .await
    })
    .await;
    assert!(
        wrong_ver_res.is_err(),
        "PG17 stale CAS version update must fail closed"
    );
    let cancelled_b = scope_request_tenant_id(tenant_b, async {
        state_b
            .cancel_evolve_fleet_run_cas(run_b_id, "pg17 cancel while running".to_string())
            .await
    })
    .await
    .expect("PG17 cancel while running");
    assert_eq!(cancelled_b.status, "cancelled");
    assert!(cancelled_b.execution_lease_id.is_none());

    // Cross-tenant isolation (both directions): Tenant B CANNOT see Tenant A's run, and Tenant A CANNOT see Tenant B's run!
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
    let (get_a_sees_b_st, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/runs/{run_b_id}"))
            .header("x-mdn-agents-tenant-id", tenant_a.to_string())
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "admin-a")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(get_a_sees_b_st, StatusCode::NOT_FOUND);

    // Direct SQL under NOBYPASSRLS role scoped to tenant_b sees 0 of tenant_a's rows across all 6 tables!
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
        "eval_runs",
        "eval_run_case_trials",
    ] {
        let leaked_a_count: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {table} WHERE tenant_id = $1"
        ))
        .bind(tenant_a)
        .fetch_one(&mut *conn_b)
        .await
        .unwrap();
        assert_eq!(
            leaked_a_count, 0,
            "NOBYPASSRLS tenant_b must see 0 tenant_a rows in {table}"
        );
    }

    // Fresh AppState restart reload proof on real PG17: all closed-loop fields + child sessions survive restart!
    let mut reloaded_state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    reloaded_state.store = StoreBackend::Postgres(pool.clone());
    reloaded_state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    reloaded_state.tenant_id = tenant_a;
    reloaded_state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    reloaded_state.mcp_gateway_config = None;
    let reloaded_run = scope_request_tenant_id(tenant_a, async {
        reloaded_state.get_evolve_fleet_run(run_a_id).await
    })
    .await
    .expect("reload run_a across fresh AppState");
    assert_eq!(reloaded_run.status, "proposal_ready");
    assert_eq!(reloaded_run.candidate_stage_status, "verified");
    assert!(reloaded_run.dataset_snapshot_digest.is_some());
    assert!(reloaded_run.baseline_eval_run_id.is_some());
    assert!(reloaded_run.candidate_eval_run_id.is_some());
    assert!(reloaded_run.foundry_receipt_id.is_some());
    assert!(reloaded_run.foundry_receipt_digest.is_some());
    assert!(reloaded_run.checkpoint.is_some());

    // Approve + fail-closed apply-receipt (unverified -> awaiting_verification) -> publish -> verify-apply!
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
    let (apply_unv_st, apply_unv_body) = request_value(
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
    assert_eq!(apply_unv_st, StatusCode::OK, "{apply_unv_body}");
    assert_eq!(apply_unv_body["status"], json!("awaiting_verification"));
    assert_eq!(
        apply_unv_body["execution_receipt"]["verified_by_readback"],
        json!(false)
    );

    *foundry_state.published_revision.lock().await = 4;
    let (verify_st, verified_body) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/fde/proposals/{prop_id}/verify-apply"),
            tenant_a,
            "admin",
            "alice-a",
            json!({ "expected_artifact_digest": prop_digest }),
        ),
    )
    .await;
    assert_eq!(verify_st, StatusCode::OK, "{verified_body}");
    assert_eq!(verified_body["status"], json!("applied"));
    assert_eq!(
        verified_body["execution_receipt"]["verified_by_readback"],
        json!(true)
    );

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

#[tokio::test]
async fn evolve_fleet_model_turns_chain_verified_outputs_and_use_measured_usage() {
    Box::pin(exercise_fleet_model_turns("normal")).await;
}

#[tokio::test]
async fn fleet_specialists_need_clearance_for_the_batch_before_reading_case_assertions() {
    Box::pin(exercise_fleet_model_turns("deny_restricted_batch")).await;
}

#[tokio::test]
async fn fleet_specialists_ignore_an_ordinary_invoice_category() {
    Box::pin(exercise_fleet_model_turns("suite_invoice")).await;
}

#[tokio::test]
async fn fleet_specialists_ignore_an_ordinary_sensitivity_word() {
    Box::pin(exercise_fleet_model_turns("suite_confidential")).await;
}

#[tokio::test]
async fn fleet_specialists_require_the_type_of_an_unmarked_object() {
    Box::pin(exercise_fleet_model_turns("suite_object")).await;
}

#[tokio::test]
async fn fleet_specialists_require_the_type_of_inputs_object() {
    Box::pin(exercise_fleet_model_turns("suite_inputs_object")).await;
}

#[tokio::test]
async fn fleet_specialists_require_each_type_on_the_same_server() {
    Box::pin(exercise_fleet_model_turns("suite_marked_type")).await;
}

#[tokio::test]
async fn fleet_specialists_reject_another_server_at_suite_preparation() {
    Box::pin(exercise_fleet_model_turns("suite_other_server")).await;
}

#[tokio::test]
async fn fleet_specialists_recheck_the_server_before_the_next_turn() {
    Box::pin(exercise_fleet_model_turns("suite_changed")).await;
}

#[tokio::test]
async fn fleet_specialists_refuse_a_malformed_marked_category() {
    Box::pin(exercise_fleet_model_turns("suite_invalid")).await;
}

#[tokio::test]
async fn marked_expected_category_stays_out_of_fleet_checks() {
    Box::pin(exercise_fleet_model_turns("suite_expected_category")).await;
}

#[tokio::test]
async fn fleet_specialists_check_the_expected_source_before_a_turn() {
    Box::pin(exercise_fleet_model_turns("suite_expected")).await;
}

#[tokio::test]
async fn fleet_specialists_join_the_suite_and_deduplicate_types_on_every_turn() {
    Box::pin(exercise_fleet_model_turns("suite_join")).await;
}

async fn add_specialist_case(state: &AppState, dataset: Uuid, input: Value, policy: Value) {
    state
        .create_eval_case(
            dataset,
            CreateEvalCase {
                input,
                expected: None,
                grading_policy: policy,
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn receipt_source_readback_label_stops_the_evaluation_turn() {
    Box::pin(exercise_fleet_model_turns("suite_readback_label")).await;
}
#[tokio::test]
async fn receipt_source_step_label_stops_the_evaluation_turn() {
    Box::pin(exercise_fleet_model_turns("suite_step_label")).await;
}
#[tokio::test]
async fn receipt_source_result_type_stops_the_evaluation_turn() {
    Box::pin(exercise_fleet_model_turns("suite_row_type")).await;
}
#[tokio::test]
async fn receipt_source_error_stays_out_of_all_specialist_requests() {
    Box::pin(exercise_fleet_model_turns("suite_failed_row")).await;
}

#[tokio::test]
async fn receipt_source_resume_rechecks_the_source_and_omits_stored_errors() {
    Box::pin(exercise_fleet_model_turns("suite_checkpoint")).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_evolve_ontology_handoff_checks_the_writer() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(exercise_fleet_model_turns_in("normal", state)).await;
}

async fn exercise_fleet_model_turns(mode: &str) {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    Box::pin(exercise_fleet_model_turns_in(mode, state)).await;
}

async fn exercise_fleet_model_turns_in(mode: &str, mut state: AppState) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _eval_hosts = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _key = EnvVarGuard::set("MDN_TEST_FLEET_MODEL_KEY", "local-test-key");
    let (foundry_addr, foundry, foundry_handle) = spawn_mock_evolve_foundry(3, true, mode).await;
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let requests = Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
    let (_, server) = create_evolve_test_team_and_mcp(app.clone(), foundry_addr).await;
    let mut change_after_analysis = None;
    let suite = mode.starts_with("suite_");
    let validation = if suite {
        let dataset = state
            .create_eval_dataset(CreateEvalDataset {
                name: "Specialist inputs".into(),
                description: None,
            })
            .await
            .unwrap();
        let mut input = json!({"name":"review-lead","object":{"type":"CustomerLead","id":"lead-1"},"inputs":{}});
        let mut policy = json!({"assertions":[{"value":"Northwind-23"}]});
        match mode {
            "suite_invoice" => input["classification"] = json!("invoice"),
            "suite_expected"
            | "suite_readback_label"
            | "suite_step_label"
            | "suite_row_type"
            | "suite_failed_row"
            | "suite_checkpoint" => {}
            "suite_expected_category" => policy["mcp_server_id"] = json!(server.id),
            "suite_confidential" => input["classification"] = json!("confidential"),
            "suite_object" => input["object"]["type"] = json!("Payroll"),
            "suite_inputs_object" => {
                input.as_object_mut().unwrap().remove("object");
                input["inputs"]["object"] = json!({"type":"Payroll","id":"p1"});
            }
            "suite_marked_type" | "suite_join" => {
                input["mcp_server_id"] = json!(server.id);
                input["target_type"] = json!("Payroll");
                input["object"]["type"] = json!("Payroll");
                if mode == "suite_join" {
                    policy["targetType"] = json!("Invoice");
                    policy["classification"] =
                        json!({"sensitivity":"RESTRICTED","compartments":["HR"]});
                }
            }
            "suite_invalid" => {
                input["foundry_data"] = json!(true);
                input["classification"] = json!("invoice");
            }
            "suite_other_server" => input["mcp_server_id"] = json!(Uuid::new_v4()),
            "suite_changed" => change_after_analysis = Some(dataset.id),
            _ => unreachable!(),
        }
        if matches!(mode, "suite_expected" | "suite_expected_category") {
            let expected = if mode == "suite_expected_category" {
                json!({"classification":"invoice"})
            } else {
                json!({"mcp_server_id":server.id,"targetType":"Payroll",
                    "classification":{"sensitivity":"RESTRICTED","compartments":["HR"]}})
            };
            state
                .create_eval_case(
                    dataset.id,
                    CreateEvalCase {
                        input,
                        grading_policy: policy,
                        expected: Some(expected),
                    },
                )
                .await
                .unwrap();
        } else {
            add_specialist_case(&state, dataset.id, input, policy).await;
        }
        json!({"kind":"suite","dataset_id":dataset.id})
    } else {
        json!({"kind":"representative_cases","object_set":Uuid::new_v4(),"count":3})
    };
    let writer = state.clone();
    let log = requests.clone();
    let checkpoint = Arc::new(tokio::sync::Mutex::new(None));
    let snapshot = checkpoint.clone();
    let save_checkpoint = mode == "suite_checkpoint";
    let llm=axum::Router::new().route("/v1/chat/completions",post(move |Json(body):Json<Value>| {
        let log=log.clone();
        let writer=writer.clone();
        let snapshot=snapshot.clone();
        async move{
            let mut input:Value=serde_json::from_str(body["messages"][1]["content"].as_str().unwrap()).unwrap();
            let related = input["context"]["mode"] == "related_graph";
            let output=match input["role"].as_str().unwrap(){
                "analysis" if related=>json!({"analysis":"risk of missed closure","criterion":"retain all closures"}),
                "test_creation" if related=>json!({"rubric":"retain closure","failure_condition":"missed closure","min_counterexamples":1}),
                "model_swapping" if related=>json!({"model_index":1,"reason":"preserves active links"}),
                "prompt_engineering" if related=>json!({"rationale":"guard respects links","contract_safe":true}),
                "proposal_writing" if related=>json!({"summary":"4 to 2 actions, retained both closures","saved_actions":2}),
                "analysis"=>json!({"analysis":"cut verbosity","criterion":"preserve lead facts"}),
                "test_creation"=>json!({"rubric":"check lead facts","failure_condition":"hallucinated outreach"}),
                "model_swapping"=>json!({"model_index":0,"reason":"smaller model"}),
                "prompt_engineering"=>json!({"system_prompt":"Use verified facts only.","rationale":"concise"}),
                "evaluation"=>json!({"accept":true,"reason":"checks passed"}),
                "proposal_writing"=>json!({"summary":"Use flash for review.",
                  "workflow_structure":{"functions":["ReadLead"]},
                  "ontology_change":{"kind":"property","name":"intent","object_type":"Lead","value_type":"string","rationale":"Distinguish requests from noise."}
                }),
                _=>panic!("unexpected role"),
            };
            if input["role"] == "analysis" && let Some(dataset) = change_after_analysis {
                add_specialist_case(&writer, dataset,
                    json!({"name":"new-origin","mcp_server_id":Uuid::new_v4()}),
                    json!({"assertions":[{"value":"other-origin"}]})).await;
            }
            if save_checkpoint && input["role"] == "proposal_writing" {
                let StoreBackend::Memory(inner) = &writer.store else {unreachable!()};
                let store = inner.read().await;
                *snapshot.lock().await = Some((store.evolve_fleet_runs.values().next().unwrap().clone(), store.evolve_fleet_artifacts.clone()));
            }
            input["whole_request"] = body;
            log.lock().await.push(input);
            Json(json!({"choices":[{"message":{"content":output.to_string()}}],"usage":{"prompt_tokens":72,"completion_tokens":18,"total_tokens":90}}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let provider_handle = tokio::spawn(async move { axum::serve(listener, llm).await.unwrap() });
    let headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-requester"),
    ];
    let (status,provider)=request_value(app.clone(),json_request_with_headers("POST","/api/providers",json!({
        "name":"deepseek","provider_type":"openai_compatible","default_model":"deepseek-flash","base_url":format!("http://{addr}"),
        "config":{"api_key_env":"MDN_TEST_FLEET_MODEL_KEY","clearance_provider":"specialist-alias"}
    }),&headers)).await;
    assert_eq!(status, StatusCode::OK, "{provider}");
    let model = json!({"provider":"deepseek","name":"deepseek-flash"});
    let mut choices = vec![model.clone()];
    if save_checkpoint {
        choices.push(json!({"provider":"deepseek","name":"excluded-choice"}));
    }
    let (status,run)=request_value(app.clone(),json_request_with_headers("POST","/api/evolve/runs",json!({
        "target":{"mcp_server_id":server.id,"workflow_id":Uuid::new_v4(),"base_revision":3},
        "goal":{"kind":"reduce_cost","text":"Reduce cost"},
        "validation":validation,
        "limits":{"specialist_model":model,"allowed_models":choices,"allowed_prompt_fields":["systemPrompt"],"max_iterations":1,"max_cases":10,"max_spend_usd":5.0},
        "data_classification":if suite {"internal"} else {"confidential"}
    }),&headers)).await;
    if matches!(mode, "suite_other_server" | "suite_invalid") {
        assert_eq!(status, StatusCode::BAD_REQUEST, "{run}");
        let error = run["error"].as_str().unwrap();
        assert!(error.contains("review-lead"), "{error}");
        assert!(
            error.contains(if mode == "suite_other_server" {
                "mcp_server_id"
            } else {
                "classification"
            }),
            "{error}"
        );
        assert!(requests.lock().await.is_empty());
        provider_handle.abort();
        foundry_handle.abort();
        return;
    }
    assert_eq!(status, StatusCode::OK, "{run}");
    let id = run["id"].as_str().unwrap();
    let (status, detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/runs/{id}/execute"),
            json!({}),
            &headers,
        ),
    )
    .await;
    if mode == "suite_checkpoint" {
        assert_eq!(status, StatusCode::OK, "{detail}");
        assert!(detail.to_string().contains("LIMIT_MARKER"));
        // Restore the last durable state before proposal writing. Old scoring
        // records kept the full reason and both copies of each diagnostic.
        let (mut interrupted, artifacts) = checkpoint.lock().await.take().unwrap();
        let checkpoint = interrupted.checkpoint.as_mut().unwrap();
        assert_eq!(checkpoint["phase"], "evaluation_completed");
        let scoring = &mut checkpoint["data"]["best_scoring"];
        scoring["limitations"] = json!(["LIMIT_MARKER"]);
        interrupted.status = "created".into();
        interrupted.execution_lease_id = None;
        interrupted.stop_reason = Some("STOP_MARKER".into());
        for variant in [
            &mut scoring["baseline"],
            &mut interrupted.best_candidate.as_mut().unwrap()["metrics"],
        ] {
            variant["constraint_violations"] =
                json!(["CREATION_MARKER", "GUARD_MARKER", "SYNTHESIS_MARKER"]);
            variant["aggregate_metrics"]["failure_diagnostics"] = json!([{
                "case_id":Uuid::new_v4(),"kind":"foundry_trial","passed":false,"safety_passed":true,
                "message":"ROW_MARKER LIVE_MARKER","judge_feedback":"JUDGE_MARKER",
                "missing_tools":["ordinary-tool"]
            }]);
        }
        let StoreBackend::Memory(inner) = &state.store else {
            unreachable!()
        };
        {
            let mut store = inner.write().await;
            store.evolve_fleet_runs.insert(interrupted.id, interrupted);
            store.evolve_fleet_artifacts = artifacts;
        }
        let (status, detail) = request_value(
            build_router(state.clone()),
            json_request_with_headers(
                "POST",
                &format!("/api/evolve/runs/{id}/execute"),
                json!({}),
                &headers,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{detail}");
        let inputs = requests.lock().await;
        assert_eq!(inputs.len(), 7);
        assert_eq!(inputs[4]["role"], "evaluation");
        assert!(inputs[4].to_string().contains("OUTPUT_FROM_READBACK"));
        assert_eq!(inputs[6]["role"], "proposal_writing");
        assert!(inputs[6].to_string().contains("ordinary-tool"));
        assert!(!json!(*inputs).to_string().contains("_MARKER"));
        let calls = foundry.calls.lock().await;
        assert_eq!(
            calls
                .iter()
                .filter(|(_, args)| args["targetType"] == "Payroll"
                    && args["classification"]
                        == json!({"sensitivity":"RESTRICTED","compartments":["HR"]})
                    && args["provider"] == "specialist-alias")
                .count(),
            3
        );
        provider_handle.abort();
        foundry_handle.abort();
        return;
    }
    if suite {
        let inputs = requests.lock().await;
        let calls = foundry.calls.lock().await;
        let checks: Vec<_> = calls
            .iter()
            .filter(|(tool, _)| tool == "ontology_check_model_clearance")
            .map(|(_, args)| args)
            .collect();
        if matches!(
            mode,
            "suite_readback_label" | "suite_step_label" | "suite_row_type"
        ) {
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "specialist roles sent: {:?}",
                inputs.iter().map(|i| &i["role"]).collect::<Vec<_>>()
            );
            assert_eq!(detail["error"], "specialist model failed Foundry clearance");
            assert_eq!(inputs.len(), 4);
            assert!(!json!(*inputs).to_string().contains("OUTPUT_FROM_READBACK"));
            let denied = checks.last().unwrap();
            assert_eq!(denied["provider"], "specialist-alias");
            if mode == "suite_row_type" {
                assert_eq!(denied["targetType"], "Payroll");
            } else {
                assert_eq!(
                    denied["classification"],
                    json!({"sensitivity":"RESTRICTED","compartments":["HR"]})
                );
            }
        } else if mode == "suite_failed_row" {
            assert_eq!(status, StatusCode::OK, "{detail}");
            let eval = inputs.iter().find(|r| r["role"] == "evaluation").unwrap();
            assert!(
                eval["context"]["candidates"][0]["aggregate_metrics"]["failure_diagnostics"]
                    .as_array()
                    .is_some_and(|rows| !rows.is_empty())
            );
            assert!(detail.to_string().contains("ERROR_FROM_READBACK"));
            assert!(!json!(*inputs).to_string().contains("ERROR_FROM_READBACK"));
            assert!(
                foundry
                    .receipts
                    .lock()
                    .await
                    .values()
                    .any(|r| r.to_string().contains("ERROR_FROM_READBACK"))
            );
            assert!(
                inputs[1]["context"]["case_assertions"]
                    .to_string()
                    .contains("Northwind-23")
            );
        } else if mode == "suite_changed" {
            assert!(status.is_client_error(), "{status}");
            assert!(
                detail["error"].as_str().unwrap().contains("new-origin"),
                "{detail}"
            );
            assert_eq!(inputs.len(), 1);
            assert_eq!(inputs[0]["role"], "analysis");
            assert!(!json!(*inputs).to_string().contains("other-origin"));
        } else if matches!(
            mode,
            "suite_marked_type" | "suite_object" | "suite_inputs_object"
        ) {
            assert_eq!(status, StatusCode::FORBIDDEN, "{status}");
            assert_eq!(detail["error"], "specialist model failed Foundry clearance");
            assert!(inputs.is_empty());
            assert_eq!(checks.len(), 2);
            assert_eq!(checks[0]["targetType"], "CustomerLead");
            assert_eq!(checks[1]["targetType"], "Payroll");
        } else {
            assert_eq!(status, StatusCode::OK, "{detail}");
            assert_eq!(inputs.len(), 6);
            assert!(
                inputs[1]["context"]["case_assertions"]
                    .to_string()
                    .contains("Northwind-23")
            );
            if !matches!(mode, "suite_join" | "suite_expected") {
                assert_eq!(checks[0]["classification"]["sensitivity"], "INTERNAL");
            }
            if mode == "suite_expected_category" {
                assert!(
                    checks
                        .iter()
                        .all(|args| !args.to_string().contains("invoice"))
                );
            }
            let turns: Vec<_> = checks
                .iter()
                .filter(|args| args["provider"] == "specialist-alias")
                .collect();
            let types = if mode == "suite_join" {
                vec!["CustomerLead", "Invoice", "Payroll"]
            } else if mode == "suite_expected" {
                vec!["CustomerLead", "Payroll"]
            } else {
                vec!["CustomerLead"]
            };
            assert_eq!(turns.len(), types.len() * inputs.len());
            for chunk in turns.chunks(types.len()) {
                let mut actual = chunk
                    .iter()
                    .map(|args| args["targetType"].as_str().unwrap())
                    .collect::<Vec<_>>();
                actual.sort_unstable();
                assert_eq!(actual, types);
            }
            for args in turns {
                if matches!(mode, "suite_join" | "suite_expected") {
                    assert_eq!(
                        args["classification"],
                        json!({"sensitivity":"RESTRICTED","compartments":["HR"]})
                    );
                } else {
                    assert_eq!(args["classification"]["sensitivity"], "INTERNAL");
                }
            }
            assert!(checks.iter().any(|args| args["provider"] == "deepseek"));
        }
        provider_handle.abort();
        foundry_handle.abort();
        return;
    }
    if mode == "deny_restricted_batch" {
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(detail["error"], "specialist model failed Foundry clearance");
        let calls = foundry.calls.lock().await;
        let checks: Vec<_> = calls
            .iter()
            .filter(|(tool, _)| tool == "ontology_check_model_clearance")
            .map(|(_, args)| args)
            .collect();
        assert_eq!(checks.len(), 2);
        assert_eq!(checks[0]["classification"]["sensitivity"], "CONFIDENTIAL");
        assert_eq!(checks[1]["targetType"], "CustomerLead");
        assert_eq!(
            checks[1]["classification"],
            json!({"sensitivity":"RESTRICTED","compartments":["HR"]})
        );
        let inputs = requests.lock().await;
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0]["role"], "analysis");
        provider_handle.abort();
        foundry_handle.abort();
        return;
    }
    assert_eq!(status, StatusCode::OK, "{detail}");
    let inputs = requests.lock().await;
    assert_eq!(inputs.len(), 6);
    let turns: Vec<_> = detail["artifacts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|a| a["artifact_kind"] == "specialist_model_turn")
        .collect();
    assert_eq!(turns.len(), 6);
    for (index, turn) in turns.iter().enumerate() {
        let payload = &turn["payload"];
        assert_eq!(payload["role"], inputs[index]["role"]);
        assert_eq!(payload["usage"]["total_tokens"], 90);
        assert!(payload["usage"]["estimated_cost_usd"].as_f64().unwrap() > 0.0);
        assert_eq!(payload["upstream_digests"].as_array().unwrap().len(), index);
        if index > 0 {
            let prev = turns[index - 1];
            let role = prev["payload"]["role"].as_str().unwrap();
            assert_eq!(inputs[index]["upstream"][role]["digest"], prev["digest"]);
            assert_eq!(
                inputs[index]["upstream"][role]["result"],
                prev["payload"]["result"]
            );
        }
    }
    assert_eq!(detail["run"]["status"], "proposal_ready");
    assert_eq!(
        detail["run"]["evidence_summary"]["specialist_recommendation"]["summary"],
        "Use flash for review."
    );
    assert!(detail["run"]["total_tokens"].as_i64().unwrap() >= 540);
    assert!(foundry.calls.lock().await.iter().any(|(tool, args)| {
        tool.contains("trial_workflow_step")
            && args.pointer("/variants/0") == Some(&json!({"name": "baseline"}))
            && args.pointer("/variants/1/name") == Some(&json!("specialist-1"))
            && args.pointer("/variants/1/llm/systemPrompt")
                == Some(&json!("Use verified facts only."))
    }));
    let url = format!("/api/evolve/runs/{id}/recommendations");
    let (status, preview) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("{url}/preview-structure"),
            json!({}),
            &headers,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{preview}");
    assert_eq!(preview["result"]["validation"]["mode"], "static");
    assert!(preview["result"].get("candidateBody").is_none());
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("{url}/inspect-adoption"),
            json!({}),
            &headers,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("{url}/preview-structure"),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "other-admin"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let source = state
        .get_session(serde_json::from_value(run["session_id"].clone()).unwrap())
        .await
        .unwrap();
    let dest = state
        .create_session_with_scope(
            CreateSession {
                agent_id: source.agent_id,
                environment_id: None,
                title: "Ontology review".into(),
                message: None,
            },
            Some("ontology_editing".into()),
            Some(server.id),
            Some("MDNCompany".into()),
            crate::types::session::SessionOrigin::direct(Some("alice-requester".into())),
        )
        .await
        .unwrap();
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("{url}/handoff-ontology"),
            json!({"session_id":source.id}),
            &headers,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let prepare_url = format!("{url}/prepare-ontology");
    for (body, expected) in [
        (json!({}), StatusCode::BAD_REQUEST),
        (json!({"session_id":source.id}), StatusCode::FORBIDDEN),
        (json!({"session_id":dest.id}), StatusCode::CONFLICT),
    ] {
        let (status, response) = request_value(
            app.clone(),
            json_request_with_headers("POST", &prepare_url, body, &headers),
        )
        .await;
        assert_eq!(status, expected, "{response}");
    }
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &prepare_url,
            json!({"session_id":dest.id,"change":{"name":"other"}}),
            &headers,
        ),
    )
    .await;
    assert!(status.is_client_error());
    for _ in 0..2 {
        let (status, handoff) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("{url}/handoff-ontology"),
                json!({"session_id":dest.id}),
                &headers,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{handoff}");
        assert_eq!(handoff["result"]["status"], "submitted");
        assert_eq!(handoff["result"]["impact"]["status"], "analyzed");
    }
    assert!(
        !foundry
            .calls
            .lock()
            .await
            .iter()
            .any(|(tool, _)| tool == "ontology_prepare_evolve_ontology_branch")
    );
    for mode in ["wrong_branch", "wrong_requester", "normal", "normal"] {
        *foundry.trial_mode.lock().await = mode.to_owned();
        let (status, response) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &prepare_url,
                json!({"session_id":dest.id}),
                &headers,
            ),
        )
        .await;
        if mode != "normal" {
            assert_eq!(status, StatusCode::BAD_GATEWAY, "{response}");
            assert!(
                !state
                    .list_events(dest.id)
                    .await
                    .unwrap()
                    .iter()
                    .any(|event| event.event_type == "evolve_fleet.ontology_branch_prepared")
            );
        } else {
            assert_eq!(status, StatusCode::OK, "{response}");
            let result = &response["result"];
            assert_eq!(result["runId"], id);
            assert_eq!(
                result["trialReceiptId"],
                detail["run"]["foundry_receipt_id"]
            );
            assert_eq!(
                result["change"],
                detail["run"]["evidence_summary"]["specialist_recommendation"]["ontology_change"]
            );
            assert_eq!(result["requestedBy"], detail["run"]["created_by"]);
            assert_eq!(result["requiresIndependentApproval"], true);
            assert_eq!(result["status"], "submitted");
        }
    }
    assert_eq!(
        state
            .list_events(dest.id)
            .await
            .unwrap()
            .iter()
            .filter(|event| event.event_type == "evolve_fleet.ontology_branch_prepared")
            .count(),
        1
    );
    let messages: Vec<_> = state
        .list_events(dest.id)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.event_type == "user.message")
        .collect();
    assert_eq!(messages.len(), 1);
    assert!(
        messages[0].payload["message"]
            .as_str()
            .unwrap()
            .contains("intent")
    );

    assert_eq!(
        state
            .get_session(dest.id)
            .await
            .unwrap()
            .acts_for
            .as_deref(),
        Some("alice-requester")
    );
    let other = state
        .create_session_with_scope(
            CreateSession {
                agent_id: source.agent_id,
                environment_id: None,
                title: "Another review".into(),
                message: None,
            },
            Some("ontology_editing".into()),
            Some(server.id),
            Some("MDNCompany".into()),
            crate::types::session::SessionOrigin::direct(Some("other-admin".into())),
        )
        .await
        .unwrap();
    // Preparation needs the prior handoff. Even this request by a different
    // administrator supplies no instruction to the session.
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &prepare_url,
            json!({"session_id":other.id}),
            &headers,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], "requires a matching ontology handoff first");
    assert_eq!(
        state
            .get_session(other.id)
            .await
            .unwrap()
            .acts_for
            .as_deref(),
        Some("other-admin")
    );
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("{url}/handoff-ontology"),
            json!({"session_id":other.id}),
            &headers,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        state
            .get_session(other.id)
            .await
            .unwrap()
            .acts_for
            .is_none()
    );
    let events = state.list_events(other.id).await.unwrap();
    let index = events
        .iter()
        .position(|e| e.event_type == "session.acts_for_cleared")
        .unwrap();
    assert!(
        index
            < events
                .iter()
                .position(|e| e.event_type == "user.message")
                .unwrap()
    );
    assert_eq!(
        events[index].payload["route"],
        "/api/evolve/runs/{id}/recommendations/handoff-ontology"
    );
    assert!(
        state
            .list_audit_logs(Some(other.id))
            .await
            .unwrap()
            .iter()
            .any(|a| a.action == "session.acts_for_cleared" && a.details == events[index].payload)
    );
    if matches!(&state.store, StoreBackend::Postgres(_)) {
        provider_handle.abort();
        foundry_handle.abort();
        return;
    }

    // Reuse this scoped provider through the process controller. A fresh
    // lease drives all six model turns over a deterministic Action graph.
    drop(inputs);
    requests.lock().await.clear();
    let workflow = Uuid::new_v4();
    let spec = json!({
        "target":{"mcp_server_id":server.id,"workflow_id":workflow,"base_revision":3},
        "goal":{"kind":"reduce_cost","text":"Remove duplicate work"},
        "validation":{"kind":"representative_cases","count":2},
        "limits":{"specialist_model":model,"allowed_models":[model],"max_iterations":1,"max_cases":2,"max_spend_usd":5.0},
        "data_classification":"confidential"
    });
    let (status, run) = request_value(
        app.clone(),
        json_request_with_headers("POST", "/api/evolve/runs", spec.clone(), &headers),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    let cases = ["train", "holdout"].map(|split| {
        json!({"name":split,"split":split,
        "object":{"type":"Lead","id":format!("sensitive-{split}")},"revision":1,
        "assertions":[{"property":"checked","equals":true}]})
    });
    let payload = json!({"mcp_server_id":server.id,"ontology":"MDNCompany","workflow_id":workflow,
        "base_revision":3,"expected_generation":"2","fleet_run_id":run["id"],"cases":cases});
    let url = "/api/evolve/process/trial";
    for (field, value) in [
        (
            "validation",
            json!({"kind":"representative_cases","object_set":Uuid::new_v4(),"count":2}),
        ),
        (
            "target",
            json!({"mcp_server_id":server.id,"workflow_id":workflow,"base_revision":3,"step_id":"Check"}),
        ),
        (
            "constraints",
            json!({"max_latency_ms":1.0,"max_quality_regression":0.0}),
        ),
        ("goal", json!({"kind":"reduce_latency"})),
    ] {
        let mut unsupported = spec.clone();
        unsupported[field] = value;
        let (status, restricted) = request_value(
            app.clone(),
            json_request_with_headers("POST", "/api/evolve/runs", unsupported, &headers),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{restricted}");
        let id: Uuid = serde_json::from_value(restricted["id"].clone()).unwrap();
        let mut attempt = payload.clone();
        attempt["fleet_run_id"] = json!(id);
        let (status, error) = request_value(
            app.clone(),
            json_request_with_headers("POST", url, attempt, &headers),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}: {error}");
        let unchanged = state.get_evolve_fleet_run(id).await.unwrap();
        assert_eq!(unchanged.status, "created");
        assert!(unchanged.execution_lease_id.is_none());
        assert!(requests.lock().await.is_empty());
        assert!(
            !foundry
                .calls
                .lock()
                .await
                .iter()
                .any(|(tool, _)| tool == "ontology_trial_workflow_graph")
        );
    }
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            url,
            payload.clone(),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "bob-approver"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(requests.lock().await.is_empty());
    let (status, reply) = request_value(
        app.clone(),
        json_request_with_headers("POST", url, payload, &headers),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["status"], "replay_only");
    assert_eq!(reply["goalMet"], true);
    assert_eq!(reply["proposal"]["variant"], "reduceRepeat0");
    assert_eq!(reply["usage"]["totalTokens"], 540);
    let model_inputs = requests.lock().await;
    assert_eq!(model_inputs.len(), 6);
    for (index, msg) in model_inputs.iter().enumerate() {
        assert_eq!(msg["upstream"].as_object().unwrap().len(), index);
        assert!(!msg.to_string().contains("sensitive-"));
    }
    assert_eq!(
        model_inputs[4]["context"]["metrics"]["reduceRepeat0"]["holdout"]["passed"],
        1
    );
    assert!(
        foundry
            .calls
            .lock()
            .await
            .iter()
            .all(|(tool, _)| tool != "ontology_promote_workflow_graph")
    );
    drop(model_inputs);
    requests.lock().await.clear();
    *foundry.trial_mode.lock().await = "related_denied".into();
    foundry.calls.lock().await.clear();
    let mut spec = spec;
    spec["goal"]["text"] = json!("sensitive-text");
    spec["validation"]["count"] = json!(4);
    spec["limits"]["max_cases"] = json!(4);
    let (status, run) = request_value(
        app.clone(),
        json_request_with_headers("POST", "/api/evolve/runs", spec.clone(), &headers),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    let related_cases = ["train","holdout","train-counterexample","holdout-counterexample"].map(|name| {
        json!({"name":format!("sensitive-{name}"),"split":if name.starts_with("holdout") {"holdout"} else {"train"},
        "object":{"type":"Lead","id":format!("sensitive-{name}")},"revision":1,
        "assertions":[{"property":"checked","equals":true}],
        "relatedAssertion":{"type":"Dependency","idPrefix":"sensitive-prefix-","maxIdLength":80,
            "property":"status","expected":name.ends_with("-counterexample").then_some("resolved")}})
    });
    let mut payload = json!({"mcp_server_id":server.id,"ontology":"MDNCompany","workflow_id":workflow,
        "base_revision":3,"expected_generation":"2","fleet_run_id":run["id"],"cases":related_cases,
        "guard_candidates":[{"step":"Check","property":"kind","equals":"sensitive-core"}],
        "related_counterexample_count":1,"related_guard_candidates":[{"step":"Check","skipIfUnrelated":{
            "property":"kind","values":["sensitive-non-core"],"relatedType":"Dependency",
            "idPrefix":"sensitive-prefix-","maxIdLength":80}}]});
    let (status, denied) = request_value(
        app.clone(),
        json_request_with_headers("POST", url, payload.clone(), &headers),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert!(requests.lock().await.is_empty());
    {
        let mut calls = foundry.calls.lock().await;
        let scopes = calls
            .iter()
            .filter(|(tool, _)| tool == "ontology_check_model_clearance")
            .filter_map(|(_, args)| args["targetType"].as_str())
            .collect::<Vec<_>>();
        assert!(scopes.ends_with(&["Lead", "Dependency"]), "{scopes:?}");
        assert!(
            !calls
                .iter()
                .any(|(tool, _)| tool == "ontology_trial_workflow_graph")
        );
        calls.clear();
    }
    *foundry.trial_mode.lock().await = "related".into();
    let (status, run) = request_value(
        app.clone(),
        json_request_with_headers("POST", "/api/evolve/runs", spec, &headers),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{run}");
    payload["fleet_run_id"] = run["id"].clone();
    let (status, reply) = request_value(
        app.clone(),
        json_request_with_headers("POST", url, payload, &headers),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["proposal"]["variant"], "related0");
    assert_eq!(reply["savedActions"], 2);
    assert_eq!(reply["relatedEvidence"]["retainedTrain"], 1);
    assert_eq!(reply["relatedEvidence"]["retainedHoldout"], 1);
    {
        let calls = foundry.calls.lock().await;
        let scopes = calls
            .iter()
            .filter(|(tool, _)| tool == "ontology_check_model_clearance")
            .filter_map(|(_, args)| args["targetType"].as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            scopes
                .windows(2)
                .filter(|pair| *pair == ["Lead", "Dependency"])
                .count(),
            6
        );
    }
    let inputs = requests.lock().await;
    assert_eq!(inputs.len(), 6);
    for (index, input) in inputs.iter().enumerate() {
        assert_eq!(input["upstream"].as_object().unwrap().len(), index);
        assert!(!input.to_string().contains("sensitive-"));
        assert_eq!(input["context"]["options"].as_array().unwrap().len(), 2);
        assert_eq!(input["context"]["metrics"].is_null(), index < 4);
    }
    assert_eq!(inputs[3]["context"]["selected_index"], 1);
    assert_eq!(
        inputs[4]["upstream"]["prompt_engineering"]["result"]["contract_safe"],
        true
    );
    assert_eq!(inputs[5]["context"]["related_evidence"]["verified"], true);
    assert_eq!(inputs[5]["context"]["eligible_for_human_review"], true);
    assert!(
        foundry
            .calls
            .lock()
            .await
            .iter()
            .all(|(tool, _)| tool != "ontology_promote_workflow_graph")
    );
    foundry_handle.abort();
    provider_handle.abort();
}

#[test]
fn evolve_fleet_normalizes_case_identity_and_rejects_ambiguous_fixtures() {
    use crate::evolve_fleet::register_trial_fixture;
    let mut ids = std::collections::BTreeMap::new();
    let id = Uuid::new_v4();
    let (_, name, wire) = register_trial_fixture(
        &mut ids,
        id,
        json!({"name":"  A  ", "inputs":{"name":" customer value "}}),
    )
    .unwrap();
    assert_eq!(name, "A");
    assert_eq!(wire["name"], "A");
    assert_eq!(wire["inputs"]["name"], " customer value ");
    for (bad_id, bad_name) in [
        (Uuid::new_v4(), "A"),
        (Uuid::new_v4(), "  "),
        (id, "B"),
        (Uuid::nil(), "C"),
    ] {
        assert!(register_trial_fixture(&mut ids, bad_id, json!({"name":bad_name})).is_err());
    }
    assert_eq!(ids.len(), 1);
    assert_eq!(ids["A"], id);
}

#[tokio::test]
async fn evolve_fleet_operator_grant_is_bound_to_verified_owner_team_and_resource() {
    const GRANT: &str = "MDN_AGENTS_EVOLVE_OPERATOR_GRANT";
    const PREVIEW: &str = "/api/evolve/runs/preview-brief";
    const RUNS: &str = "/api/evolve/runs";
    const OWNER: &str = "workbench-owner";
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _dev = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _admin = EnvVarGuard::remove("MDN_AGENTS_DEV_ADMIN_TOKEN");
    let _ingress = EnvVarGuard::remove("MDN_AGENTS_TRUSTED_INGRESS_TOKEN");
    let _config = EnvVarGuard::remove(GRANT);
    let (addr, foundry, handle) = spawn_mock_evolve_foundry(3, true, "normal").await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team, server) = create_evolve_test_team_and_mcp(app.clone(), addr).await;
    let (other_team, other_server) = create_evolve_test_team_and_mcp(app.clone(), addr).await;
    for (subject, scope) in [
        (OWNER, &team),
        ("other-operator", &team),
        ("viewer-1", &other_team),
    ] {
        state
            .create_membership(
                scope.organization_id,
                CreateMembership {
                    user_id: subject.into(),
                    team_id: Some(scope.id),
                    project_id: None,
                    role: "operator".into(),
                },
            )
            .await
            .unwrap();
    }
    let approved = state
        .create_eval_dataset(CreateEvalDataset {
            name: "approved".into(),
            description: Some("private details".into()),
        })
        .await
        .unwrap();
    let other = state
        .create_eval_dataset(CreateEvalDataset {
            name: "other".into(),
            description: None,
        })
        .await
        .unwrap();
    let input = json!({
        "team_id":team.id,
        "target":{"mcp_server_id":server.id, "target_ontology":"MDNCompany",
                  "workflow_id":"OutreachFollowUpProposalWorkflow", "base_revision":3},
        "goal":{"kind":"reduce_cost","text":"Reduce workflow cost"},
        "validation":{"kind":"representative_cases","object_set":Uuid::new_v4(),"count":3},
        "limits":{"allowed_models":[{"provider":"deepseek","name":"deepseek-flash"}],
            "allowed_prompt_fields":["systemPrompt","goal"],"max_iterations":2,"max_cases":10,"max_spend_usd":5.0}
    });
    let grant = json!({
        "subject":OWNER,"tenant_id":state.tenant_id,"team_id":team.id,"mcp_server_id":server.id,
        "ontology":"MDNCompany","actions":["catalog","preview","create","execute","resume","cancel"],
        "dataset_ids":[approved.id]
    });
    {
        let _cfg = EnvVarGuard::set(GRANT, &grant.to_string());
        let (st, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                PREVIEW,
                input.clone(),
                &[
                    ("x-mdn-agents-roles", "operator"),
                    ("x-mdn-agents-subject", OWNER),
                ],
            ),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "dev headers must not activate a grant"
        );
    }
    // Administrative privileges do not depend on this optional configuration.
    let admin_run: EvolveFleetRun = {
        let _cfg = EnvVarGuard::set(GRANT, "invalid");
        request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                RUNS,
                input.clone(),
                &[
                    ("x-mdn-agents-roles", "admin"),
                    ("x-mdn-agents-subject", "admin-requester"),
                ],
            ),
        )
        .await
    };
    let _secure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "true");
    let key = "synthetic-loopback-ingress-token-for-evolve-tests";
    let _token = EnvVarGuard::set("MDN_AGENTS_TRUSTED_INGRESS_TOKEN", key);
    let bearer = format!("Bearer {key}");
    let call = |method: &str, uri: &str, body: Value, subject: &str| {
        request_value(
            app.clone(),
            json_request_with_headers(
                method,
                uri,
                body,
                &[
                    ("authorization", bearer.as_str()),
                    ("x-mdn-agents-subject", subject),
                ],
            ),
        )
    };
    let preview = || call("POST", PREVIEW, input.clone(), OWNER);
    assert_eq!(preview().await.0, StatusCode::FORBIDDEN);
    {
        let _bad = EnvVarGuard::set(GRANT, "invalid");
        assert_eq!(preview().await.0, StatusCode::FORBIDDEN);
    }
    for (field, value) in [
        ("actions", json!(["create"])),
        ("actions", json!(["preview", "approve"])),
        ("subject", json!("other-operator")),
        ("tenant_id", json!(Uuid::new_v4())),
        ("team_id", json!(other_team.id)),
        ("mcp_server_id", json!(other_server.id)),
        ("ontology", json!("OtherOntology")),
        ("unknown", json!(true)),
    ] {
        let mut invalid = grant.clone();
        invalid[field] = value;
        let _bad = EnvVarGuard::set(GRANT, &invalid.to_string());
        assert_eq!(preview().await.0, StatusCode::FORBIDDEN, "{field}");
    }
    let _allowed = EnvVarGuard::set(GRANT, &grant.to_string());
    let (st, body) = preview().await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert!(
        foundry.calls.lock().await.is_empty(),
        "preview must be local"
    );
    assert_eq!(
        call("POST", PREVIEW, input.clone(), "other-operator")
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    {
        let mut viewer = grant.clone();
        viewer["subject"] = json!("viewer-1");
        let _viewer = EnvVarGuard::set(GRANT, &viewer.to_string());
        assert_eq!(
            call("POST", PREVIEW, input.clone(), "viewer-1").await.0,
            StatusCode::FORBIDDEN
        );
    }
    let (st, catalog) = call("GET", "/api/evolve/catalog", json!(null), OWNER).await;
    assert_eq!(st, StatusCode::OK, "{catalog}");
    assert_eq!(
        catalog,
        json!({"datasets":[{"id":approved.id,"name":"approved"}],"packs":[]})
    );
    let approval = format!("/api/approvals/{}/approve", Uuid::new_v4());
    assert_eq!(
        call("POST", &approval, json!({}), OWNER).await.0,
        StatusCode::FORBIDDEN
    );
    // A matching caller-supplied ontology cannot replace the connector's actual pin.
    {
        let mut different_pin = grant.clone();
        different_pin["ontology"] = json!("OtherOntology");
        let _mismatch = EnvVarGuard::set(GRANT, &different_pin.to_string());
        let mut altered = input.clone();
        altered["target"]["target_ontology"] = json!("OtherOntology");
        assert_eq!(
            call("POST", PREVIEW, altered, OWNER).await.0,
            StatusCode::FORBIDDEN
        );
    }
    for uri in ["/api/eval/datasets", "/api/workflow-packs/installations"] {
        assert_eq!(
            call("GET", uri, json!(null), OWNER).await.0,
            StatusCode::FORBIDDEN
        );
    }
    for (path, value) in [
        ("/team_id", json!(other_team.id)),
        ("/target/mcp_server_id", json!(other_server.id)),
        ("/target/target_ontology", json!("OtherOntology")),
        ("/target/target_ontology", Value::Null),
        (
            "/validation",
            json!({"kind":"eval_dataset","dataset_id":other.id}),
        ),
    ] {
        let mut altered = input.clone();
        *altered.pointer_mut(path).unwrap() = value;
        assert_eq!(
            call("POST", RUNS, altered, OWNER).await.0,
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }
    for field in ["agent_id", "environment_id"] {
        let mut altered = input.clone();
        altered[field] = json!(Uuid::new_v4());
        assert_eq!(
            call("POST", RUNS, altered, OWNER).await.0,
            StatusCode::FORBIDDEN
        );
    }
    // A same-name legacy fallback may exist after reconfiguration. Reject
    // both missing qualifications before creating any session or run.
    let StoreBackend::Memory(store) = &state.store else {
        unreachable!()
    };
    let original_id = state
        .get_session(admin_run.session_id)
        .await
        .unwrap()
        .agent_id;
    let original = state.get_agent(original_id).await.unwrap();
    let mut non_manager = original.clone();
    non_manager.agent_role = "specialist".into();
    let mut unbound = original.clone();
    unbound.workflow_pack_ids.clear();
    let initial_sessions = state.list_sessions().await.unwrap().len();
    for invalid_agent in [non_manager, unbound] {
        store
            .write()
            .await
            .agents
            .insert(original_id, invalid_agent);
        let (st, body) = call("POST", RUNS, input.clone(), OWNER).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
        assert!(body.to_string().contains("eligible orchestrator"), "{body}");
        assert_eq!(state.list_sessions().await.unwrap().len(), initial_sessions);
        assert_eq!(store.read().await.evolve_fleet_runs.len(), 1);
    }
    store.write().await.agents.insert(original_id, original);
    let (st, created) = call("POST", RUNS, input.clone(), OWNER).await;
    assert_eq!(st, StatusCode::OK, "{created}");
    assert_eq!(created["created_by"], OWNER);
    let run = format!("{RUNS}/{}", created["id"].as_str().unwrap());
    for action in ["execute", "resume", "cancel"] {
        let uri = format!("{RUNS}/{}/{action}", admin_run.id);
        assert_eq!(
            call("POST", &uri, json!({"instructions":"review"}), OWNER)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }
    let resume = |body| call("POST", &format!("{run}/resume"), body, OWNER);
    {
        let mut limited = grant.clone();
        limited["actions"] = json!(["resume"]);
        let _limited = EnvVarGuard::set(GRANT, &limited.to_string());
        assert_eq!(
            resume(json!({"instructions":"review"})).await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call("POST", &format!("{run}/execute"), json!({}), OWNER)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call("POST", &format!("{run}/cancel"), json!({}), OWNER)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call("GET", "/api/evolve/catalog", json!(null), OWNER)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }
    for field in [
        "additional_spend_usd",
        "max_additional_iterations",
        "rebase_base_revision",
    ] {
        let mut body = json!({"instructions":"review","auto_execute":false});
        body[field] = json!(1);
        assert_eq!(resume(body).await.0, StatusCode::FORBIDDEN, "{field}");
    }
    let (st, result) = resume(json!({"instructions":"review","auto_execute":false})).await;
    assert_eq!(st, StatusCode::OK, "{result}");
    assert_eq!(result["run"]["limits"], created["limits"]);
    // Even with remaining budget, a stale authorization cannot supersede
    // the newer resume that just completed.
    let owner = Principal {
        tenant_id: state.tenant_id,
        subject_id: OWNER.into(),
        roles: vec![Role::Operator],
        roles_from_credentials: false,
    };
    let run_id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    let stale = resume_evolve_fleet_run(
        &state,
        &owner,
        run_id,
        created["version"].as_i64().unwrap(),
        serde_json::from_value(json!({"instructions":"stale resume","auto_execute":false}))
            .unwrap(),
    )
    .await
    .unwrap_err();
    assert_eq!(stale.status, StatusCode::CONFLICT);
    assert_eq!(
        json!(state.get_evolve_fleet_run(run_id).await.unwrap()),
        result["run"]
    );
    assert_eq!(
        call(
            "POST",
            &format!("{run}/recommendations/apply"),
            json!({}),
            OWNER
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    // Exercise execute authorization and local validation without starting a trial.
    let (st, body) = call(
        "POST",
        &format!("{run}/execute"),
        json!({"additional_instructions": "x".repeat(4001)}),
        OWNER,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.to_string().contains("additional_instructions"),
        "{body}"
    );
    assert!(foundry.calls.lock().await.is_empty());
    state
        .update_mcp_server_status(team.id, server.id, "disabled")
        .await
        .unwrap();
    assert_eq!(preview().await.0, StatusCode::FORBIDDEN);
    assert_eq!(
        call("POST", &format!("{run}/cancel"), json!({}), OWNER)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    state
        .update_mcp_server_status(team.id, server.id, "active")
        .await
        .unwrap();
    // A separate run exercises the ordinary empty execute body using only
    // the loopback Foundry fixture. The requester cannot approve the result.
    let (st, trial) = call("POST", RUNS, input.clone(), OWNER).await;
    assert_eq!(st, StatusCode::OK, "{trial}");
    let uri = format!("{RUNS}/{}/execute", trial["id"].as_str().unwrap());
    let (st, detail) = call("POST", &uri, json!({}), OWNER).await;
    assert_eq!(st, StatusCode::OK, "{detail}");
    assert_eq!(detail["run"]["status"], "proposal_ready", "{detail}");
    assert_eq!(detail["run"]["created_by"], OWNER);
    assert!(
        foundry
            .calls
            .lock()
            .await
            .iter()
            .any(|(name, _)| name == "ontology_get_trial_workflow_receipt")
    );
    let proposal = &detail["proposal"];
    assert_eq!(proposal["status"], "awaiting_human_approval");
    assert_eq!(proposal["created_by"], OWNER);
    assert_eq!(proposal["viewer_can_approve"], false);
    let approve = format!(
        "/api/fde/proposals/{}/approve",
        proposal["id"].as_str().unwrap()
    );
    assert_eq!(
        call("POST", &approve, json!({}), OWNER).await.0,
        StatusCode::FORBIDDEN
    );
    let (st, decision) = call("POST", &approve, json!({}), "bob-approver").await;
    assert_eq!(st, StatusCode::OK, "{decision}");
    assert_eq!(decision["status"], "approved");
    assert_eq!(decision["approved_by"], "bob-approver");
    assert_eq!(*foundry.published_revision.lock().await, 3);
    // Installation visibility depends on the runtime binding. A staged
    // installation alone must not disclose even the manifest or gate data.
    let now = Utc::now();
    let installation_id = Uuid::new_v4();
    state
        .create_workflow_pack_installation_with_profile_assets(
            WorkflowPackInstallation {
                id: installation_id,
                pack_id: "aip-evolve".into(),
                kind: "WorkflowPack".into(),
                version: "0.1.0".into(),
                manifest_path: "private.yaml".into(),
                manifest: json!({"private":true}),
                validation_report: json!({}),
                status: "staged".into(),
                eval_gate_status: "pending".into(),
                release_gate_status: "pending".into(),
                gate_evidence: json!({"private":true}),
                staged_at: Some(now),
                released_at: None,
                archived_at: None,
                created_at: now,
                updated_at: now,
            },
            &[],
        )
        .await
        .unwrap();
    let catalog = || call("GET", "/api/evolve/catalog", json!(null), OWNER);
    assert_eq!(catalog().await.1["packs"], json!([]));
    let replacement = state
        .create_agent(
            serde_json::from_value(json!({
                "name":"replacement-orchestrator", "agent_role":"manager", "provider":"deepseek",
                "model":"deepseek-flash", "team_id":team.id, "mcp_server_ids":[server.id],
                "workflow_pack_ids":["aip-evolve"]
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let agent_id = replacement.id;
    assert_ne!(agent_id, original_id);
    state
        .create_workflow_pack_bindings(vec![WorkflowPackBinding {
            id: Uuid::new_v4(),
            installation_id,
            pack_id: "aip-evolve".into(),
            pack_version: "0.1.0".into(),
            binding_type: "agent".into(),
            binding_key: "orchestrator".into(),
            source_path: None,
            target_kind: "agent_version".into(),
            target_id: None,
            status: "staged".into(),
            materialized_payload: json!({"agent_id":agent_id}),
            created_at: now,
            updated_at: now,
        }])
        .await
        .unwrap();
    assert_eq!(
        catalog().await.1["packs"],
        json!([{"pack_id":"aip-evolve","status":"staged"}])
    );
    // The new binding cannot execute the old session. Its owner can still
    // stop it, subject to the original tenant, team, MCP and session scope.
    assert_eq!(
        call("POST", &format!("{run}/execute"), json!({}), OWNER)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        resume(json!({"instructions":"review","auto_execute":false}))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(
            "POST",
            &format!("{run}/cancel"),
            json!({}),
            "other-operator"
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    let (st, cancelled) = call("POST", &format!("{run}/cancel"), json!({}), OWNER).await;
    assert_eq!(st, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["status"], "cancelled");
    drop(_allowed);
    assert_eq!(preview().await.0, StatusCode::FORBIDDEN);
    handle.abort();
}

#[tokio::test]
async fn evolve_fleet_operator_grant_disconnect_finishes_one_routed_execution() {
    use tokio::time::{Duration, sleep, timeout};
    const OWNER: &str = "workbench-owner";
    const RUNS: &str = "/api/evolve/runs";
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _dev = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _admin = EnvVarGuard::remove("MDN_AGENTS_DEV_ADMIN_TOKEN");
    let _ingress = EnvVarGuard::remove("MDN_AGENTS_TRUSTED_INGRESS_TOKEN");
    let (addr, foundry, handle) = spawn_mock_evolve_foundry(3, true, "normal").await;
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let (team, server) = create_evolve_test_team_and_mcp(build_router(state.clone()), addr).await;
    state
        .create_membership(
            team.organization_id,
            CreateMembership {
                user_id: OWNER.into(),
                team_id: Some(team.id),
                project_id: None,
                role: "operator".into(),
            },
        )
        .await
        .unwrap();

    // The router's default tenant cannot see the run. A task that loses its
    // request-local tenant cannot claim or finish the lease.
    let mut routed = state.clone();
    routed.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    routed.tenant_id = Uuid::new_v4();
    let _secure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _trust = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "1");
    let _tenant = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID", "1");
    let key = "synthetic-loopback-ingress-token-for-evolve-tests";
    let _token = EnvVarGuard::set("MDN_AGENTS_TRUSTED_INGRESS_TOKEN", key);
    let _grant = EnvVarGuard::set("MDN_AGENTS_EVOLVE_OPERATOR_GRANT", &json!({
        "subject":OWNER, "tenant_id":state.tenant_id, "team_id":team.id, "mcp_server_id":server.id,
        "ontology":"MDNCompany", "actions":["create","execute","resume"]
    }).to_string());
    let app = build_router(routed.clone());
    let post = |uri: &str, body: Value| {
        request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                uri,
                body,
                &[
                    ("authorization", &format!("Bearer {key}")),
                    ("x-mdn-agents-subject", OWNER),
                    ("x-mdn-agents-tenant-id", &state.tenant_id.to_string()),
                ],
            ),
        )
    };
    for (action, body) in [
        ("execute", json!({})),
        (
            "resume",
            json!({"instructions":"Resume once with the same limits"}),
        ),
    ] {
        let (status, created) = post(RUNS, json!({
            "target":{"mcp_server_id":server.id, "target_ontology":"MDNCompany",
                "workflow_id":"OutreachFollowUpProposalWorkflow", "base_revision":3},
            "goal":{"kind":"reduce_cost","text":"Reduce workflow cost"},
            "validation":{"kind":"representative_cases","object_set":Uuid::new_v4(),"count":3},
            "limits":{"allowed_models":[{"provider":"deepseek","name":"deepseek-flash"}],
                "allowed_prompt_fields":["systemPrompt","goal"],"max_iterations":1,"max_cases":10,"max_spend_usd":5.0}
        })).await;
        assert_eq!(status, StatusCode::OK, "{created}");
        let id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
        assert!(routed.get_evolve_fleet_run(id).await.is_err());

        // The mock records the tool call before reading the published revision.
        // Hold that read until the HTTP future is gone. No wall-clock race.
        let blocked = foundry.published_revision.lock().await;
        foundry.calls.lock().await.clear();
        let mut request = tokio::spawn(post(&format!("{RUNS}/{id}/{action}"), body));
        tokio::select! {
            result = &mut request => panic!("request finished before the held MCP read: {result:?}"),
            result = timeout(Duration::from_secs(10), async {
                while !foundry.calls.lock().await.iter().any(|(name, _)| name == "ontology_inspect_workflow_revisions") {
                    sleep(Duration::from_millis(5)).await;
                }
            }) => result.expect("executor reached the blocked MCP read"),
        }
        let running = state.get_evolve_fleet_run(id).await.unwrap();
        assert_eq!(running.status, "running");
        assert!(running.execution_lease_id.is_some());
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        let (st, duplicate) = post(&format!("{RUNS}/{id}/execute"), json!({})).await;
        assert_eq!(st, StatusCode::CONFLICT, "{duplicate}");
        assert!(
            duplicate.to_string().contains("run_already_running"),
            "{duplicate}"
        );
        drop(blocked);

        let finished = timeout(Duration::from_secs(15), async {
            loop {
                let run = state.get_evolve_fleet_run(id).await.unwrap();
                if run.status != "running" {
                    break run;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("disconnected execution should finish lease cleanup");
        assert_eq!(finished.id, id);
        assert_eq!(finished.tenant_id, state.tenant_id);
        assert_eq!(
            finished.status, "proposal_ready",
            "{:?}",
            finished.stop_reason
        );
        assert!(finished.execution_lease_id.is_none());
        assert_eq!(finished.current_iteration, 1);
        // Dispatch a resume authorized against the earlier in-flight run.
        // Its last iteration has since finished and produced a pending proposal.
        let owner = Principal {
            tenant_id: state.tenant_id,
            subject_id: OWNER.into(),
            roles: vec![Role::Operator],
            roles_from_credentials: false,
        };
        let proposal_id = finished.fde_proposal_id.unwrap();
        let pending = state.get_fde_proposal(proposal_id).await.unwrap();
        assert_eq!(pending.status, "awaiting_human_approval");
        assert!(running.current_iteration < running.limits.max_iterations);
        assert_eq!(finished.current_iteration, finished.limits.max_iterations);
        for version in [running.version, finished.version] {
            let rejected = resume_evolve_fleet_run(
                &state,
                &owner,
                id,
                version,
                serde_json::from_value(
                    json!({"instructions":"no extra budget","auto_execute":false}),
                )
                .unwrap(),
            )
            .await
            .unwrap_err();
            assert_eq!(rejected.status, StatusCode::FORBIDDEN);
            assert_eq!(
                json!(state.get_evolve_fleet_run(id).await.unwrap()),
                json!(finished)
            );
            assert_eq!(
                json!(state.get_fde_proposal(proposal_id).await.unwrap()),
                json!(pending)
            );
        }
        assert_eq!(
            foundry
                .calls
                .lock()
                .await
                .iter()
                .filter(|(name, _)| name == "ontology_trial_workflow_step")
                .count(),
            1
        );
    }
    handle.abort();
}
