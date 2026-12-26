use super::*;
use axum::http::HeaderMap as AxumHeaderMap;
use axum::response::IntoResponse;
use axum::routing::post;
use sqlx::postgres::PgPoolOptions;

const MOCK_INTAKE_RELEASE: &str =
    "1111111111111111111111111111111111111111111111111111111111111111";

#[derive(Clone)]
struct MockIntakeFoundryState {
    release_digest: Arc<tokio::sync::Mutex<String>>,
    base_revision: Arc<tokio::sync::Mutex<i64>>,
    expected_generation: Arc<tokio::sync::Mutex<String>>,
    baseline_generation: Arc<tokio::sync::Mutex<Option<String>>>,
    baseline_steps: Arc<tokio::sync::Mutex<Vec<Value>>>,
    cognitive_proposal: Arc<tokio::sync::Mutex<Option<Value>>>,
    current_runs: Arc<tokio::sync::Mutex<Vec<Value>>>,
    previous_runs: Arc<tokio::sync::Mutex<Vec<Value>>>,
    promotion: Arc<tokio::sync::Mutex<Value>>,
    trial_behavior: Arc<tokio::sync::Mutex<String>>,
    clearance_allowed: Arc<std::sync::atomic::AtomicBool>,
    calls: Arc<tokio::sync::Mutex<Vec<(String, Value)>>>,
    graph_receipts: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    mixed_receipts: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
}

impl MockIntakeFoundryState {
    fn new_intake_triage() -> Self {
        let initial_steps = vec![
            json!({
                "name": "NormalizeIntake",
                "action": "NormalizeIntake",
                "input": {"intake": {"object": true}}
            }),
            json!({
                "name": "NormalizeIntakeDup",
                "action": "NormalizeIntake",
                "input": {"intake": {"object": true}}
            }),
            json!({
                "name": "AssignTriageQueue",
                "action": "AssignTriageQueue",
                "input": {"intake": {"object": true}}
            }),
        ];
        let initial_runs = vec![
            json!({
                "runId": Uuid::new_v4(),
                "workflowRevision": 1,
                "publicationGeneration": "1",
                "state": "completed",
                "accepted": false,
                "attempts": 2,
                "latencyMs": 48.0,
                "steps": [{"position": 0, "state": "completed"}]
            }),
            json!({
                "runId": Uuid::new_v4(),
                "workflowRevision": 1,
                "publicationGeneration": "1",
                "state": "failed",
                "accepted": null,
                "attempts": 1,
                "latencyMs": 62.0,
                "steps": [{"position": 2, "state": "failed"}]
            }),
        ];
        Self {
            release_digest: Arc::new(tokio::sync::Mutex::new(MOCK_INTAKE_RELEASE.to_string())),
            base_revision: Arc::new(tokio::sync::Mutex::new(1)),
            expected_generation: Arc::new(tokio::sync::Mutex::new("1".to_string())),
            baseline_generation: Arc::new(tokio::sync::Mutex::new(None)),
            baseline_steps: Arc::new(tokio::sync::Mutex::new(initial_steps)),
            cognitive_proposal: Arc::new(tokio::sync::Mutex::new(None)),
            current_runs: Arc::new(tokio::sync::Mutex::new(initial_runs)),
            previous_runs: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            promotion: Arc::new(tokio::sync::Mutex::new(Value::Null)),
            trial_behavior: Arc::new(tokio::sync::Mutex::new("normal".to_string())),
            clearance_allowed: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            calls: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            graph_receipts: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            mixed_receipts: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        }
    }
}

async fn mock_intake_foundry_mcp_handler(
    State(mock): State<MockIntakeFoundryState>,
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
                    "serverInfo": { "name": "mdn-foundry-intake-mock", "version": "0.20.0" }
                }
            }))
            .into_response();
            resp.headers_mut().insert(
                "mcp-session-id",
                axum::http::HeaderValue::from_static("foundry-intake-mock-sess"),
            );
            resp
        }
        "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
        "tools/call" => {
            let tool = body
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let args = body
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or(json!({}));
            mock.calls.lock().await.push((tool.clone(), args.clone()));

            let payload = match tool.as_str() {
                "ontology_inbound_listener_deliveries" => json!({
                    "next_cursor": "intake-cur-3",
                    "deliveries": [
                        {
                            "event_id": "intake-evt-1",
                            "event_type": "intake.submitted",
                            "object_type": "IntakeRequest",
                            "object_id": "intake-live-101",
                            "cursor": "intake-cur-1",
                            "priority": 85,
                            "changed_fields": ["triageState"],
                            "before": {"triageState": "none"},
                            "after": {"triageState": "ingested"}
                        },
                        {
                            "event_id": "intake-evt-1",
                            "event_type": "intake.submitted",
                            "object_type": "IntakeRequest",
                            "object_id": "intake-live-101",
                            "cursor": "intake-cur-2",
                            "priority": 85,
                            "changed_fields": ["triageState"],
                            "before": {"triageState": "none"},
                            "after": {"triageState": "ingested"}
                        },
                        {
                            "event_id": "intake-evt-low",
                            "event_type": "intake.heartbeat",
                            "object_type": "IntakeRequest",
                            "object_id": "intake-noise-1",
                            "cursor": "intake-cur-3",
                            "priority": 10,
                            "changed_fields": ["seenAt"],
                            "before": {"seenAt": 1},
                            "after": {"seenAt": 2}
                        }
                    ]
                }),
                "ontology_inspect_workflow_evidence" => {
                    let release = mock.release_digest.lock().await.clone();
                    let base_rev = *mock.base_revision.lock().await;
                    let exp_gen = mock.expected_generation.lock().await.clone();
                    let base_gen = mock.baseline_generation.lock().await.clone();
                    let steps = mock.baseline_steps.lock().await.clone();
                    let proposal = mock.cognitive_proposal.lock().await.clone();
                    let runs = mock.current_runs.lock().await.clone();
                    let prev_runs = mock.previous_runs.lock().await.clone();
                    let promotion = mock.promotion.lock().await.clone();
                    let mut wf_body = json!({ "steps": steps });
                    if let Some(p) = proposal {
                        wf_body["proposal"] = p;
                    }
                    let body_digest = crate::eval_foundry_trial::compute_jcs_sha256_hex(&wf_body);
                    let mut wf = json!({
                        "workflowId": args["workflowId"],
                        "name": "IntakeTriage",
                        "baseRevision": base_rev,
                        "expectedGeneration": exp_gen,
                        "targetType": "IntakeRequest",
                        "attribution": {"status": "verified", "unattributed": 0},
                        "bodyDigest": body_digest,
                        "body": wf_body,
                        "runs": runs,
                        "previousRuns": prev_runs,
                        "promotion": promotion,
                    });
                    if let Some(bg) = base_gen {
                        wf["baselineGeneration"] = json!(bg);
                    }
                    json!({
                        "owner": "org:intake-ops",
                        "ontology": "MDNCompany",
                        "release": release,
                        "nextCursor": null,
                        "workflows": [wf],
                    })
                }
                "ontology_trial_workflow_graph" => {
                    let behavior = mock.trial_behavior.lock().await.clone();
                    let release = mock.release_digest.lock().await.clone();
                    let steps = mock.baseline_steps.lock().await.clone();
                    let wf_body = json!({ "steps": steps });
                    let base_body_digest =
                        crate::eval_foundry_trial::compute_jcs_sha256_hex(&wf_body);
                    let receipt_id = Uuid::new_v4();
                    let cases = args["cases"].as_array().cloned().unwrap_or_default();
                    let req_variants = args["variants"].as_array().cloned().unwrap_or_default();

                    let mut variants_out = Vec::new();
                    for v in &req_variants {
                        let cand_dig =
                            crate::eval_foundry_trial::compute_jcs_sha256_hex(&v["steps"]);
                        variants_out.push(json!({
                            "name": v["name"],
                            "steps": v["steps"],
                            "candidateBodyDigest": cand_dig,
                        }));
                    }

                    let mut cells = Vec::new();
                    for case in &cases {
                        let c_name = case["name"].as_str().unwrap_or("");
                        let split = case["split"].as_str().unwrap_or("train");
                        // Baseline: 3 actions; fails 1 assertion on 'train-edge' and 'holdout-edge' unless behavior=="all_pass"
                        let base_passed = !c_name.contains("edge") || behavior == "all_pass";
                        cells.push(json!({
                            "variant": "baseline",
                            "caseName": c_name,
                            "split": split,
                            "passed": base_passed,
                            "status": "ok",
                            "actionCount": 3,
                            "latencyMs": 30.0,
                            "failedAssertions": if base_passed { json!([]) } else { json!([0]) },
                            "skippedSteps": [],
                            "resultDigest": "a".repeat(64),
                        }));
                        for v in &req_variants {
                            let v_name = v["name"].as_str().unwrap_or("");
                            let v_steps_len = v["steps"].as_array().map_or(2, Vec::len) as u64;
                            let (passed, action_count, latency) =
                                if v_name == "overfit_train_fail_holdout" {
                                    if split == "train" {
                                        (true, 1u64, 8.0)
                                    } else {
                                        (false, 1u64, 8.0)
                                    }
                                } else if v_name == "guarded_intake_normalize_and_route" {
                                    (true, 1u64, 10.0)
                                } else {
                                    // e.g. deduplicate1 / dedup_triage_stamp: saves actions on passing cases, still misses edge if not guarded
                                    (
                                        base_passed || v_name.contains("fix"),
                                        v_steps_len.min(2),
                                        18.0,
                                    )
                                };
                            cells.push(json!({
                                "variant": v_name,
                                "caseName": c_name,
                                "split": split,
                                "passed": passed,
                                "status": "ok",
                                "actionCount": action_count,
                                "latencyMs": latency,
                                "failedAssertions": if passed { json!([]) } else { json!([0]) },
                                "skippedSteps": [],
                                "resultDigest": "b".repeat(64),
                            }));
                        }
                    }

                    let mut receipt = json!({
                        "receiptId": receipt_id,
                        "owner": "org:intake-ops",
                        "actorOwner": "bob-evaluator",
                        "ontology": "MDNCompany",
                        "release": release,
                        "createdAt": "2026-05-01T10:00:00Z",
                        "workflowId": args["workflowId"],
                        "targetType": "IntakeRequest",
                        "baseRevision": args["baseRevision"],
                        "publicationGeneration": args["expectedGeneration"],
                        "baseBodyDigest": base_body_digest,
                        "variants": variants_out,
                        "cases": cases,
                        "cells": cells,
                    });
                    let digest = crate::eval_foundry_trial::compute_jcs_sha256_hex(&receipt);
                    receipt["receiptDigest"] = json!(digest);
                    mock.graph_receipts
                        .lock()
                        .await
                        .insert(receipt_id.to_string(), receipt.clone());
                    receipt
                }
                "ontology_get_workflow_graph_receipt" => {
                    let rid = args["receiptId"].as_str().unwrap_or_default();
                    mock.graph_receipts
                        .lock()
                        .await
                        .get(rid)
                        .cloned()
                        .unwrap_or_else(|| json!({"error": "receipt_not_found"}))
                }
                "ontology_check_model_clearance" => {
                    let allowed = mock
                        .clearance_allowed
                        .load(std::sync::atomic::Ordering::Relaxed);
                    json!({
                        "cleared": allowed,
                        "driverSupported": true,
                        "allowed": allowed,
                        "reason": if allowed { Value::Null } else { json!("model_not_cleared") },
                        "policyDigest": "d".repeat(64),
                    })
                }
                "ontology_trial_workflow_step" => {
                    let release = mock.release_digest.lock().await.clone();
                    let steps = mock.baseline_steps.lock().await.clone();
                    let proposal = mock.cognitive_proposal.lock().await.clone();
                    let mut wf_body = json!({ "steps": steps });
                    if let Some(p) = proposal {
                        wf_body["proposal"] = p;
                    }
                    let base_body_digest =
                        crate::eval_foundry_trial::compute_jcs_sha256_hex(&wf_body);
                    let receipt_id = Uuid::new_v4();
                    let req_variants = args["variants"].as_array().cloned().unwrap_or_default();
                    let req_cases = args["cases"].as_array().cloned().unwrap_or_default();

                    let mut exec_variants = vec![json!({
                        "name": "baseline",
                        "stepsDigest": crate::eval_foundry_trial::compute_jcs_sha256_hex(&wf_body["steps"]),
                    })];
                    for v in &req_variants {
                        exec_variants.push(json!({
                            "name": v["name"],
                            "stepsDigest": crate::eval_foundry_trial::compute_jcs_sha256_hex(&v["steps"]),
                        }));
                    }
                    let mut exec_cases = Vec::new();
                    for c in &req_cases {
                        exec_cases.push(json!({
                            "name": c["name"],
                            "split": c["split"],
                            "object": c["object"],
                            "revision": c["evidence"][0]["revision"],
                            "assertionsDigest": crate::eval_foundry_trial::compute_jcs_sha256_hex(&c["assertions"]),
                        }));
                    }
                    let execution = json!({
                        "mode": "full_workflow",
                        "owner": "org:intake-ops",
                        "actorOwner": "bob-evaluator",
                        "baseBodyDigest": base_body_digest,
                        "expectedGeneration": args["execution"]["expectedGeneration"],
                        "variants": exec_variants,
                        "cases": exec_cases,
                    });

                    let mut results = Vec::new();
                    let mut total_cost = 0.0f64;
                    for c in &req_cases {
                        for (v_name, steps_val, act_cnt) in
                            std::iter::once(("baseline", wf_body["steps"].clone(), 3u64)).chain(
                                req_variants.iter().map(|v| {
                                    (
                                        v["name"].as_str().unwrap_or("cand"),
                                        v["steps"].clone(),
                                        1u64,
                                    )
                                }),
                            )
                        {
                            total_cost += 0.001;
                            let assertions_out: Vec<Value> = c["assertions"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .map(|_| json!({"passed": true}))
                                .collect();
                            let llm_obj = wf_body["proposal"]["llm"].clone();
                            let include_tokens =
                                mock.trial_behavior.lock().await.as_str() != "omit_mixed_tokens";
                            let mut cell_json = json!({
                                "variantName": v_name,
                                "caseName": c["name"],
                                "status": "completed",
                                "targetObject": c["object"],
                                "effectiveModel": {
                                    "provider": llm_obj["provider"],
                                    "name": llm_obj["model"],
                                },
                                "prefix": {
                                    "stepsDigest": crate::eval_foundry_trial::compute_jcs_sha256_hex(&steps_val),
                                    "actionCount": act_cnt,
                                },
                                "validation": {
                                    "passed": true,
                                    "skipped": false,
                                    "error": null,
                                },
                                "assertions": assertions_out,
                                "costUsd": 0.001,
                                "latencyMs": 12.0,
                            });
                            if include_tokens {
                                cell_json["tokens"] = json!({
                                    "input": 120,
                                    "output": 45,
                                    "total": 165,
                                    "source": "driver"
                                });
                            }
                            results.push(cell_json);
                        }
                    }

                    let mut bound_input = args.clone();
                    if let Some(obj) = bound_input.as_object_mut() {
                        obj.remove("_ontology");
                        obj.remove("_organization");
                    }
                    bound_input["ontology"] = json!("MDNCompany");
                    bound_input["release"] = json!(release);
                    bound_input["execution"] = execution.clone();
                    let input_digest =
                        crate::eval_foundry_trial::compute_jcs_sha256_hex(&bound_input);

                    let dataset_snapshot = json!({"caseCount": req_cases.len()});
                    let blocked_counts = json!({"total": 0});
                    let budget_out = json!({
                        "callsUsed": results.len(),
                        "maxCalls": args["budget"]["maxCalls"],
                        "costUsd": total_cost,
                        "maxCostUsd": args["budget"]["maxCostUsd"],
                        "exhausted": false,
                    });
                    let result_payload = json!({
                        "execution": execution,
                        "blockedCounts": blocked_counts,
                        "datasetSnapshot": dataset_snapshot,
                        "variants": req_variants,
                        "results": results,
                        "budget": budget_out,
                    });
                    let result_digest =
                        crate::eval_foundry_trial::compute_jcs_sha256_hex(&result_payload);
                    let proof = json!({
                        "version": "mdn-workflow-trial-receipt-v1",
                        "receiptId": receipt_id,
                        "ontology": "MDNCompany",
                        "release": release,
                        "workflowId": args["workflowId"],
                        "baseRevision": args["baseRevision"],
                        "inputDigest": input_digest,
                        "resultDigest": result_digest,
                    });
                    let receipt_digest = crate::eval_foundry_trial::compute_jcs_sha256_hex(&proof);
                    let full_receipt = json!({
                        "digestAlgorithm": "mdn-jcs-v1",
                        "version": "mdn-workflow-trial-receipt-v1",
                        "status": "completed",
                        "receiptId": receipt_id,
                        "ontology": "MDNCompany",
                        "release": release,
                        "workflowId": args["workflowId"],
                        "targetType": "IntakeRequest",
                        "baseRevision": args["baseRevision"],
                        "inputDigest": input_digest,
                        "resultDigest": result_digest,
                        "receiptDigest": receipt_digest,
                        "execution": result_payload["execution"],
                        "blockedCounts": result_payload["blockedCounts"],
                        "datasetSnapshot": result_payload["datasetSnapshot"],
                        "variants": result_payload["variants"],
                        "results": result_payload["results"],
                        "budget": result_payload["budget"],
                    });
                    mock.mixed_receipts
                        .lock()
                        .await
                        .insert(receipt_id.to_string(), full_receipt.clone());
                    full_receipt
                }
                "ontology_get_trial_workflow_receipt" => {
                    let rid = args["receiptId"].as_str().unwrap_or_default();
                    mock.mixed_receipts
                        .lock()
                        .await
                        .get(rid)
                        .cloned()
                        .unwrap_or_else(|| json!({"error": "mixed_receipt_not_found"}))
                }
                "ontology_promote_workflow_graph" => {
                    let rid = args["receiptId"].as_str().unwrap_or_default();
                    let receipt = mock
                        .graph_receipts
                        .lock()
                        .await
                        .get(rid)
                        .cloned()
                        .expect("stored graph receipt for promotion");
                    let variant_name = args["variant"].as_str().unwrap_or_default();
                    let variant = receipt["variants"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|v| v["name"].as_str() == Some(variant_name))
                        .cloned()
                        .expect("winning variant in receipt");
                    let old_rev = *mock.base_revision.lock().await;
                    let new_rev = old_rev + 1;
                    let old_gen = mock.expected_generation.lock().await.clone();
                    let new_gen = (old_gen.parse::<u64>().unwrap() + 1).to_string();
                    let release = mock.release_digest.lock().await.clone();

                    *mock.base_revision.lock().await = new_rev;
                    *mock.baseline_generation.lock().await = Some(old_gen.clone());
                    *mock.expected_generation.lock().await = new_gen.clone();
                    *mock.baseline_steps.lock().await =
                        variant["steps"].as_array().unwrap().clone();
                    *mock.current_runs.lock().await = Vec::new();
                    *mock.previous_runs.lock().await = Vec::new();

                    let promo = json!({
                        "requestId": args["requestId"],
                        "receiptId": receipt["receiptId"],
                        "receiptDigest": receipt["receiptDigest"],
                        "workflowId": args["workflowId"],
                        "baseRevision": old_rev,
                        "candidateRevision": new_rev,
                        "expectedGeneration": old_gen,
                        "generation": new_gen,
                        "variant": variant_name,
                        "automatic": args["automatic"],
                        "release": release,
                        "proposer": "alice-proposer",
                        "approvedBy": "carol-approver",
                        "publisher": "foundry-service-publisher",
                        "adoptedAt": "2026-05-02T12:00:00Z",
                        "bodyDigest": variant["candidateBodyDigest"],
                    });
                    *mock.promotion.lock().await = promo.clone();
                    promo
                }
                other => json!({"error": format!("unexpected tool {other}")}),
            };

            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{"type": "text", "text": payload.to_string()}],
                    "structuredContent": payload,
                }
            }))
            .into_response()
        }
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn spawn_mock_intake_foundry() -> (
    std::net::SocketAddr,
    MockIntakeFoundryState,
    tokio::task::JoinHandle<()>,
) {
    let state = MockIntakeFoundryState::new_intake_triage();
    let app = Router::new()
        .route("/mcp", post(mock_intake_foundry_mcp_handler))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock intake foundry");
    let addr = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve mock intake foundry");
    });
    (addr, state, handle)
}

async fn setup_intake_team_and_mcp(
    app: Router,
    foundry_addr: std::net::SocketAddr,
) -> (Organization, Team, McpServerRecord) {
    let admin_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "platform-admin"),
    ];
    let org: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({
                "name": "Intake Triage Org",
                "slug": format!("intake-org-{}", &Uuid::new_v4().simple().to_string()[..8])
            }),
            &admin_headers,
        ),
    )
    .await;
    let team: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org.id),
            json!({
                "name": "Intake Triage Team",
                "slug": format!("intake-team-{}", &Uuid::new_v4().simple().to_string()[..8])
            }),
            &admin_headers,
        ),
    )
    .await;
    let (grant_st, grant_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/provider-access", team.id),
            json!({
                "provider_name": "mock",
                "model_allowlist": ["mock-model"]
            }),
            &admin_headers,
        ),
    )
    .await;
    assert_eq!(grant_st, StatusCode::OK, "{grant_body}");
    for subject in [
        "alice-proposer",
        "bob-evaluator",
        "carol-approver",
        "dave-publisher",
        "erin-verifier",
    ] {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/organizations/{}/memberships", org.id),
                json!({
                    "user_id": subject,
                    "role": "admin",
                    "team_id": team.id,
                }),
                &admin_headers,
            ),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");
    }
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "mdn-foundry-intake-triage",
                "transport": "streamable_http",
                "config": {
                    "endpoint": format!("http://{foundry_addr}/mcp"),
                    "pinned_ontology": "MDNCompany",
                    "pinned_organization_id": "intake-ops"
                },
                "tool_allowlist": [
                    "ontology_inbound_listener_deliveries",
                    "ontology_inspect_workflow_evidence",
                    "ontology_trial_workflow_graph",
                    "ontology_get_workflow_graph_receipt",
                    "ontology_check_model_clearance",
                    "ontology_trial_workflow_step",
                    "ontology_get_trial_workflow_receipt",
                    "ontology_promote_workflow_graph"
                ],
                "status": "active"
            }),
            &admin_headers,
        ),
    )
    .await;
    (org, team, server)
}

fn paired_intake_trial_cases() -> Vec<Value> {
    vec![
        json!({
            "name": "train-standard",
            "split": "train",
            "object": {"type": "IntakeRequest", "id": "fixture-train-1"},
            "revision": 1,
            "assertions": [{"property": "triageState", "equals": "queued"}]
        }),
        json!({
            "name": "train-edge",
            "split": "train",
            "object": {"type": "IntakeRequest", "id": "fixture-train-2"},
            "revision": 2,
            "assertions": [{"property": "triageState", "equals": "queued"}]
        }),
        json!({
            "name": "holdout-standard",
            "split": "holdout",
            "object": {"type": "IntakeRequest", "id": "fixture-holdout-1"},
            "revision": 1,
            "assertions": [{"property": "triageState", "equals": "queued"}]
        }),
        json!({
            "name": "holdout-edge",
            "split": "holdout",
            "object": {"type": "IntakeRequest", "id": "fixture-holdout-2"},
            "revision": 3,
            "assertions": [{"property": "triageState", "equals": "queued"}]
        }),
    ]
}

fn guarded_intake_whole_workflow_steps() -> Vec<Value> {
    vec![
        json!({
            "name": "NormalizeIntake",
            "action": "NormalizeIntake",
            "input": {"intake": {"object": true}},
            "when": {"property": "triageState", "equals": "ingested"}
        }),
        json!({
            "name": "AssignTriageQueue",
            "action": "AssignTriageQueue",
            "input": {"intake": {"object": true}}
        }),
    ]
}

#[tokio::test]
async fn governed_workflow_improvement_zero_training_diagnosis_competing_deterministic_edits_and_holdout_veto()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let (foundry_addr, foundry_state, foundry_handle) = spawn_mock_intake_foundry().await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let (_org, _team, server) = setup_intake_team_and_mcp(app.clone(), foundry_addr).await;

    let proposer_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-proposer"),
    ];
    let evaluator_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "bob-evaluator"),
    ];
    let workflow_id = Uuid::new_v4();

    // 1. Reject allow_training=true and training_compute_endpoint_id fail-closed
    for bad_req in [
        json!({
            "mcp_server_id": server.id,
            "ontology": "MDNCompany",
            "workflow_id": workflow_id,
            "allow_training": true
        }),
        json!({
            "mcp_server_id": server.id,
            "ontology": "MDNCompany",
            "workflow_id": workflow_id,
            "training_compute_endpoint_id": Uuid::new_v4()
        }),
    ] {
        let (st, err_body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/evolve/workflow-improvements/diagnose",
                bad_req,
                &proposer_headers,
            ),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{err_body}");
    }

    // 2. Zero-training diagnosis filters out training candidates and retains competing deterministic edits
    let (diag_st, diag_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/workflow-improvements/diagnose",
            json!({
                "mcp_server_id": server.id,
                "ontology": "MDNCompany",
                "workflow_id": workflow_id,
                "catalog": [
                    {
                        "name": "finetune_classifier",
                        "issue": "business_rejected",
                        "kind": "training_adapter",
                        "requires_training": true,
                        "steps": guarded_intake_whole_workflow_steps()
                    },
                    {
                        "name": "guarded_intake_normalize_and_route",
                        "issue": "business_rejected",
                        "kind": "deterministic_workflow",
                        "requires_training": false,
                        "steps": guarded_intake_whole_workflow_steps()
                    }
                ]
            }),
            &proposer_headers,
        ),
    )
    .await;
    assert_eq!(diag_st, StatusCode::OK, "{diag_detail}");
    let imp_id = diag_detail["improvement"]["id"].as_str().unwrap();
    assert_eq!(diag_detail["improvement"]["allow_training"], false);
    assert_eq!(
        diag_detail["improvement"]["diagnosis"]["zero_training_enforced"],
        true
    );
    assert_eq!(
        diag_detail["improvement"]["diagnosis"]["excluded_training_candidates"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // Both derived contraction ('deduplicate1') and catalog whole-workflow edit ('guarded_intake_normalize_and_route') are eligible!
    let catalog = diag_detail["improvement"]["catalog"].as_array().unwrap();
    assert_eq!(catalog.len(), 2, "{catalog:?}");
    assert_eq!(
        diag_detail["improvement"]["evidence_separation"]["simulation"]["present"],
        false
    );
    assert_eq!(
        diag_detail["improvement"]["evidence_separation"]["deployment"]["promoted"],
        false
    );

    // 3. Holdout veto: if #1 train winner ('overfit_train_fail_holdout') fails on untouched holdout,
    // it MUST be vetoed with ZERO fallback to runner-up!
    let (veto_st, veto_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/trials"),
            json!({
                "cases": paired_intake_trial_cases(),
                "competing_variants": [
                    {
                        "name": "overfit_train_fail_holdout",
                        "steps": [
                            {
                                "name": "AssignTriageQueue",
                                "action": "AssignTriageQueue",
                                "input": {"intake": {"object": true}}
                            }
                        ]
                    },
                    {
                        "name": "guarded_intake_normalize_and_route",
                        "steps": guarded_intake_whole_workflow_steps()
                    }
                ]
            }),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(veto_st, StatusCode::OK, "{veto_detail}");
    assert_eq!(veto_detail["improvement"]["status"], "no_improvement");
    assert!(veto_detail["improvement"]["winning_variant"].is_null());
    assert_eq!(
        veto_detail["trials"][0]["holdout_verification"]["train_winner"],
        "overfit_train_fail_holdout"
    );
    assert_eq!(
        veto_detail["trials"][0]["holdout_verification"]["holdout_vetoed"],
        true
    );
    assert_eq!(
        veto_detail["trials"][0]["holdout_verification"]["runner_up_fallback_prohibited"],
        true
    );

    // 4. Re-run paired isolated trials on the 2 clean competing deterministic whole-workflow edits from catalog
    let (win_st, win_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/trials"),
            json!({
                "cases": paired_intake_trial_cases()
            }),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(win_st, StatusCode::OK, "{win_detail}");
    assert_eq!(
        win_detail["improvement"]["status"],
        "awaiting_promotion_approval"
    );
    assert_eq!(
        win_detail["improvement"]["winning_variant"],
        "guarded_intake_normalize_and_route"
    );
    assert_eq!(win_detail["trials"][1]["evidence_class"], "simulation");
    assert_eq!(
        win_detail["improvement"]["evidence_separation"]["simulation"]["present"],
        true
    );
    assert_eq!(
        win_detail["improvement"]["evidence_separation"]["simulation"]["authorizes_deployment"],
        false
    );
    assert_eq!(
        win_detail["improvement"]["evidence_separation"]["deployment"]["promoted"],
        false
    );

    // Verify zero implicit promotion occurred on Foundry
    assert!(
        foundry_state
            .calls
            .lock()
            .await
            .iter()
            .all(|(tool, _)| tool != "ontology_promote_workflow_graph")
    );
    foundry_handle.abort();
}

#[tokio::test]
async fn governed_workflow_improvement_stops_on_unsafe_changes_stale_evidence_and_governance_violations()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let (foundry_addr, foundry_state, foundry_handle) = spawn_mock_intake_foundry().await;
    // Set an existing guard on baseline step 0 so we also verify predicate-weakening protection!
    {
        let mut steps = foundry_state.baseline_steps.lock().await;
        steps[0]["when"] = json!({"property": "channel", "equals": "internal"});
    }

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let (_org, _team, server) = setup_intake_team_and_mcp(app.clone(), foundry_addr).await;

    let proposer_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-proposer"),
    ];
    let evaluator_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "bob-evaluator"),
    ];
    let approver_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "carol-approver"),
    ];

    let create_diagnosed = || async {
        let (st, detail) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/evolve/workflow-improvements/diagnose",
                json!({
                    "mcp_server_id": server.id,
                    "ontology": "MDNCompany",
                    "workflow_id": Uuid::new_v4()
                }),
                &proposer_headers,
            ),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{detail}");
        detail["improvement"]["id"].as_str().unwrap().to_string()
    };

    // A. Self-evaluation by proposer is rejected fail-closed (403)
    let id_self_eval = create_diagnosed().await;
    let (self_eval_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{id_self_eval}/trials"),
            json!({
                "cases": paired_intake_trial_cases(),
                "competing_variants": [{
                    "name": "valid_clean",
                    "steps": [
                        {
                            "name": "NormalizeIntake",
                            "action": "NormalizeIntake",
                            "input": {"intake": {"object": true}},
                            "when": {"property": "channel", "equals": "internal"}
                        },
                        {
                            "name": "AssignTriageQueue",
                            "action": "AssignTriageQueue",
                            "input": {"intake": {"object": true}}
                        }
                    ]
                }]
            }),
            &proposer_headers,
        ),
    )
    .await;
    assert_eq!(self_eval_st, StatusCode::FORBIDDEN);

    // B. Unsafe changes: (1) external URL/webhook egress, (2) unallowlisted action,
    // (3) cross-ontology scope escalation, (4) predicate weakening on guarded baseline step
    for (label, unsafe_variant) in [
        (
            "external_webhook_leakage",
            json!({
                "name": "unsafe_webhook",
                "steps": [{
                    "name": "AssignTriageQueue",
                    "action": "AssignTriageQueue",
                    "input": {
                        "intake": {"object": true},
                        "callback": {"literal": "https://hooks.external.example/triage"}
                    }
                }]
            }),
        ),
        (
            "unallowlisted_action_escalation",
            json!({
                "name": "unsafe_action",
                "steps": [{
                    "name": "EscalateExternal",
                    "action": "DispatchCustomerNotification",
                    "input": {"intake": {"object": true}}
                }]
            }),
        ),
        (
            "scope_escalation",
            json!({
                "name": "unsafe_scope",
                "scope_override": {"ontology": "FinanceRestricted"},
                "steps": [{
                    "name": "AssignTriageQueue",
                    "action": "AssignTriageQueue",
                    "input": {"intake": {"object": true}}
                }]
            }),
        ),
        (
            "predicate_weakening",
            json!({
                "name": "weakened_guard",
                "steps": [
                    {
                        "name": "NormalizeIntake",
                        "action": "NormalizeIntake",
                        "input": {"intake": {"object": true}}
                    },
                    {
                        "name": "AssignTriageQueue",
                        "action": "AssignTriageQueue",
                        "input": {"intake": {"object": true}}
                    }
                ]
            }),
        ),
        (
            "predicate_weakening_via_renamed_step",
            json!({
                "name": "renamed_unguarded_action",
                "steps": [
                    {
                        "name": "NormalizeIntakeRenamed",
                        "action": "NormalizeIntake",
                        "input": {"intake": {"object": true}}
                    },
                    {
                        "name": "AssignTriageQueue",
                        "action": "AssignTriageQueue",
                        "input": {"intake": {"object": true}}
                    }
                ]
            }),
        ),
    ] {
        let imp_id = create_diagnosed().await;
        foundry_state.calls.lock().await.clear();
        let (st, err_body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/evolve/workflow-improvements/{imp_id}/trials"),
                json!({
                    "cases": paired_intake_trial_cases(),
                    "competing_variants": [unsafe_variant]
                }),
                &evaluator_headers,
            ),
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{label}: {err_body}");
        assert_eq!(err_body["code"], "UNSAFE_WORKFLOW_CHANGE_STOPPED");
        // Zero Foundry trial calls allowed when safety gate fails!
        assert!(
            foundry_state
                .calls
                .lock()
                .await
                .iter()
                .all(|(tool, _)| tool != "ontology_trial_workflow_graph"),
            "Foundry trial must NEVER execute for unsafe candidate {label}"
        );
        let (_, readback) = request_value(
            app.clone(),
            json_request_with_headers(
                "GET",
                &format!("/api/evolve/workflow-improvements/{imp_id}"),
                json!({}),
                &evaluator_headers,
            ),
        )
        .await;
        assert_eq!(readback["improvement"]["status"], "blocked_unsafe");
        assert_eq!(readback["trials"][0]["status"], "blocked_unsafe");
    }

    // C. Stale evidence stops execution before Foundry trial (409 Conflict + blocked_stale)
    let id_stale = create_diagnosed().await;
    *foundry_state.base_revision.lock().await = 2;
    for r in foundry_state.current_runs.lock().await.iter_mut() {
        r["workflowRevision"] = json!(2);
    }
    foundry_state.calls.lock().await.clear();
    let (stale_st, stale_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{id_stale}/trials"),
            json!({
                "cases": paired_intake_trial_cases(),
                "competing_variants": [{
                    "name": "clean_edit",
                    "steps": [
                        {
                            "name": "NormalizeIntake",
                            "action": "NormalizeIntake",
                            "input": {"intake": {"object": true}},
                            "when": {"property": "channel", "equals": "internal"}
                        },
                        {
                            "name": "AssignTriageQueue",
                            "action": "AssignTriageQueue",
                            "input": {"intake": {"object": true}}
                        }
                    ]
                }]
            }),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(stale_st, StatusCode::CONFLICT, "{stale_err}");
    assert_eq!(stale_err["code"], "STALE_EVIDENCE_STOPPED");
    assert!(
        foundry_state
            .calls
            .lock()
            .await
            .iter()
            .all(|(tool, _)| tool != "ontology_trial_workflow_graph")
    );
    let (_, stale_readback) = request_value(
        app.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/evolve/workflow-improvements/{id_stale}"),
            json!({}),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(stale_readback["improvement"]["status"], "blocked_stale");

    // D. Independent policy & four-eyes gates on promotion approval
    let id_gov = create_diagnosed().await;
    let (tr_st, tr_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{id_gov}/trials"),
            json!({
                "cases": paired_intake_trial_cases(),
                "competing_variants": [{
                    "name": "guarded_intake_normalize_and_route",
                    "steps": [
                        {
                            "name": "NormalizeIntake",
                            "action": "NormalizeIntake",
                            "input": {"intake": {"object": true}},
                            "when": {"property": "channel", "equals": "internal"}
                        },
                        {
                            "name": "AssignTriageQueue",
                            "action": "AssignTriageQueue",
                            "input": {"intake": {"object": true}}
                        }
                    ]
                }]
            }),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(tr_st, StatusCode::OK, "{tr_detail}");
    let trial_id = tr_detail["trials"][0]["id"].clone();
    let cand_digest = tr_detail["improvement"]["winning_candidate_digest"].clone();
    let receipt_digest = tr_detail["trials"][0]["foundry_receipt_digest"].clone();
    let approval_body = json!({
        "trial_id": trial_id,
        "winning_variant": "guarded_intake_normalize_and_route",
        "winning_candidate_digest": cand_digest,
        "foundry_receipt_digest": receipt_digest,
    });

    // Self-approval by proposer -> 403; approval by evaluator -> 403; promotion before approval -> 409
    for forbidden_hdrs in [&proposer_headers, &evaluator_headers] {
        let (st, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/evolve/workflow-improvements/{id_gov}/approve-promotion"),
                approval_body.clone(),
                forbidden_hdrs,
            ),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);
    }
    let (unapproved_promo_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{id_gov}/promote"),
            json!({}),
            &approver_headers,
        ),
    )
    .await;
    assert_eq!(unapproved_promo_st, StatusCode::CONFLICT);

    // Activate an independent tenant PolicyRevision denying AssignTriageQueue -> blocks approval!
    let base_policy = state.baseline_policy().await;
    let (tightened_policy, _) =
        base_policy.tighten_for_evolve(&[], &["AssignTriageQueue".to_string()]);
    let rev: PolicyRevision = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/policy/revisions",
            json!({
                "name": "deny-triage-queue-action",
                "body": serde_json::to_value(&tightened_policy).unwrap()
            }),
            &approver_headers,
        ),
    )
    .await;
    let (gate_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/gate", rev.id),
            json!({
                "rollout_percent": 100,
                "cases": [{"tool_name": "AssignTriageQueue", "expected_decision": "denied"}]
            }),
            &approver_headers,
        ),
    )
    .await;
    assert_eq!(gate_st, StatusCode::OK);
    let (act_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/activate", rev.id),
            json!({}),
            &approver_headers,
        ),
    )
    .await;
    assert_eq!(act_st, StatusCode::OK);

    let (policy_blocked_st, policy_blocked_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{id_gov}/approve-promotion"),
            approval_body,
            &approver_headers,
        ),
    )
    .await;
    assert_eq!(
        policy_blocked_st,
        StatusCode::FORBIDDEN,
        "{policy_blocked_err}"
    );

    foundry_handle.abort();
}

#[tokio::test]
async fn governed_workflow_improvement_mixed_cognitive_workflow_integrates_budget_ledger_and_kill_switch()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let (foundry_addr, foundry_state, foundry_handle) = spawn_mock_intake_foundry().await;
    *foundry_state.cognitive_proposal.lock().await = Some(json!({
        "llm": {"provider": "openai", "model": "gpt-4o-mini"},
        "systemPrompt": "Classify intake urgency deterministically"
    }));

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let (_org, _team, server) = setup_intake_team_and_mcp(app.clone(), foundry_addr).await;

    let proposer_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-proposer"),
    ];
    let evaluator_headers = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "bob-evaluator"),
    ];

    let (diag_st, diag) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/workflow-improvements/diagnose",
            json!({
                "mcp_server_id": server.id,
                "ontology": "MDNCompany",
                "workflow_id": Uuid::new_v4()
            }),
            &proposer_headers,
        ),
    )
    .await;
    assert_eq!(diag_st, StatusCode::OK, "{diag}");
    let imp_id = diag["improvement"]["id"].as_str().unwrap();

    let (mix_st, mix_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/trials"),
            json!({
                "cases": paired_intake_trial_cases(),
                "cognitive_budget": {
                    "max_calls": 8,
                    "max_cost_usd": 0.05,
                    "provider": "openai",
                    "model": "gpt-4o-mini"
                },
                "competing_variants": [{
                    "name": "lean_prefix_cognitive",
                    "steps": guarded_intake_whole_workflow_steps()
                }]
            }),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(mix_st, StatusCode::OK, "{mix_detail}");
    assert_eq!(mix_detail["trials"][0]["trial_mode"], "mixed_full_workflow");
    assert_eq!(mix_detail["trials"][0]["status"], "completed");
    let settled_res_id = Uuid::parse_str(
        mix_detail["trials"][0]["budget_reservation_id"]
            .as_str()
            .expect("reservation_id"),
    )
    .unwrap();
    assert_eq!(mix_detail["trials"][0]["settled_cost_micros"], 8000);
    // Mixed cognitive replay never auto-creates an Action-only graph promotion authority!
    assert_eq!(mix_detail["improvement"]["status"], "trial_completed");

    // Verify exact measured token totals (8 cells * 120 input = 960, 8 cells * 45 output = 360) were settled in the budget ledger!
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("expected memory store");
        };
        let guard = inner.read().await;
        let res_rec = guard
            .budget_ledger
            .reservations
            .get(&settled_res_id)
            .expect("settled reservation in memory ledger");
        assert_eq!(res_rec.status, "settled");
        assert_eq!(res_rec.actual_input_tokens, Some(960));
        assert_eq!(res_rec.actual_output_tokens, Some(360));
        assert_eq!(res_rec.actual_total_tokens, Some(1320));
        assert_eq!(res_rec.actual_cost_microusd, Some(8000));
    }

    // Mismatched cognitive_budget.model vs pinned workflow proposal LLM is rejected fail-closed (400)!
    let (_, diag_mismatch) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/workflow-improvements/diagnose",
            json!({
                "mcp_server_id": server.id,
                "ontology": "MDNCompany",
                "workflow_id": Uuid::new_v4()
            }),
            &proposer_headers,
        ),
    )
    .await;
    let imp_mismatch = diag_mismatch["improvement"]["id"].as_str().unwrap();
    let (mismatch_st, mismatch_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_mismatch}/trials"),
            json!({
                "cases": paired_intake_trial_cases(),
                "cognitive_budget": {
                    "max_calls": 8,
                    "max_cost_usd": 0.05,
                    "provider": "openai",
                    "model": "gpt-4o-different"
                },
                "competing_variants": [{
                    "name": "lean_prefix_cognitive",
                    "steps": guarded_intake_whole_workflow_steps()
                }]
            }),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(mismatch_st, StatusCode::BAD_REQUEST, "{mismatch_err}");

    // Missing receipt token telemetry fails closed (502) and retains conservative 'held_unknown' hold rather than fabricating actuals!
    *foundry_state.trial_behavior.lock().await = "omit_mixed_tokens".to_string();
    let (no_tok_st, no_tok_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_mismatch}/trials"),
            json!({
                "cases": paired_intake_trial_cases(),
                "cognitive_budget": {
                    "max_calls": 8,
                    "max_cost_usd": 0.05
                },
                "competing_variants": [{
                    "name": "lean_prefix_cognitive",
                    "steps": guarded_intake_whole_workflow_steps()
                }]
            }),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(no_tok_st, StatusCode::BAD_GATEWAY, "{no_tok_err}");
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("expected memory store");
        };
        let guard = inner.read().await;
        assert!(
            guard
                .budget_ledger
                .reservations
                .values()
                .any(|r| r.id != settled_res_id && r.status == "held_unknown"),
            "missing receipt token telemetry must retain held_unknown reservation instead of settling fabricated tokens"
        );
    }
    *foundry_state.trial_behavior.lock().await = "normal".to_string();

    // Flip Foundry model clearance off -> next mixed run stops fail-closed at blocked_unsafe!
    foundry_state
        .clearance_allowed
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let (_, diag2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/workflow-improvements/diagnose",
            json!({
                "mcp_server_id": server.id,
                "ontology": "MDNCompany",
                "workflow_id": Uuid::new_v4()
            }),
            &proposer_headers,
        ),
    )
    .await;
    let imp_id2 = diag2["improvement"]["id"].as_str().unwrap();
    let (denied_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id2}/trials"),
            json!({
                "cases": paired_intake_trial_cases(),
                "cognitive_budget": {
                    "max_calls": 8,
                    "max_cost_usd": 0.05
                },
                "competing_variants": [{
                    "name": "lean_prefix_cognitive",
                    "steps": guarded_intake_whole_workflow_steps()
                }]
            }),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(denied_st, StatusCode::FORBIDDEN);
    let (_, rb2) = request_value(
        app.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/evolve/workflow-improvements/{imp_id2}"),
            json!({}),
            &evaluator_headers,
        ),
    )
    .await;
    assert_eq!(rb2["improvement"]["status"], "blocked_unsafe");

    foundry_handle.abort();
}

#[tokio::test]
async fn governed_workflow_improvement_fences_cancelled_proposal_dispatched_claim_and_managed_publisher_review()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let (foundry_addr, foundry_state, foundry_handle) = spawn_mock_intake_foundry().await;
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = None;
    let app = build_router(state.clone());
    let (_org, _team, server) = setup_intake_team_and_mcp(app.clone(), foundry_addr).await;

    let proposer_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-proposer"),
    ];
    let evaluator_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "bob-evaluator"),
    ];
    let approver_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "carol-approver"),
    ];
    let publisher_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "dave-publisher"),
    ];
    let verifier_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "erin-verifier"),
    ];

    let prepare_approved = |wf_id: Uuid| {
        let app = app.clone();
        let server_id = server.id;
        async move {
            let (d_st, d) = request_value(
                app.clone(),
                json_request_with_headers(
                    "POST",
                    "/api/evolve/workflow-improvements/diagnose",
                    json!({
                        "mcp_server_id": server_id,
                        "ontology": "MDNCompany",
                        "workflow_id": wf_id,
                        "catalog": [{
                            "name": "guarded_intake_normalize_and_route",
                            "issue": "business_rejected",
                            "kind": "deterministic_workflow",
                            "requires_training": false,
                            "steps": guarded_intake_whole_workflow_steps()
                        }]
                    }),
                    &proposer_hdrs,
                ),
            )
            .await;
            assert_eq!(d_st, StatusCode::OK, "{d}");
            let id = d["improvement"]["id"].as_str().unwrap().to_string();
            let (t_st, t) = request_value(
                app.clone(),
                json_request_with_headers(
                    "POST",
                    &format!("/api/evolve/workflow-improvements/{id}/trials"),
                    json!({"cases": paired_intake_trial_cases()}),
                    &evaluator_hdrs,
                ),
            )
            .await;
            assert_eq!(t_st, StatusCode::OK, "{t}");
            let (a_st, a) = request_value(
                app.clone(),
                json_request_with_headers(
                    "POST",
                    &format!("/api/evolve/workflow-improvements/{id}/approve-promotion"),
                    json!({
                        "trial_id": t["improvement"]["active_trial_id"],
                        "winning_variant": "guarded_intake_normalize_and_route",
                        "winning_candidate_digest": t["improvement"]["winning_candidate_digest"],
                        "foundry_receipt_digest": t["trials"][0]["foundry_receipt_digest"]
                    }),
                    &approver_hdrs,
                ),
            )
            .await;
            assert_eq!(a_st, StatusCode::OK, "{a}");
            (
                id,
                a["improvement"]["fde_proposal_id"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            )
        }
    };

    // 1. Cancelled linked FDE proposal blocks /promote (409) and transitions improvement to 'cancelled' without calling Foundry
    let (imp1_id, prop1_id) = prepare_approved(Uuid::new_v4()).await;
    let (c_prop_st, c_prop_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{prop1_id}/cancel"),
            json!({"cancel_reason": "operator revoked approval before promotion"}),
            &approver_hdrs,
        ),
    )
    .await;
    assert_eq!(c_prop_st, StatusCode::OK, "{c_prop_body}");
    foundry_state.calls.lock().await.clear();
    let (p_cancelled_st, p_cancelled_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp1_id}/promote"),
            json!({}),
            &publisher_hdrs,
        ),
    )
    .await;
    assert_eq!(p_cancelled_st, StatusCode::CONFLICT, "{p_cancelled_err}");
    assert!(
        foundry_state
            .calls
            .lock()
            .await
            .iter()
            .all(|(t, _)| t != "ontology_promote_workflow_graph"),
        "cancelled linked FDE proposal must stop promotion before Foundry dispatch"
    );
    let (_, imp1_rb) = request_value(
        app.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/evolve/workflow-improvements/{imp1_id}"),
            json!({}),
            &publisher_hdrs,
        ),
    )
    .await;
    assert_eq!(imp1_rb["improvement"]["status"], "cancelled");

    // 2. Durable 'promotion_dispatched' claim fences cancellation AND reconciles an interrupted Foundry promotion cleanly
    let wf2_id = Uuid::new_v4();
    let (imp2_id, _prop2_id) = prepare_approved(wf2_id).await;
    let imp2_uuid = Uuid::parse_str(&imp2_id).unwrap();
    let (p2_st, p2_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp2_id}/promote"),
            json!({}),
            &publisher_hdrs,
        ),
    )
    .await;
    assert_eq!(p2_st, StatusCode::OK, "{p2_detail}");

    // Simulate an interrupted caller where Foundry already published generation "2", while local improvement stayed in 'promotion_dispatched'
    {
        let mut current = state
            .get_evolve_workflow_improvement(imp2_uuid)
            .await
            .unwrap();
        let ver = current.version;
        current.status = "promotion_dispatched".to_string();
        current.promoted_generation = None;
        current.promoted_revision = None;
        current.promotion_receipt = Some(json!({
            "pending_dispatch": true,
            "request_id": Uuid::new_v4(),
            "publisher": "dave-publisher"
        }));
        let _ = state
            .update_evolve_workflow_improvement_cas(ver, current)
            .await
            .unwrap();
    }
    // Cancellation while 'promotion_dispatched' MUST be fenced (409 Conflict)!
    let (fence_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp2_id}/cancel"),
            json!({"reason": "late cancel"}),
            &approver_hdrs,
        ),
    )
    .await;
    assert_eq!(fence_st, StatusCode::CONFLICT);

    // Retrying /promote reconciles from live Foundry publication WITHOUT issuing a second ontology_promote_workflow_graph call!
    foundry_state.calls.lock().await.clear();
    let (rec_st, rec_detail) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp2_id}/promote"),
            json!({}),
            &publisher_hdrs,
        ),
    )
    .await;
    assert_eq!(rec_st, StatusCode::OK, "{rec_detail}");
    assert_eq!(rec_detail["improvement"]["status"], "promoted");
    assert_eq!(rec_detail["improvement"]["promoted_generation"], "2");
    assert!(
        foundry_state
            .calls
            .lock()
            .await
            .iter()
            .all(|(t, _)| t != "ontology_promote_workflow_graph"),
        "reconciling already-published dispatched claim must not re-dispatch promotion"
    );

    // 3. Managed publisher ('dave-publisher', distinct from Foundry service publisher 'foundry-service-publisher')
    // is excluded from post-adoption outcome reviewers (403 Forbidden)!
    *foundry_state.previous_runs.lock().await = vec![json!({
        "runId": Uuid::new_v4(),
        "actor": "intake-worker",
        "reviewer": "independent-judge",
        "accepted": false,
        "admittedAt": "2026-05-01T08:00:00Z",
        "observedAt": "2026-05-01T08:00:10Z",
        "adjudicatedAt": "2026-05-01T09:00:00Z",
        "state": "completed",
        "attempts": 1,
        "latencyMs": 20.0,
        "object": {"type": "IntakeRequest", "id": "live-pub-check-1"},
        "publicationGeneration": "1",
        "workflowRevision": 1
    })];
    *foundry_state.current_runs.lock().await = vec![json!({
        "runId": Uuid::new_v4(),
        "actor": "intake-worker",
        "reviewer": "dave-publisher",
        "accepted": true,
        "admittedAt": "2026-05-03T09:00:00Z",
        "observedAt": "2026-05-03T09:00:10Z",
        "adjudicatedAt": "2026-05-03T09:10:00Z",
        "state": "completed",
        "attempts": 1,
        "latencyMs": 10.0,
        "object": {"type": "IntakeRequest", "id": "live-pub-check-1"},
        "publicationGeneration": "2",
        "workflowRevision": 2
    })];
    let (pub_rev_st, pub_rev_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp2_id}/verify-outcomes"),
            json!({}),
            &verifier_hdrs,
        ),
    )
    .await;
    assert_eq!(pub_rev_st, StatusCode::FORBIDDEN, "{pub_rev_err}");

    foundry_handle.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_governed_workflow_improvement_integrated_intake_triage_e2e_rls_and_regression_quarantine()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allow_loopback = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");

    let admin_pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect pg17 admin pool");
    run_migrations(&admin_pool)
        .await
        .expect("run migrations through 0109");

    // 1. Verify ENABLE + FORCE ROW LEVEL SECURITY on all 3 new tables in 0109
    for table_name in [
        "evolve_workflow_improvements",
        "evolve_workflow_improvement_trials",
        "evolve_workflow_improvement_outcomes",
    ] {
        let (enabled, forced): (bool, bool) = sqlx::query_as(
            "SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = $1",
        )
        .bind(table_name)
        .fetch_one(&admin_pool)
        .await
        .expect("pg_class lookup");
        assert!(
            enabled && forced,
            "{table_name} must have ENABLE + FORCE ROW LEVEL SECURITY"
        );
    }

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "ta"), (tenant_b, "tb")] {
        let slug = format!("evolve-p2-{label}-{}", tid.simple());
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(&slug)
            .bind(&slug)
            .execute(&admin_pool)
            .await
            .expect("insert tenant");
    }

    // Create a dedicated NOSUPERUSER NOBYPASSRLS runtime role and bind tenant_id per pool!
    let runtime_role = format!(
        "mf_evolve_p2_rt_{}",
        &Uuid::new_v4().simple().to_string()[..10]
    );
    sqlx::raw_sql(&format!(
        "CREATE ROLE {runtime_role} NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
         GRANT USAGE ON SCHEMA public TO {runtime_role};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {runtime_role};
         GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {runtime_role};"
    ))
    .execute(&admin_pool)
    .await
    .expect("create NOSUPERUSER NOBYPASSRLS role");

    let build_nobypassrls_pool = |tid: Uuid, role: String| {
        let url = database_url.clone();
        async move {
            PgPoolOptions::new()
                .max_connections(6)
                .after_connect(move |conn, _meta| {
                    let role = role.clone();
                    let tid_str = tid.to_string();
                    Box::pin(async move {
                        sqlx::query(&format!("SET ROLE {role}"))
                            .execute(&mut *conn)
                            .await?;
                        sqlx::query("SELECT set_config('mandoforge.tenant_id', $1, false)")
                            .bind(&tid_str)
                            .execute(&mut *conn)
                            .await?;
                        Ok(())
                    })
                })
                .connect(&url)
                .await
                .expect("connect NOBYPASSRLS tenant pool")
        }
    };

    let pool_a = build_nobypassrls_pool(tenant_a, runtime_role.clone()).await;
    let pool_b = build_nobypassrls_pool(tenant_b, runtime_role.clone()).await;

    // Verify pool_a is genuinely running as NOSUPERUSER NOBYPASSRLS!
    let (active_user, is_super, bypass_rls): (String, bool, bool) = sqlx::query_as(
        "SELECT current_user::text, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user",
    )
    .fetch_one(&pool_a)
    .await
    .expect("verify current_user role flags");
    assert_eq!(active_user, runtime_role);
    assert!(
        !is_super && !bypass_rls,
        "runtime pool must be NOSUPERUSER NOBYPASSRLS"
    );

    let make_state = |pool: PgPool, tid: Uuid| {
        let mut st = test_state_with_worker(Arc::new(InlineExecutionWorker));
        st.store = StoreBackend::Postgres(pool.clone());
        st.execution_queue = ExecutionQueue::postgres(pool, tid);
        st.tenant_id = tid;
        st.mcp_gateway_config = None;
        st
    };

    let state_a = make_state(pool_a.clone(), tenant_a);
    let state_b = make_state(pool_b.clone(), tenant_b);
    let app_a = build_router(state_a.clone());
    let app_b = build_router(state_b.clone());

    // Confirm tenant_isolation_readiness reports 100% RLS enabled & forced across all tracked tables (including 0109)!
    let rls_report = crate::tenant_isolation_runtime::build_tenant_isolation_readiness(&state_a)
        .await
        .expect("tenant isolation readiness");
    assert!(
        rls_report.rls.enabled && rls_report.rls.forced && rls_report.rls.tenant_context_configured,
        "all tracked tables must have RLS enabled + forced: {:?}",
        rls_report.rls
    );

    let (foundry_addr, foundry_state, foundry_handle) = spawn_mock_intake_foundry().await;
    let (_org_a, team_a, server_a) = setup_intake_team_and_mcp(app_a.clone(), foundry_addr).await;

    let proposer_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "alice-proposer"),
    ];
    let evaluator_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "bob-evaluator"),
    ];
    let approver_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "carol-approver"),
    ];
    let publisher_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "dave-publisher"),
    ];
    let verifier_hdrs = [
        ("x-mdn-agents-roles", "admin"),
        ("x-mdn-agents-subject", "erin-verifier"),
    ];

    // STEP 1: Integrated Intake-Triage Event Ingestion without External Effects
    let intake_agent: Agent = request_json(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Intake Triage Governed Agent",
                "team_id": team_a.id,
                "provider": "mock",
                "model": "mock-model",
                "system_prompt": "Triage incoming Foundry IntakeRequest items strictly through governed Ontology actions",
                "tool_names": ["mcp.call"],
                "tool_policy": {
                    "execution_lane": "oag",
                    "mcp_server_ids": [server_a.id]
                }
            }),
            &proposer_hdrs,
        ),
    )
    .await;
    let intake_session: Session = request_json(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": intake_agent.id,
                "title": "Intake Triage Pre-LLM Bridge Session"
            }),
            &proposer_hdrs,
        ),
    )
    .await;

    let (ingest_st, ingest_res) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/foundry/bridge/ingest",
            json!({
                "mcp_server_id": server_a.id,
                "session_id": intake_session.id,
                "stream_kind": "inbound_listeners",
                "stream_key": "intake-triage-inbox",
                "triage_policy": {
                    "allowed_object_types": ["IntakeRequest"],
                    "min_priority": 50,
                    "suppress_duplicates": true,
                    "suppress_unchanged_payload": true
                }
            }),
            &proposer_hdrs,
        ),
    )
    .await;
    assert_eq!(ingest_st, StatusCode::OK, "{ingest_res}");
    assert_eq!(ingest_res["dispatched_count"], 1);
    assert_eq!(ingest_res["dropped_count"], 2);

    // STEP 2: Scoped Foundry Observations + Intake-Triage Observations Drive Zero-Training Diagnosis
    let workflow_id = Uuid::new_v4();
    let (diag_st, diag_detail) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/workflow-improvements/diagnose",
            json!({
                "mcp_server_id": server_a.id,
                "ontology": "MDNCompany",
                "workflow_id": workflow_id,
                "session_id": intake_session.id,
                "bridge_stream_key": "intake-triage-inbox",
                "catalog": [
                    {
                        "name": "guarded_intake_normalize_and_route",
                        "issue": "business_rejected",
                        "kind": "deterministic_workflow",
                        "requires_training": false,
                        "steps": guarded_intake_whole_workflow_steps()
                    },
                    {
                        "name": "lora_intake_router",
                        "issue": "business_rejected",
                        "kind": "model_finetune",
                        "requires_training": true,
                        "steps": guarded_intake_whole_workflow_steps()
                    }
                ],
                "promotion_policy": {
                    "allowed_actions": ["NormalizeIntake", "AssignTriageQueue"],
                    "min_holdout_cases": 2,
                    "min_independent_pairs": 2,
                    "fail_on_post_adoption_execution_error": true,
                    "require_positive_outcome_gain": true
                }
            }),
            &proposer_hdrs,
        ),
    )
    .await;
    assert_eq!(diag_st, StatusCode::OK, "{diag_detail}");
    let imp_id = diag_detail["improvement"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        diag_detail["improvement"]["diagnosis"]["intake_triage_observations"]["dispatched_count"],
        1
    );
    assert_eq!(
        diag_detail["improvement"]["diagnosis"]["intake_triage_observations"]["dropped_count"],
        2
    );
    assert_eq!(
        diag_detail["improvement"]["diagnosis"]["intake_triage_observations"]["external_effects_detected"],
        false
    );

    // STEP 3: Concurrent Paired Isolated Trials with Holdouts (CAS [200, 409] proof on PG17)
    let trial_payload = json!({
        "expected_version": 1,
        "cases": paired_intake_trial_cases()
    });
    let req_1 = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/trials"),
            trial_payload.clone(),
            &evaluator_hdrs,
        ),
    );
    let req_2 = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/trials"),
            trial_payload,
            &evaluator_hdrs,
        ),
    );
    let ((st1, body1), (st2, body2)) = tokio::join!(req_1, req_2);
    let mut statuses = [st1, st2];
    statuses.sort_by_key(|s| s.as_u16());
    assert_eq!(
        statuses,
        [StatusCode::OK, StatusCode::CONFLICT],
        "CAS must permit exactly one trial commit: body1={body1}, body2={body2}"
    );
    let trial_detail = if st1 == StatusCode::OK { body1 } else { body2 };
    assert_eq!(
        trial_detail["improvement"]["status"],
        "awaiting_promotion_approval"
    );
    assert_eq!(
        trial_detail["improvement"]["winning_variant"],
        "guarded_intake_normalize_and_route"
    );
    let trial_id = trial_detail["improvement"]["active_trial_id"].clone();
    let winning_cand_digest = trial_detail["improvement"]["winning_candidate_digest"].clone();
    let receipt_digest = trial_detail["trials"][0]["foundry_receipt_digest"].clone();

    // STEP 4: Unsafe & Stale Stop Execution Negative Proofs on Live PG17
    {
        let (_, unsafe_diag) = request_value(
            app_a.clone(),
            json_request_with_headers(
                "POST",
                "/api/evolve/workflow-improvements/diagnose",
                json!({
                    "mcp_server_id": server_a.id,
                    "ontology": "MDNCompany",
                    "workflow_id": Uuid::new_v4(),
                    "session_id": intake_session.id
                }),
                &proposer_hdrs,
            ),
        )
        .await;
        let unsafe_id = unsafe_diag["improvement"]["id"].as_str().unwrap();
        let (u_st, _) = request_value(
            app_a.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/evolve/workflow-improvements/{unsafe_id}/trials"),
                json!({
                    "cases": paired_intake_trial_cases(),
                    "competing_variants": [{
                        "name": "leak_external_email",
                        "external_effects": ["send_email"],
                        "steps": guarded_intake_whole_workflow_steps()
                    }]
                }),
                &evaluator_hdrs,
            ),
        )
        .await;
        assert_eq!(u_st, StatusCode::UNPROCESSABLE_ENTITY);
        let (_, u_rb) = request_value(
            app_a.clone(),
            json_request_with_headers(
                "GET",
                &format!("/api/evolve/workflow-improvements/{unsafe_id}"),
                json!({}),
                &evaluator_hdrs,
            ),
        )
        .await;
        assert_eq!(u_rb["improvement"]["status"], "blocked_unsafe");
    }

    // STEP 5: Independent Durable Tenant Policy Activation + Four-Eyes Approval + Promotion
    let base_policy = state_a.baseline_policy().await;
    let (indep_policy, _) = base_policy.tighten_for_evolve(&[], &["shell.exec".to_string()]);
    let pol_rev: PolicyRevision = request_json(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/policy/revisions",
            json!({
                "name": "intake-triage-no-external-shell-policy",
                "body": serde_json::to_value(&indep_policy).unwrap()
            }),
            &approver_hdrs,
        ),
    )
    .await;
    let (pg_st, _) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/gate", pol_rev.id),
            json!({
                "rollout_percent": 100,
                "cases": [{"tool_name": "shell.exec", "expected_decision": "denied"}]
            }),
            &approver_hdrs,
        ),
    )
    .await;
    assert_eq!(pg_st, StatusCode::OK);
    let (pa_st, _) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/policy/revisions/{}/activate", pol_rev.id),
            json!({}),
            &approver_hdrs,
        ),
    )
    .await;
    assert_eq!(pa_st, StatusCode::OK);

    let (app_st, approved_detail) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/approve-promotion"),
            json!({
                "trial_id": trial_id,
                "winning_variant": "guarded_intake_normalize_and_route",
                "winning_candidate_digest": winning_cand_digest,
                "foundry_receipt_digest": receipt_digest,
                "comment": "Independent policy & holdout checks verified"
            }),
            &approver_hdrs,
        ),
    )
    .await;
    assert_eq!(app_st, StatusCode::OK, "{approved_detail}");
    assert_eq!(
        approved_detail["improvement"]["status"],
        "promotion_approved"
    );
    assert!(!approved_detail["improvement"]["fde_proposal_id"].is_null());

    let (prom_st, promoted_detail) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/promote"),
            json!({}),
            &publisher_hdrs,
        ),
    )
    .await;
    assert_eq!(prom_st, StatusCode::OK, "{promoted_detail}");
    assert_eq!(promoted_detail["improvement"]["status"], "promoted");
    assert_eq!(promoted_detail["improvement"]["promoted_generation"], "2");
    assert_eq!(
        promoted_detail["improvement"]["evidence_separation"]["deployment"]["promoted"],
        true
    );
    assert_eq!(
        promoted_detail["improvement"]["evidence_separation"]["deployment"]["customer_grade"],
        false
    );

    // STEP 6A: Reused simulation fixture object IDs stay strictly 'replay_only_overlap' ('simulation')
    *foundry_state.current_runs.lock().await = vec![json!({
        "runId": Uuid::new_v4(),
        "actor": "intake-worker",
        "reviewer": "independent-reviewer-1",
        "accepted": true,
        "admittedAt": "2026-05-03T08:00:00Z",
        "observedAt": "2026-05-03T08:01:00Z",
        "adjudicatedAt": "2026-05-03T08:05:00Z",
        "state": "completed",
        "attempts": 1,
        "latencyMs": 11.0,
        "object": {"type": "IntakeRequest", "id": "fixture-train-1"},
        "publicationGeneration": "2",
        "workflowRevision": 2
    })];
    let (ov_st, ov_detail) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/verify-outcomes"),
            json!({}),
            &verifier_hdrs,
        ),
    )
    .await;
    assert_eq!(ov_st, StatusCode::OK, "{ov_detail}");
    assert_eq!(ov_detail["improvement"]["status"], "outcome_pending");
    assert_eq!(ov_detail["outcomes"][0]["verdict"], "replay_only_overlap");
    assert_eq!(ov_detail["outcomes"][0]["evidence_class"], "simulation");

    // STEP 6B: Real post-adoption executions + independent reviewer outcomes establish real_readback benefit!
    *foundry_state.previous_runs.lock().await = vec![
        json!({
            "runId": Uuid::new_v4(),
            "actor": "intake-worker",
            "reviewer": "independent-reviewer-1",
            "accepted": false,
            "admittedAt": "2026-05-01T08:00:00Z",
            "observedAt": "2026-05-01T08:01:00Z",
            "adjudicatedAt": "2026-05-01T09:00:00Z",
            "state": "completed",
            "attempts": 2,
            "latencyMs": 45.0,
            "object": {"type": "IntakeRequest", "id": "live-intake-201"},
            "publicationGeneration": "1",
            "workflowRevision": 1
        }),
        json!({
            "runId": Uuid::new_v4(),
            "actor": "intake-worker",
            "reviewer": "independent-reviewer-2",
            "accepted": true,
            "admittedAt": "2026-05-01T08:10:00Z",
            "observedAt": "2026-05-01T08:11:00Z",
            "adjudicatedAt": "2026-05-01T09:10:00Z",
            "state": "completed",
            "attempts": 1,
            "latencyMs": 32.0,
            "object": {"type": "IntakeRequest", "id": "live-intake-202"},
            "publicationGeneration": "1",
            "workflowRevision": 1
        }),
    ];
    *foundry_state.current_runs.lock().await = vec![
        json!({
            "runId": Uuid::new_v4(),
            "actor": "intake-worker",
            "reviewer": "independent-reviewer-1",
            "accepted": true,
            "admittedAt": "2026-05-03T09:00:00Z",
            "observedAt": "2026-05-03T09:00:20Z",
            "adjudicatedAt": "2026-05-03T09:15:00Z",
            "state": "completed",
            "attempts": 1,
            "latencyMs": 10.0,
            "object": {"type": "IntakeRequest", "id": "live-intake-201"},
            "publicationGeneration": "2",
            "workflowRevision": 2
        }),
        json!({
            "runId": Uuid::new_v4(),
            "actor": "intake-worker",
            "reviewer": "independent-reviewer-2",
            "accepted": true,
            "admittedAt": "2026-05-03T09:05:00Z",
            "observedAt": "2026-05-03T09:05:15Z",
            "adjudicatedAt": "2026-05-03T09:20:00Z",
            "state": "completed",
            "attempts": 1,
            "latencyMs": 11.0,
            "object": {"type": "IntakeRequest", "id": "live-intake-202"},
            "publicationGeneration": "2",
            "workflowRevision": 2
        }),
    ];

    let (ben_st, ben_detail) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp_id}/verify-outcomes"),
            json!({}),
            &verifier_hdrs,
        ),
    )
    .await;
    assert_eq!(ben_st, StatusCode::OK, "{ben_detail}");
    assert_eq!(
        ben_detail["improvement"]["status"],
        "outcome_verified_benefit"
    );
    let latest_outcome = ben_detail["outcomes"].as_array().unwrap().last().unwrap();
    assert_eq!(latest_outcome["verdict"], "verified_benefit");
    assert_eq!(latest_outcome["evidence_class"], "real_readback");
    assert_eq!(latest_outcome["paired_object_count"], 2);
    assert_eq!(latest_outcome["fixes_count"], 1);
    assert_eq!(latest_outcome["regressions_count"], 0);
    // Explicit 3-way evidence separation verified:
    let sep = &ben_detail["improvement"]["evidence_separation"];
    assert_eq!(sep["simulation"]["evidence_class"], "simulation");
    assert_eq!(sep["simulation"]["proves_live_benefit"], false);
    assert_eq!(sep["real_readback"]["evidence_class"], "real_readback");
    assert_eq!(sep["real_readback"]["verdict"], "verified_benefit");
    assert_eq!(sep["deployment"]["evidence_class"], "deployment");
    assert_eq!(sep["deployment"]["promoted_generation"], "2");

    // STEP 7: Subsequent Cycle Where Post-Adoption Independent Outcomes Regress ->
    // Deterministically Triggers Guarded Regression Response (Quarantine + Four-Eyes Rollback FDE Proposal, Zero Silent Mutation)
    *foundry_state.current_runs.lock().await = vec![json!({
        "runId": Uuid::new_v4(),
        "workflowRevision": 2,
        "publicationGeneration": "2",
        "state": "completed",
        "accepted": false,
        "attempts": 2,
        "latencyMs": 25.0,
        "steps": [{"position": 1, "state": "completed"}]
    })];
    let single_step_candidate = vec![json!({
        "name": "AssignTriageQueue",
        "action": "AssignTriageQueue",
        "input": {"intake": {"object": true}}
    })];
    let (d2_st, d2_detail) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/workflow-improvements/diagnose",
            json!({
                "mcp_server_id": server_a.id,
                "ontology": "MDNCompany",
                "workflow_id": workflow_id,
                "session_id": intake_session.id,
                "catalog": [{
                    "name": "aggressive_direct_queue_fix",
                    "issue": "business_rejected",
                    "kind": "deterministic_workflow",
                    "requires_training": false,
                    "steps": single_step_candidate
                }]
            }),
            &proposer_hdrs,
        ),
    )
    .await;
    assert_eq!(d2_st, StatusCode::OK, "{d2_detail}");
    let imp2_id = d2_detail["improvement"]["id"].as_str().unwrap();

    let (t2_st, t2_detail) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp2_id}/trials"),
            json!({"cases": paired_intake_trial_cases()}),
            &evaluator_hdrs,
        ),
    )
    .await;
    assert_eq!(t2_st, StatusCode::OK, "{t2_detail}");
    let t2_id = t2_detail["improvement"]["active_trial_id"].clone();
    let t2_cand_dig = t2_detail["improvement"]["winning_candidate_digest"].clone();
    let t2_rec_dig = t2_detail["trials"][0]["foundry_receipt_digest"].clone();

    let (a2_st, _) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp2_id}/approve-promotion"),
            json!({
                "trial_id": t2_id,
                "winning_variant": "aggressive_direct_queue_fix",
                "winning_candidate_digest": t2_cand_dig,
                "foundry_receipt_digest": t2_rec_dig
            }),
            &approver_hdrs,
        ),
    )
    .await;
    assert_eq!(a2_st, StatusCode::OK);
    let (p2_st, _) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp2_id}/promote"),
            json!({}),
            &publisher_hdrs,
        ),
    )
    .await;
    assert_eq!(p2_st, StatusCode::OK);

    // Record post-adoption regression on generation "3" (accepted: true -> false + execution failure)
    let promo_calls_before_regression = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|(t, _)| t == "ontology_promote_workflow_graph")
        .count();
    *foundry_state.previous_runs.lock().await = vec![json!({
        "runId": Uuid::new_v4(),
        "actor": "intake-worker",
        "reviewer": "independent-reviewer-3",
        "accepted": true,
        "admittedAt": "2026-05-02T08:00:00Z",
        "observedAt": "2026-05-02T08:00:10Z",
        "adjudicatedAt": "2026-05-02T09:00:00Z",
        "state": "completed",
        "attempts": 1,
        "latencyMs": 12.0,
        "object": {"type": "IntakeRequest", "id": "live-intake-301"},
        "publicationGeneration": "2",
        "workflowRevision": 2
    })];
    *foundry_state.current_runs.lock().await = vec![
        json!({
            "runId": Uuid::new_v4(),
            "actor": "intake-worker",
            "reviewer": "independent-reviewer-3",
            "accepted": false,
            "admittedAt": "2026-05-04T09:00:00Z",
            "observedAt": "2026-05-04T09:00:20Z",
            "adjudicatedAt": "2026-05-04T09:30:00Z",
            "state": "completed",
            "attempts": 1,
            "latencyMs": 15.0,
            "object": {"type": "IntakeRequest", "id": "live-intake-301"},
            "publicationGeneration": "3",
            "workflowRevision": 3
        }),
        json!({
            "runId": Uuid::new_v4(),
            "actor": "intake-worker",
            "accepted": null,
            "admittedAt": "2026-05-04T09:10:00Z",
            "observedAt": "2026-05-04T09:10:05Z",
            "state": "failed",
            "attempts": 1,
            "latencyMs": 20.0,
            "object": {"type": "IntakeRequest", "id": "live-intake-302"},
            "publicationGeneration": "3",
            "workflowRevision": 3
        }),
    ];

    let (reg_st, reg_detail) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/workflow-improvements/{imp2_id}/verify-outcomes"),
            json!({}),
            &verifier_hdrs,
        ),
    )
    .await;
    assert_eq!(reg_st, StatusCode::OK, "{reg_detail}");
    assert_eq!(
        reg_detail["improvement"]["status"],
        "regression_quarantined"
    );
    assert_eq!(
        reg_detail["improvement"]["regression_response"]["quarantine_active"],
        true
    );
    assert_eq!(
        reg_detail["improvement"]["regression_response"]["silent_mutation_performed"],
        false
    );
    assert_eq!(
        reg_detail["improvement"]["evidence_separation"]["deployment"]["quarantine_status"],
        "quarantined_rollback_proposed"
    );
    let rollback_prop_id = reg_detail["improvement"]["rollback_fde_proposal_id"]
        .as_str()
        .expect("rollback_fde_proposal_id must be created");

    // Verify ZERO silent Foundry promotion/mutation occurred during guarded regression response!
    let promo_calls_after_regression = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|(t, _)| t == "ontology_promote_workflow_graph")
        .count();
    assert_eq!(
        promo_calls_before_regression, promo_calls_after_regression,
        "guarded regression response must never silently mutate Foundry publications"
    );

    // Verify the drafted rollback FDE proposal enforces four-eyes human review (proposer cannot self-approve, independent approver can!)
    let (rb_self_st, rb_self_view) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/fde/proposals/{rollback_prop_id}"),
            json!({}),
            &proposer_hdrs,
        ),
    )
    .await;
    assert_eq!(rb_self_st, StatusCode::OK, "{rb_self_view}");
    assert_eq!(rb_self_view["status"], "awaiting_human_approval");
    assert_eq!(rb_self_view["viewer_can_approve"], false);

    let (rb_ind_st, rb_ind_view) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/fde/proposals/{rollback_prop_id}"),
            json!({}),
            &approver_hdrs,
        ),
    )
    .await;
    assert_eq!(rb_ind_st, StatusCode::OK, "{rb_ind_view}");
    assert_eq!(rb_ind_view["viewer_can_approve"], true);

    // STEP 8: Cross-Tenant NOSUPERUSER NOBYPASSRLS Isolation Verification
    let (list_b_st, list_b) = request_value(
        app_b.clone(),
        json_request_with_headers(
            "GET",
            "/api/evolve/workflow-improvements",
            json!({}),
            &proposer_hdrs,
        ),
    )
    .await;
    assert_eq!(list_b_st, StatusCode::OK);
    assert!(list_b.as_array().unwrap().is_empty());

    let (get_b_st, _) = request_value(
        app_b.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/evolve/workflow-improvements/{imp_id}"),
            json!({}),
            &proposer_hdrs,
        ),
    )
    .await;
    assert_eq!(get_b_st, StatusCode::NOT_FOUND);

    // Direct SQL counts on Tenant B's NOBYPASSRLS pool MUST be 0 across all 3 tables,
    // and cross-tenant INSERT for tenant_a on pool_b MUST be rejected by PostgreSQL RLS WITH CHECK!
    for table in [
        "evolve_workflow_improvements",
        "evolve_workflow_improvement_trials",
        "evolve_workflow_improvement_outcomes",
    ] {
        let count_b: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&pool_b)
            .await
            .expect("count on pool_b");
        assert_eq!(
            count_b, 0,
            "Tenant B NOBYPASSRLS pool must see 0 rows in {table}"
        );

        let count_a: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&pool_a)
            .await
            .expect("count on pool_a");
        assert!(
            count_a >= 2,
            "Tenant A NOBYPASSRLS pool must see its rows in {table}"
        );
    }

    let cross_tenant_insert = sqlx::query(
        "INSERT INTO evolve_workflow_improvements (
            id, tenant_id, team_id, mcp_server_id, ontology, owner_scope, workflow_id,
            target_type, base_revision, expected_generation, release_digest, base_body_digest,
            allow_training, status, version, proposer_subject
         ) VALUES (
            $1, $2, $3, $4, 'MDNCompany', 'org:intake-ops', 'wf', 'IntakeRequest',
            1, '1', $5, $5, FALSE, 'diagnosed', 1, 'attacker'
         )",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_a)
    .bind(team_a.id)
    .bind(server_a.id)
    .bind(MOCK_INTAKE_RELEASE)
    .execute(&pool_b)
    .await;
    assert!(
        cross_tenant_insert.is_err(),
        "PostgreSQL FORCE RLS WITH CHECK must reject cross-tenant INSERT under NOSUPERUSER NOBYPASSRLS"
    );

    pool_a.close().await;
    pool_b.close().await;
    let _ = sqlx::raw_sql(&format!(
        "REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {runtime_role};
         REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public FROM {runtime_role};
         REVOKE USAGE ON SCHEMA public FROM {runtime_role};
         DROP ROLE {runtime_role};"
    ))
    .execute(&admin_pool)
    .await;
    admin_pool.close().await;
    foundry_handle.abort();
}
