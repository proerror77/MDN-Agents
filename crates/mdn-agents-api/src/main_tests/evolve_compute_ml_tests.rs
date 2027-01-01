use std::collections::HashMap;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axum::http::HeaderMap as AxumHeaderMap;
use axum::response::IntoResponse;
use axum::routing::{get, post, put};
use flate2::{Compression, write::GzEncoder};
use sha2::{Digest, Sha256};

use super::*;

const MOCK_FOUNDRY_BEARER: &str = "foundry-compute-ml-test-token-v020";

fn all_compute_ml_tool_allowlist() -> Value {
    let mut tools: Vec<&str> = crate::foundry_compute_ml::FOUNDRY_COMPUTE_ML_ALL_TOOLS.to_vec();
    tools.push(crate::foundry_bridge::FOUNDRY_TOOL_LIST_RESOURCES);
    json!(tools)
}

fn mock_active_ontology_release_digest() -> String {
    "4".repeat(64)
}

fn build_test_ustar_gzip_archive(entries: &[(&str, &[u8])]) -> (Vec<u8>, String) {
    let mut tar_bytes = Vec::new();
    for &(name, data) in entries {
        let mut header = [0u8; 512];
        let name_bytes = name.as_bytes();
        header[..name_bytes.len()].copy_from_slice(name_bytes);
        header[100..108].copy_from_slice(b"0000644\0");
        header[108..116].copy_from_slice(b"0000000\0");
        header[116..124].copy_from_slice(b"0000000\0");
        let size_octal = format!("{:011o}\0", data.len());
        header[124..136].copy_from_slice(size_octal.as_bytes());
        header[136..148].copy_from_slice(b"00000000000\0");
        header[148..156].copy_from_slice(b"        ");
        header[156] = b'0';
        header[257..263].copy_from_slice(b"ustar\0");
        header[263..265].copy_from_slice(b"00");
        let checksum: u64 = header.iter().map(|&b| b as u64).sum();
        let chk_octal = format!("{checksum:06o}\0 ");
        header[148..156].copy_from_slice(chk_octal.as_bytes());
        tar_bytes.extend_from_slice(&header);
        tar_bytes.extend_from_slice(data);
        let pad = (512 - (data.len() % 512)) % 512;
        tar_bytes.extend(std::iter::repeat_n(0u8, pad));
    }
    tar_bytes.extend(std::iter::repeat_n(0u8, 1024));

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&tar_bytes).unwrap();
    let gz_bytes = encoder.finish().unwrap();
    let digest = hex::encode(Sha256::digest(&gz_bytes));
    (gz_bytes, digest)
}

type HoldoutPauseHook =
    Arc<tokio::sync::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>>;

#[derive(Clone)]
struct MockFoundryComputeState {
    expected_bearer: String,
    expected_ontology: String,
    expected_org: String,
    active_ontology_release: String,
    inference_ep_id: Uuid,
    endpoints: Arc<tokio::sync::Mutex<Vec<Value>>>,
    training_runs: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    model_artifacts: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    invocations: Arc<tokio::sync::Mutex<HashMap<Uuid, Value>>>,
    idempotency_index: Arc<tokio::sync::Mutex<HashMap<String, Uuid>>>,
    bundles: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    bundle_evaluations: Arc<tokio::sync::Mutex<HashMap<String, Vec<Value>>>>,
    ontology_required_policies: Arc<tokio::sync::Mutex<Vec<Value>>>,
    bindings: Arc<tokio::sync::Mutex<Vec<Value>>>,
    outcomes: Arc<tokio::sync::Mutex<Vec<Value>>>,
    outcome_summary_override: Arc<tokio::sync::Mutex<Option<Value>>>,
    calls: Arc<tokio::sync::Mutex<Vec<(String, Value)>>>,
    training_invoke_count: Arc<AtomicUsize>,
    holdout_invoke_count: Arc<AtomicUsize>,
    // Fault injection toggles for crash-recovery & negative adversarial tests
    fail_next_get_training_invocation: Arc<AtomicBool>,
    fail_next_get_holdout_invocation: Arc<AtomicBool>,
    fail_next_register_model_artifact: Arc<AtomicBool>,
    return_unknown_for_training_once: Arc<AtomicBool>,
    reconcile_via_training_run: Arc<AtomicBool>,
    spoof_model_artifact_digest_on_readback: Arc<AtomicBool>,
    spoof_holdout_echo_digest: Arc<AtomicBool>,
    omit_holdout_sample_count: Arc<AtomicBool>,
    omit_holdout_safety_score: Arc<AtomicBool>,
    force_training_split_leakage: Arc<AtomicBool>,
    fail_bundle_gate: Arc<AtomicBool>,
    probe_reported_digest_override: Arc<tokio::sync::Mutex<Option<String>>>,
    fail_rollback_probe: Arc<AtomicBool>,
    inject_cross_scope_outcome: Arc<AtomicBool>,
    optimizer_mode: Arc<AtomicBool>,
    pause_on_holdout: HoldoutPauseHook,
}

impl MockFoundryComputeState {
    fn new(
        training_ep_id: Uuid,
        inference_ep_id: Uuid,
        baseline_artifact_id: &str,
        baseline_digest: &str,
        optimizer_mode: bool,
    ) -> Self {
        let train_kind = if optimizer_mode {
            "optimizer"
        } else {
            "gpu_compute"
        };
        let infer_kind = if optimizer_mode {
            "optimizer"
        } else {
            "ml_model"
        };
        let model_name = if optimizer_mode {
            "route-optimizer"
        } else {
            "fwa-risk-scorer"
        };
        let initial_binding_id = "bind-baseline-v0".to_string();
        let initial_binding = json!({
            "id": initial_binding_id,
            "sequence": 1,
            "endpointId": inference_ep_id,
            "endpointRid": foundry_compute_endpoint_rid(inference_ep_id),
            "endpointName": "infer-prod",
            "endpointVersion": "1.0.0",
            "modelArtifactId": baseline_artifact_id,
            "modelArtifactRid": foundry_model_artifact_rid(baseline_digest).unwrap(),
            "artifactDigest": baseline_digest,
            "modelName": model_name,
            "modelVersion": "0.9.0",
            "bindingStatus": "active",
            "previousBindingId": Value::Null,
            "bundleDigest": Value::Null,
            "apolloDeliveryId": Value::Null,
            "reloadReceipt": Value::Null,
            "reason": "initial production baseline",
            "boundBy": "seed-admin",
            "boundAt": "2026-12-01T00:00:00Z"
        });
        let endpoints = vec![
            json!({
                "id": training_ep_id,
                "rid": foundry_compute_endpoint_rid(training_ep_id),
                "owner": "org-alpha",
                "ontology": "RiskOps",
                "name": "gpu-trainer",
                "version": "1.0.0",
                "kind": train_kind,
                "executionMode": "async_callback",
                "reloadUrl": Value::Null,
                "healthUrl": Value::Null,
                "requireVerifiedReload": false,
                "configDigest": "1".repeat(64),
                "status": "active",
                "activeModelBinding": Value::Null
            }),
            json!({
                "id": inference_ep_id,
                "rid": foundry_compute_endpoint_rid(inference_ep_id),
                "owner": "org-alpha",
                "ontology": "RiskOps",
                "name": "infer-prod",
                "version": "1.0.0",
                "kind": infer_kind,
                "executionMode": "sync",
                "reloadUrl": "https://infer-prod.internal/reload",
                "healthUrl": "https://infer-prod.internal/health",
                "requireVerifiedReload": true,
                "configDigest": "2".repeat(64),
                "status": "active",
                "activeModelBinding": {
                    "bindingId": initial_binding_id,
                    "modelArtifactId": baseline_artifact_id,
                    "artifactDigest": baseline_digest,
                    "modelName": model_name,
                    "modelVersion": "0.9.0",
                    "bundleDigest": Value::Null,
                    "apolloDeliveryId": Value::Null,
                    "boundBy": "seed-admin",
                    "boundAt": "2026-12-01T00:00:00Z"
                }
            }),
        ];
        let mut artifacts = HashMap::new();
        artifacts.insert(
            baseline_artifact_id.to_string(),
            json!({
                "id": baseline_artifact_id,
                "rid": foundry_model_artifact_rid(baseline_digest).unwrap(),
                "artifactDigest": baseline_digest,
                "modelName": model_name,
                "modelVersion": "0.9.0",
                "artifactKind": if optimizer_mode { "optimizer_package" } else { "weights_bundle" },
                "artifactUri": format!("oci://registry.internal/{model_name}@sha256:{baseline_digest}"),
                "trainingRunId": "tr-baseline-v0",
                "evalSummary": { "auc": 0.78, "route_cost": 120.0, "mae": 0.10 },
                "metadata": {},
                "createdBy": "seed-admin",
                "createdAt": "2026-12-01T00:00:00Z"
            }),
        );
        Self {
            expected_bearer: MOCK_FOUNDRY_BEARER.to_string(),
            expected_ontology: "RiskOps".to_string(),
            expected_org: "org-alpha".to_string(),
            active_ontology_release: mock_active_ontology_release_digest(),
            inference_ep_id,
            endpoints: Arc::new(tokio::sync::Mutex::new(endpoints)),
            training_runs: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            model_artifacts: Arc::new(tokio::sync::Mutex::new(artifacts)),
            invocations: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            idempotency_index: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            bundles: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            bundle_evaluations: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            // Default to empty ontology-wide policies, matching real MDN-Foundry v0.20.0!
            ontology_required_policies: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            bindings: Arc::new(tokio::sync::Mutex::new(vec![initial_binding])),
            outcomes: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            outcome_summary_override: Arc::new(tokio::sync::Mutex::new(None)),
            calls: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            training_invoke_count: Arc::new(AtomicUsize::new(0)),
            holdout_invoke_count: Arc::new(AtomicUsize::new(0)),
            fail_next_get_training_invocation: Arc::new(AtomicBool::new(false)),
            fail_next_get_holdout_invocation: Arc::new(AtomicBool::new(false)),
            fail_next_register_model_artifact: Arc::new(AtomicBool::new(false)),
            return_unknown_for_training_once: Arc::new(AtomicBool::new(false)),
            reconcile_via_training_run: Arc::new(AtomicBool::new(false)),
            spoof_model_artifact_digest_on_readback: Arc::new(AtomicBool::new(false)),
            spoof_holdout_echo_digest: Arc::new(AtomicBool::new(false)),
            omit_holdout_sample_count: Arc::new(AtomicBool::new(false)),
            omit_holdout_safety_score: Arc::new(AtomicBool::new(false)),
            force_training_split_leakage: Arc::new(AtomicBool::new(false)),
            fail_bundle_gate: Arc::new(AtomicBool::new(false)),
            probe_reported_digest_override: Arc::new(tokio::sync::Mutex::new(None)),
            fail_rollback_probe: Arc::new(AtomicBool::new(false)),
            inject_cross_scope_outcome: Arc::new(AtomicBool::new(false)),
            optimizer_mode: Arc::new(AtomicBool::new(optimizer_mode)),
            pause_on_holdout: Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    async fn active_binding_digest(&self) -> Option<String> {
        self.bindings
            .lock()
            .await
            .iter()
            .find(|b| b.get("bindingStatus").and_then(Value::as_str) == Some("active"))
            .and_then(|b| b.get("artifactDigest").and_then(Value::as_str))
            .map(ToString::to_string)
    }
}

async fn mock_foundry_compute_mcp(
    State(st): State<MockFoundryComputeState>,
    headers: AxumHeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if auth != format!("Bearer {}", st.expected_bearer) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "Unauthorized bearer token" })),
        )
            .into_response();
    }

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
                    "serverInfo": { "name": "mdn-foundry-v020-mock", "version": "0.20.0" }
                }
            }))
            .into_response();
            resp.headers_mut().insert(
                "mcp-session-id",
                axum::http::HeaderValue::from_static("foundry-ml-sess-1"),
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

            // Verify wire-level pinned_ontology & pinned_organization_id on every ontology_* tool call!
            assert_eq!(
                args.get("_ontology").and_then(Value::as_str),
                Some(st.expected_ontology.as_str()),
                "tool {tool} missing _ontology pin"
            );
            assert_eq!(
                args.get("_organization").and_then(Value::as_str),
                Some(st.expected_org.as_str()),
                "tool {tool} missing _organization pin"
            );

            st.calls.lock().await.push((tool.clone(), args.clone()));

            let tool_result: Result<Value, String> = match tool.as_str() {
                "ontology_list_resources" => Ok(json!({
                    "ontology": st.expected_ontology,
                    "ontologyRelease": st.active_ontology_release,
                    "items": []
                })),
                "ontology_list_compute_endpoints" => {
                    Ok(json!({ "items": st.endpoints.lock().await.clone() }))
                }
                "ontology_register_training_run" => {
                    let tr_id = Uuid::new_v4().to_string();
                    let rec = json!({
                        "id": tr_id,
                        "rid": format!("rid.mdn.foundry.main.training-run.{tr_id}"),
                        "modelName": args["modelName"],
                        "targetVersion": args["targetVersion"],
                        "datasetSnapshotDigest": args.get("datasetSnapshotDigest").cloned().unwrap_or(Value::Null),
                        "hyperparameters": args.get("hyperparameters").cloned().unwrap_or(json!({})),
                        "metrics": args.get("metrics").cloned().unwrap_or(json!({})),
                        "computeEndpointName": args.get("computeEndpointName").cloned().unwrap_or(Value::Null),
                        "invocationId": args.get("invocationId").cloned().unwrap_or(Value::Null),
                        "status": args.get("status").and_then(Value::as_str).unwrap_or("running"),
                        "error": Value::Null,
                        "metadata": args.get("metadata").cloned().unwrap_or(json!({})),
                        "createdBy": "evolve-worker",
                        "createdAt": Utc::now().to_rfc3339(),
                    });
                    st.training_runs
                        .lock()
                        .await
                        .insert(tr_id.clone(), rec.clone());
                    Ok(rec)
                }
                "ontology_complete_training_run" => {
                    let tr_id = args["trainingRunId"].as_str().unwrap().to_string();
                    let mut runs = st.training_runs.lock().await;
                    let entry = runs.get_mut(&tr_id).expect("training run exists");
                    let cur_status = entry["status"].as_str().unwrap_or("running");
                    if matches!(cur_status, "succeeded" | "failed" | "cancelled") {
                        Err(format!(
                            "Conflict: Training run \"{tr_id}\" is already terminal ({cur_status})"
                        ))
                    } else {
                        entry["status"] = args["status"].clone();
                        if let Some(m) = args.get("metrics") {
                            entry["metrics"] = m.clone();
                        }
                        if let Some(e) = args.get("error") {
                            entry["error"] = e.clone();
                        }
                        Ok(entry.clone())
                    }
                }
                "ontology_get_training_run" => {
                    let tr_id = args["trainingRunId"].as_str().unwrap();
                    st.training_runs
                        .lock()
                        .await
                        .get(tr_id)
                        .cloned()
                        .ok_or_else(|| format!("training run {tr_id} not found"))
                }
                "ontology_invoke_compute_endpoint" => {
                    let endpoint_id =
                        Uuid::parse_str(args["endpointId"].as_str().unwrap()).unwrap();
                    let idem_key = args
                        .get("idempotencyKey")
                        .and_then(Value::as_str)
                        .map(ToString::to_string);
                    if let Some(ref key) = idem_key
                        && let Some(&existing_id) = st.idempotency_index.lock().await.get(key)
                    {
                        let existing = st
                            .invocations
                            .lock()
                            .await
                            .get(&existing_id)
                            .cloned()
                            .unwrap();
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "content": [{ "type": "text", "text": existing.to_string() }] }
                        }))
                        .into_response();
                    }
                    let inv_id = Uuid::new_v4();
                    let input = args.get("input").cloned().unwrap_or(json!({}));
                    let op = input.get("op").and_then(Value::as_str).unwrap_or("unknown");

                    if op == "train" || op == "optimize" {
                        st.training_invoke_count.fetch_add(1, Ordering::SeqCst);
                        let round_num = input["roundNumber"].as_i64().unwrap_or(1);
                        let tr_id = input["trainingRunId"]
                            .as_str()
                            .unwrap_or("tr-0")
                            .to_string();
                        let model_name = input["modelName"].as_str().unwrap_or("model").to_string();
                        let target_ver = input["targetVersion"]
                            .as_str()
                            .unwrap_or("1.0.1")
                            .to_string();
                        let digest = hex::encode(Sha256::digest(
                            format!(
                                "weights:{model_name}:{target_ver}:r{round_num}:{}",
                                input["hyperparameters"]
                            )
                            .as_bytes(),
                        ));
                        let leaked_snap = if st.force_training_split_leakage.load(Ordering::SeqCst)
                        {
                            "snap-holdout-frozen-001"
                        } else {
                            input
                                .get("datasetSnapshotDigest")
                                .and_then(Value::as_str)
                                .unwrap_or("snap-train-001")
                        };
                        let result_payload = json!({
                            "artifactDigest": digest,
                            "artifactUri": format!("oci://registry.internal/{model_name}@sha256:{digest}"),
                            "modelName": model_name,
                            "modelVersion": target_ver,
                            "trainingRunId": tr_id,
                            "datasetSnapshotDigest": leaked_snap,
                            "trainingCostUsd": 1.25,
                            "metrics": { "train_loss": 0.25 - (round_num as f64) * 0.04 }
                        });
                        if st.reconcile_via_training_run.load(Ordering::SeqCst)
                            && let Some(tr) = st.training_runs.lock().await.get_mut(&tr_id)
                        {
                            tr["status"] = json!("succeeded");
                            tr["metadata"]["result"] = result_payload.clone();
                        }
                        let initial_status = if st
                            .return_unknown_for_training_once
                            .swap(false, Ordering::SeqCst)
                        {
                            "unknown"
                        } else {
                            "running"
                        };
                        let settled_inv = json!({
                            "id": inv_id,
                            "invocationId": inv_id,
                            "endpointId": endpoint_id,
                            "endpointRid": foundry_compute_endpoint_rid(endpoint_id),
                            "status": if initial_status == "unknown" { "unknown" } else { "succeeded" },
                            "idempotencyKey": idem_key,
                            "durationMs": 140.0,
                            "result": if initial_status == "unknown" { Value::Null } else { result_payload },
                            "error": Value::Null
                        });
                        st.invocations.lock().await.insert(inv_id, settled_inv);
                        if let Some(key) = idem_key.clone() {
                            st.idempotency_index.lock().await.insert(key, inv_id);
                        }
                        Ok(json!({
                            "id": inv_id,
                            "invocationId": inv_id,
                            "endpointId": endpoint_id,
                            "endpointRid": foundry_compute_endpoint_rid(endpoint_id),
                            "status": initial_status,
                            "idempotencyKey": idem_key,
                            "durationMs": 10.0,
                            "result": Value::Null,
                            "error": Value::Null
                        }))
                    } else {
                        // Holdout evaluation
                        st.holdout_invoke_count.fetch_add(1, Ordering::SeqCst);
                        let is_baseline = input
                            .get("isBaseline")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        if !is_baseline {
                            let pause_pair = st.pause_on_holdout.lock().await.take();
                            if let Some((entered, proceed)) = pause_pair {
                                entered.notify_one();
                                proceed.notified().await;
                            }
                        }
                        let round_num = input
                            .get("roundNumber")
                            .and_then(Value::as_i64)
                            .unwrap_or(0);
                        let model_digest = input["modelArtifactDigest"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string();
                        let echoed_digest = if !is_baseline
                            && st.spoof_holdout_echo_digest.load(Ordering::SeqCst)
                        {
                            "f".repeat(64)
                        } else {
                            model_digest.clone()
                        };
                        let holdout_snap = input["holdoutSnapshotDigest"]
                            .as_str()
                            .unwrap_or("snap-holdout-frozen-001");
                        let opt_mode = st.optimizer_mode.load(Ordering::SeqCst);
                        let mut result_payload = if opt_mode {
                            let route_cost = if is_baseline {
                                120.0
                            } else {
                                115.0 - (round_num as f64) * 12.0
                            };
                            let inf_cost = if is_baseline {
                                0.050
                            } else {
                                (0.048 - (round_num as f64) * 0.010).max(0.01)
                            };
                            json!({
                                "modelArtifactDigest": echoed_digest,
                                "holdoutSnapshotDigest": holdout_snap,
                                "sampleCount": 500,
                                "evalCostUsd": 0.20,
                                "metrics": {
                                    "route_cost": route_cost,
                                    "safetyScore": 1.0,
                                    "latencyMs": 32.0,
                                    "inferenceCostUsd": inf_cost
                                }
                            })
                        } else {
                            let auc = if is_baseline {
                                0.78
                            } else {
                                0.80 + (round_num as f64) * 0.035
                            };
                            json!({
                                "modelArtifactDigest": echoed_digest,
                                "holdoutSnapshotDigest": holdout_snap,
                                "sampleCount": 1000,
                                "evalCostUsd": 0.25,
                                "metrics": {
                                    "auc": auc,
                                    "safetyScore": 1.0,
                                    "latencyMs": 18.5,
                                    "inferenceCostUsd": 0.002
                                }
                            })
                        };
                        if !is_baseline && st.omit_holdout_sample_count.load(Ordering::SeqCst) {
                            result_payload
                                .as_object_mut()
                                .unwrap()
                                .remove("sampleCount");
                        }
                        if !is_baseline && st.omit_holdout_safety_score.load(Ordering::SeqCst) {
                            result_payload["metrics"]
                                .as_object_mut()
                                .unwrap()
                                .remove("safetyScore");
                        }
                        let settled_inv = json!({
                            "id": inv_id,
                            "invocationId": inv_id,
                            "endpointId": endpoint_id,
                            "endpointRid": foundry_compute_endpoint_rid(endpoint_id),
                            "status": "succeeded",
                            "idempotencyKey": idem_key,
                            "servedModelArtifactDigest": echoed_digest,
                            "servedDigestMismatch": false,
                            "durationMs": 22.0,
                            "result": result_payload,
                            "error": Value::Null
                        });
                        st.invocations
                            .lock()
                            .await
                            .insert(inv_id, settled_inv.clone());
                        if let Some(key) = idem_key.clone() {
                            st.idempotency_index.lock().await.insert(key, inv_id);
                        }
                        // Return running first when we want to exercise crash recovery mid-holdout
                        if !is_baseline
                            && st.fail_next_get_holdout_invocation.load(Ordering::SeqCst)
                        {
                            Ok(json!({
                                "id": inv_id,
                                "invocationId": inv_id,
                                "endpointId": endpoint_id,
                                "status": "running",
                                "idempotencyKey": idem_key,
                                "result": Value::Null,
                                "error": Value::Null
                            }))
                        } else {
                            Ok(settled_inv)
                        }
                    }
                }
                "ontology_get_compute_invocation" => {
                    let inv_id = Uuid::parse_str(args["invocationId"].as_str().unwrap()).unwrap();
                    let inv = st.invocations.lock().await.get(&inv_id).cloned();
                    let is_holdout = inv
                        .as_ref()
                        .and_then(|v| v.get("idempotencyKey").and_then(Value::as_str))
                        .is_some_and(|k| k.ends_with(":holdout"));
                    if !is_holdout
                        && st
                            .fail_next_get_training_invocation
                            .swap(false, Ordering::SeqCst)
                    {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({ "error": "simulated transient crash mid-training-poll" })),
                        )
                            .into_response();
                    }
                    if is_holdout
                        && st
                            .fail_next_get_holdout_invocation
                            .swap(false, Ordering::SeqCst)
                    {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({ "error": "simulated transient crash mid-holdout-poll" })),
                        )
                            .into_response();
                    }
                    inv.ok_or_else(|| format!("invocation {inv_id} not found"))
                }
                "ontology_reconcile_compute_invocation" => {
                    let inv_id = Uuid::parse_str(args["invocationId"].as_str().unwrap()).unwrap();
                    let mut invs = st.invocations.lock().await;
                    let entry = invs.get_mut(&inv_id).expect("invocation exists");
                    entry["status"] = args["status"].clone();
                    if let Some(res) = args.get("result") {
                        entry["result"] = res.clone();
                    }
                    if let Some(err) = args.get("error") {
                        entry["error"] = err.clone();
                    }
                    Ok(entry.clone())
                }
                "ontology_register_model_artifact" => {
                    if st
                        .fail_next_register_model_artifact
                        .swap(false, Ordering::SeqCst)
                    {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({ "error": "simulated transient 503 at register_model_artifact" })),
                        )
                            .into_response();
                    }
                    let art_id = Uuid::new_v4().to_string();
                    let digest = args["artifactDigest"]
                        .as_str()
                        .unwrap()
                        .to_ascii_lowercase();
                    let rec = json!({
                        "id": art_id,
                        "rid": foundry_model_artifact_rid(&digest).unwrap(),
                        "artifactDigest": digest,
                        "modelName": args["modelName"],
                        "modelVersion": args["modelVersion"],
                        "artifactKind": args["artifactKind"],
                        "artifactUri": args["artifactUri"],
                        "trainingRunId": args.get("trainingRunId").cloned().unwrap_or(Value::Null),
                        "evalSummary": args.get("evalSummary").cloned().unwrap_or(json!({})),
                        "metadata": args.get("metadata").cloned().unwrap_or(json!({})),
                        "createdBy": "evolve-worker",
                        "createdAt": Utc::now().to_rfc3339(),
                        "duplicate": false
                    });
                    st.model_artifacts
                        .lock()
                        .await
                        .insert(art_id.clone(), rec.clone());
                    Ok(rec)
                }
                "ontology_get_model_artifact" => {
                    let artifacts = st.model_artifacts.lock().await;
                    let found = if let Some(art_id) = args.get("artifactId").and_then(Value::as_str)
                    {
                        artifacts.get(art_id).cloned()
                    } else if let Some(digest) = args.get("artifactDigest").and_then(Value::as_str)
                    {
                        artifacts
                            .values()
                            .find(|a| {
                                a.get("artifactDigest").and_then(Value::as_str) == Some(digest)
                            })
                            .cloned()
                    } else {
                        None
                    };
                    match found {
                        Some(mut art) => {
                            if st
                                .spoof_model_artifact_digest_on_readback
                                .load(Ordering::SeqCst)
                                && art["id"].as_str() != Some("art-baseline-v0")
                            {
                                art["artifactDigest"] = json!("9".repeat(64));
                            }
                            Ok(art)
                        }
                        None => Err("model artifact not found".to_string()),
                    }
                }
                "ontology_create_candidate_bundle" => {
                    let requested_release = args
                        .get("ontologyRelease")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if requested_release != st.active_ontology_release {
                        Err(format!(
                            "NotFound: Ontology release '{requested_release}' is unavailable (expected active release '{}')",
                            st.active_ontology_release
                        ))
                    } else {
                        let digest = hex::encode(Sha256::digest(args.to_string().as_bytes()));
                        let model_digest = args
                            .pointer("/externalArtifacts/model_artifact/digest")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        let rec = json!({
                            "bundleDigest": digest,
                            "sequence": 1,
                            "name": args["name"],
                            "ontologyRelease": requested_release,
                            "state": "draft",
                            "createdBy": "evolve-worker",
                            "createdAt": Utc::now().to_rfc3339(),
                            "modelDigest": model_digest,
                            "duplicate": false
                        });
                        st.bundles.lock().await.insert(digest.clone(), rec.clone());
                        Ok(rec)
                    }
                }
                "ontology_record_bundle_evaluation" => {
                    let bundle_digest = args["bundleDigest"].as_str().unwrap().to_string();
                    let eval_rec = json!({
                        "id": Uuid::new_v4().to_string(),
                        "sequence": 1,
                        "bundleDigest": bundle_digest,
                        "policy": args["policy"],
                        "evaluatorKind": args["evaluatorKind"],
                        "evalSuiteDigest": args.get("evalSuiteDigest").cloned().unwrap_or(Value::Null),
                        "passed": args["passed"],
                        "checks": args["checks"],
                        "summary": args.get("summary").cloned().unwrap_or(json!({})),
                        "recordedBy": "evolve-eval-bot",
                        "recordedAt": Utc::now().to_rfc3339()
                    });
                    st.bundle_evaluations
                        .lock()
                        .await
                        .entry(bundle_digest)
                        .or_default()
                        .push(eval_rec.clone());
                    // Contract-exact MDN-Foundry v0.20.0 wrapper envelope!
                    Ok(json!({
                        "evaluation": eval_rec,
                        "bundleState": "evaluated"
                    }))
                }
                "ontology_evaluate_bundle_gate" => {
                    let bundle_digest = args["bundleDigest"].as_str().unwrap().to_string();
                    let Some(bundle) = st.bundles.lock().await.get(&bundle_digest).cloned() else {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "bundle not found" }] }
                        }))
                        .into_response();
                    };
                    let evals = st
                        .bundle_evaluations
                        .lock()
                        .await
                        .get(&bundle_digest)
                        .cloned()
                        .unwrap_or_default();
                    let model_digest = bundle["modelDigest"].as_str().unwrap_or_default();
                    let req_policies: Vec<Value> = if let Some(override_reqs) =
                        args.get("requiredPolicies").and_then(Value::as_array)
                    {
                        override_reqs.clone()
                    } else {
                        st.ontology_required_policies.lock().await.clone()
                    };
                    let force_fail = st.fail_bundle_gate.load(Ordering::SeqCst);
                    let mut policies: Vec<Value> = Vec::new();
                    for req in &req_policies {
                        let (policy_name, req_kind) = match req {
                            Value::String(s) => (s.as_str(), None),
                            Value::Object(m) => (
                                m.get("policy").and_then(Value::as_str).unwrap_or_default(),
                                m.get("evaluatorKind").and_then(Value::as_str),
                            ),
                            _ => ("", None),
                        };
                        let latest = evals
                            .iter()
                            .rev()
                            .find(|e| e.get("policy").and_then(Value::as_str) == Some(policy_name));
                        let (status, eval_val) = if force_fail {
                            ("failed", latest.cloned())
                        } else if let Some(ev) = latest {
                            let kind_ok = req_kind.is_none_or(|k| {
                                ev.get("evaluatorKind").and_then(Value::as_str) == Some(k)
                            });
                            if !kind_ok {
                                ("untrusted", Some(ev.clone()))
                            } else if ev.get("passed").and_then(Value::as_bool) == Some(true) {
                                ("passed", Some(ev.clone()))
                            } else {
                                ("failed", Some(ev.clone()))
                            }
                        } else {
                            ("missing", None)
                        };
                        let mut entry = json!({ "policy": policy_name, "status": status });
                        if let Some(ev) = eval_val {
                            entry["evaluation"] = ev;
                        }
                        policies.push(entry);
                    }
                    let gate_passed = !force_fail
                        && policies.iter().all(|p| {
                            matches!(
                                p.get("status").and_then(Value::as_str),
                                Some("passed" | "not_applicable")
                            )
                        });
                    Ok(json!({
                        "bundleDigest": bundle_digest,
                        "candidate_digest": model_digest,
                        "passed": gate_passed,
                        "artifactKinds": ["model_artifact", "compute_endpoint"],
                        "changeClasses": ["model_change"],
                        "policies": policies,
                        "evolve_provenance": {
                            "candidate_digest": model_digest,
                            "ontology_release": bundle["ontologyRelease"],
                            "model_artifact_digests": [model_digest],
                            "created_by": "evolve-worker",
                            "created_at": bundle["createdAt"],
                            "gate_passed": gate_passed,
                            "evaluations": evals
                        }
                    }))
                }
                "ontology_get_bundle_delivery_provenance" => {
                    let bundle_digest = args["bundleDigest"].as_str().unwrap().to_string();
                    let Some(bundle) = st.bundles.lock().await.get(&bundle_digest).cloned() else {
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "bundle not found" }] }
                        }))
                        .into_response();
                    };
                    let model_digest = bundle["modelDigest"].as_str().unwrap_or_default();
                    Ok(json!({
                        "candidate_digest": model_digest,
                        "bundle_digest": bundle_digest,
                        "ontology": "RiskOps",
                        "ontology_release": bundle["ontologyRelease"],
                        "state": "approved",
                        "model_artifacts": [{ "modelArtifactDigest": model_digest }],
                        "evolve_provenance": {
                            "candidate_digest": model_digest,
                            "model_artifact_digests": [model_digest],
                            "created_by": "evolve-worker"
                        }
                    }))
                }
                "ontology_list_endpoint_model_bindings" => {
                    let endpoint_id = args
                        .get("endpointId")
                        .and_then(Value::as_str)
                        .and_then(|s| Uuid::parse_str(s).ok());
                    let status_filter = args.get("bindingStatus").and_then(Value::as_str);
                    let items: Vec<Value> = st
                        .bindings
                        .lock()
                        .await
                        .iter()
                        .filter(|b| {
                            endpoint_id.is_none_or(|eid| {
                                b.get("endpointId").and_then(Value::as_str)
                                    == Some(eid.to_string().as_str())
                            }) && status_filter.is_none_or(|sf| {
                                b.get("bindingStatus").and_then(Value::as_str) == Some(sf)
                            })
                        })
                        .cloned()
                        .collect();
                    Ok(json!({ "items": items }))
                }
                "ontology_bind_endpoint_model" => {
                    let endpoint_id =
                        Uuid::parse_str(args["endpointId"].as_str().unwrap()).unwrap();
                    let target_digest = args["artifactDigest"]
                        .as_str()
                        .unwrap()
                        .to_ascii_lowercase();
                    let art_id = args
                        .get("artifactId")
                        .and_then(Value::as_str)
                        .unwrap_or("art-bound")
                        .to_string();
                    let idem = args
                        .get("reloadIdempotencyKey")
                        .and_then(Value::as_str)
                        .unwrap_or("reload-key")
                        .to_string();
                    let verify_reload = args
                        .get("verifyReload")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let mut bindings = st.bindings.lock().await;
                    let mut prev_binding: Option<Value> = None;
                    for b in bindings.iter_mut() {
                        if b.get("bindingStatus").and_then(Value::as_str) == Some("active") {
                            b["bindingStatus"] = json!("superseded");
                            prev_binding = Some(b.clone());
                        }
                    }
                    let new_binding_id = format!("bind-{}", Uuid::new_v4().simple());
                    let receipt = if verify_reload {
                        json!({
                            "reloadUrl": "https://infer-prod.internal/reload",
                            "reloadStatusCode": 200,
                            "reloadDurationMs": 14.5,
                            "reloadIdempotencyKey": idem,
                            "reloadReportedDigest": target_digest,
                            "healthUrl": "https://infer-prod.internal/health",
                            "healthChecked": true,
                            "healthStatusCode": 200,
                            "healthDurationMs": 4.2,
                            "healthReportedDigest": target_digest,
                            "verifiedDigest": target_digest,
                            "verifiedAt": Utc::now().to_rfc3339()
                        })
                    } else {
                        Value::Null
                    };
                    let new_binding = json!({
                        "id": new_binding_id,
                        "sequence": bindings.len() + 1,
                        "endpointId": endpoint_id,
                        "endpointRid": foundry_compute_endpoint_rid(endpoint_id),
                        "endpointName": "infer-prod",
                        "endpointVersion": "1.0.0",
                        "modelArtifactId": art_id,
                        "modelArtifactRid": foundry_model_artifact_rid(&target_digest).unwrap(),
                        "artifactDigest": target_digest,
                        "modelName": "fwa-risk-scorer",
                        "modelVersion": "1.0.1",
                        "bindingStatus": "active",
                        "previousBindingId": prev_binding.as_ref().and_then(|p| p.get("id")).cloned().unwrap_or(Value::Null),
                        "bundleDigest": args.get("bundleDigest").cloned().unwrap_or(Value::Null),
                        "apolloDeliveryId": args.get("apolloDeliveryId").cloned().unwrap_or(Value::Null),
                        "reloadReceipt": receipt,
                        "reason": args.get("reason").cloned().unwrap_or(Value::Null),
                        "boundBy": "approver-bob",
                        "boundAt": Utc::now().to_rfc3339()
                    });
                    bindings.push(new_binding.clone());
                    Ok(json!({
                        "binding": new_binding,
                        "previousBinding": prev_binding,
                        "unchanged": false
                    }))
                }
                "ontology_rollback_endpoint_model" => {
                    let endpoint_id =
                        Uuid::parse_str(args["endpointId"].as_str().unwrap()).unwrap();
                    let target_digest = args
                        .get("targetArtifactDigest")
                        .or_else(|| args.get("artifactDigest"))
                        .and_then(Value::as_str)
                        .unwrap()
                        .to_ascii_lowercase();
                    let idem = args
                        .get("reloadIdempotencyKey")
                        .and_then(Value::as_str)
                        .unwrap_or("rollback-key")
                        .to_string();
                    let mut bindings = st.bindings.lock().await;
                    // Real MDN-Foundry v0.20.0 rejects rollback when already actively bound!
                    let already_active_same = bindings.iter().any(|b| {
                        b.get("bindingStatus").and_then(Value::as_str) == Some("active")
                            && b.get("artifactDigest").and_then(Value::as_str)
                                == Some(target_digest.as_str())
                    });
                    if already_active_same {
                        Err(format!(
                            "Conflict: Compute endpoint \"infer-prod@1.0.0\" is already actively bound to {}",
                            &target_digest[..12]
                        ))
                    } else {
                        let mut prev_binding: Option<Value> = None;
                        for b in bindings.iter_mut() {
                            if b.get("bindingStatus").and_then(Value::as_str) == Some("active") {
                                b["bindingStatus"] = json!("rolled_back");
                                prev_binding = Some(b.clone());
                            }
                        }
                        let restored_id = format!("bind-rollback-{}", Uuid::new_v4().simple());
                        let restored = json!({
                            "id": restored_id,
                            "sequence": bindings.len() + 1,
                            "endpointId": endpoint_id,
                            "endpointRid": foundry_compute_endpoint_rid(endpoint_id),
                            "endpointName": "infer-prod",
                            "endpointVersion": "1.0.0",
                            "modelArtifactId": "art-baseline-v0",
                            "modelArtifactRid": foundry_model_artifact_rid(&target_digest).unwrap(),
                            "artifactDigest": target_digest,
                            "modelName": "fwa-risk-scorer",
                            "modelVersion": "0.9.0",
                            "bindingStatus": "active",
                            "previousBindingId": prev_binding.as_ref().and_then(|p| p.get("id")).cloned().unwrap_or(Value::Null),
                            "reloadReceipt": {
                                "reloadUrl": "https://infer-prod.internal/reload",
                                "reloadStatusCode": 200,
                                "reloadDurationMs": 9.1,
                                "reloadIdempotencyKey": idem,
                                "reloadReportedDigest": target_digest,
                                "healthUrl": "https://infer-prod.internal/health",
                                "healthChecked": true,
                                "healthStatusCode": 200,
                                "healthDurationMs": 3.0,
                                "healthReportedDigest": target_digest,
                                "verifiedDigest": target_digest,
                                "verifiedAt": Utc::now().to_rfc3339()
                            },
                            "reason": args.get("reason").cloned().unwrap_or(Value::Null),
                            "boundBy": "rollback-controller",
                            "boundAt": Utc::now().to_rfc3339()
                        });
                        bindings.push(restored.clone());
                        // Clear single-shot probe mismatch override unless fail_rollback_probe is set!
                        if !st.fail_rollback_probe.load(Ordering::SeqCst) {
                            *st.probe_reported_digest_override.lock().await = None;
                        }
                        Ok(json!({
                            "binding": restored,
                            "previousBinding": prev_binding,
                            "unchanged": false
                        }))
                    }
                }
                "ontology_probe_compute_endpoint" => {
                    let endpoint_id =
                        Uuid::parse_str(args["endpointId"].as_str().unwrap()).unwrap();
                    let active = st
                        .bindings
                        .lock()
                        .await
                        .iter()
                        .find(|b| b.get("bindingStatus").and_then(Value::as_str) == Some("active"))
                        .cloned();
                    let expected = active
                        .as_ref()
                        .and_then(|b| b.get("artifactDigest").and_then(Value::as_str))
                        .map(ToString::to_string);
                    let reported = st
                        .probe_reported_digest_override
                        .lock()
                        .await
                        .clone()
                        .or_else(|| expected.clone());
                    let matched = match (&expected, &reported) {
                        (Some(e), Some(r)) => e == r,
                        _ => false,
                    };
                    Ok(json!({
                        "endpointId": endpoint_id,
                        "endpointRid": foundry_compute_endpoint_rid(endpoint_id),
                        "endpointName": "infer-prod",
                        "endpointVersion": "1.0.0",
                        "healthUrl": "https://infer-prod.internal/health",
                        "reachable": true,
                        "healthy": matched,
                        "statusCode": 200,
                        "durationMs": 3.5,
                        "probedAt": Utc::now().to_rfc3339(),
                        "expectedArtifactDigest": expected,
                        "reportedArtifactDigest": reported,
                        "headerArtifactDigest": reported,
                        "bodyArtifactDigest": reported,
                        "digestParity": if matched { "matched" } else { "mismatch" },
                        "digestMatched": matched,
                        "activeBindingId": active.as_ref().and_then(|b| b.get("id")).cloned().unwrap_or(Value::Null),
                        "responseBody": Value::Null,
                        "error": if matched { Value::Null } else { json!("active digest mismatch") }
                    }))
                }
                "ontology_summarize_compute_outcomes" => {
                    if let Some(custom) = st.outcome_summary_override.lock().await.clone() {
                        Ok(custom)
                    } else {
                        Ok(json!({
                            "owner": "org-alpha",
                            "ontology": "RiskOps",
                            "endpoint": { "id": st.inference_ep_id, "name": "infer-prod", "version": "1.0.0" },
                            "modelArtifactDigest": args.get("modelArtifactDigest").cloned().unwrap_or(Value::Null),
                            "invocations": { "total": 100, "succeeded": 100, "failed": 0, "errorRate": 0.0, "truncated": false },
                            "outcomes": { "outcomeCount": 50, "labeledOutcomeCount": 50, "distinctInvocationCount": 50, "truncated": false },
                            "errorMetrics": {
                                "mae": { "count": 50, "mean": 0.08, "min": 0.02, "max": 0.14, "p50": 0.08, "p95": 0.13 }
                            },
                            "baselineComparison": { "source": "baseline_artifact", "deltas": {} }
                        }))
                    }
                }
                "ontology_list_compute_outcomes" => {
                    // Contract-exact MDN-Foundry v0.20.0 DESC keyset pagination:
                    // ORDER BY observed_at DESC, id DESC with observed_at >= sinceObservedAt,
                    // observed_at <= untilObservedAt, and (observed_at, id) < cursor.
                    let mut all_items = st.outcomes.lock().await.clone();
                    if st.inject_cross_scope_outcome.load(Ordering::SeqCst) {
                        all_items.push(json!({
                            "id": "out-poisoned",
                            "invocationId": Uuid::new_v4(),
                            "endpointId": Uuid::new_v4(),
                            "modelArtifactDigest": "0".repeat(64),
                            "observedAt": "2026-12-09T12:00:00.000000Z",
                            "errorMetrics": { "mae": 0.99 }
                        }));
                    }
                    let since_dt = args
                        .get("sinceObservedAt")
                        .and_then(Value::as_str)
                        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| dt.with_timezone(&Utc));
                    let until_dt = args
                        .get("untilObservedAt")
                        .and_then(Value::as_str)
                        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| dt.with_timezone(&Utc));
                    let cursor_pair: Option<(chrono::DateTime<Utc>, String)> = args
                        .get("cursor")
                        .and_then(Value::as_str)
                        .and_then(|c| c.split_once('|'))
                        .and_then(|(ts_str, id_str)| {
                            chrono::DateTime::parse_from_rfc3339(ts_str)
                                .ok()
                                .map(|dt| (dt.with_timezone(&Utc), id_str.to_string()))
                        });
                    let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
                    let item_key = |v: &Value| -> (chrono::DateTime<Utc>, String) {
                        let ts = v
                            .get("observedAt")
                            .and_then(Value::as_str)
                            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                            .map(|dt| dt.with_timezone(&Utc))
                            .unwrap_or_else(Utc::now);
                        let id = v
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        (ts, id)
                    };
                    all_items.sort_by_key(|b| std::cmp::Reverse(item_key(b)));
                    let filtered: Vec<Value> = all_items
                        .into_iter()
                        .filter(|item| {
                            let (ts, id) = item_key(item);
                            if since_dt.is_some_and(|s| ts < s) {
                                return false;
                            }
                            if until_dt.is_some_and(|u| ts > u) {
                                return false;
                            }
                            if let Some((ref c_ts, ref c_id)) = cursor_pair
                                && (ts, id) >= (*c_ts, c_id.clone())
                            {
                                return false;
                            }
                            true
                        })
                        .collect();
                    let has_more = filtered.len() > limit;
                    let page_items: Vec<Value> = filtered.into_iter().take(limit).collect();
                    let next_cursor = if has_more {
                        page_items.last().map(|last| {
                            let (ts, id) = item_key(last);
                            format!(
                                "{}|{id}",
                                ts.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
                            )
                        })
                    } else {
                        None
                    };
                    let mut resp = json!({ "items": page_items });
                    if let Some(c) = next_cursor {
                        resp["cursor"] = json!(c);
                    }
                    Ok(resp)
                }
                other => Err(format!("unexpected Foundry MCP tool call '{other}'")),
            };

            match tool_result {
                Ok(val) => Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "content": [{ "type": "text", "text": val.to_string() }] }
                }))
                .into_response(),
                Err(msg) => Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "isError": true, "content": [{ "type": "text", "text": msg }] }
                }))
                .into_response(),
            }
        }
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn spawn_mock_foundry_compute_mcp(
    st: MockFoundryComputeState,
) -> (String, tokio::task::JoinHandle<()>) {
    let router = Router::new()
        .route("/mcp", post(mock_foundry_compute_mcp))
        .with_state(st);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{addr}/mcp"), handle)
}

#[derive(Clone)]
struct MockComputeApolloHub {
    releases: Arc<tokio::sync::Mutex<Vec<Value>>>,
    artifacts: Arc<tokio::sync::Mutex<HashMap<String, Vec<u8>>>>,
    installation: Arc<tokio::sync::Mutex<Value>>,
    convergence_calls: Arc<AtomicUsize>,
}

async fn spawn_mock_compute_apollo_hub(
    archive_digest: &str,
    archive_bytes: Vec<u8>,
    provenance: &ApolloEvolveProvenance,
) -> (String, MockComputeApolloHub, tokio::task::JoinHandle<()>) {
    let mut artifacts = HashMap::new();
    artifacts.insert(archive_digest.to_string(), archive_bytes);
    let hub = MockComputeApolloHub {
        releases: Arc::new(tokio::sync::Mutex::new(vec![json!({
            "archiveDigest": archive_digest,
            "solution": "ml-risk-runtime",
            "solutionVersion": "2.0.0",
            "kind": "agent",
            "channel": "release",
            "signed": true,
            "recalled": false,
            "evolve_provenance": provenance,
            "signature": {
                "format": "mdn-apollo-release-signature-v1",
                "evolve_provenance": provenance,
                "signature": { "algorithm": "ed25519", "keyId": "k1", "value": "c2ln" }
            }
        })])),
        artifacts: Arc::new(tokio::sync::Mutex::new(artifacts)),
        installation: Arc::new(tokio::sync::Mutex::new(json!({
            "installationId": "prod-ml-spoke-1",
            "customer": "acme",
            "stage": "production",
            "channel": "release",
            "desired": {
                "solution": "ml-risk-runtime",
                "solutionVersion": "2.0.0",
                "archiveDigest": archive_digest,
                "recalled": false
            },
            "actual": {
                "solution": "ml-risk-runtime",
                "solutionVersion": "2.0.0",
                "archiveDigest": archive_digest
            },
            "active_candidate_digest": provenance.candidate_digest,
            "active_proposal_id": provenance.proposal_id,
            "active_eval_run_id": provenance.eval_run_id,
            "healthStatus": "healthy",
            "drift": "in_sync",
            "blockedReason": Value::Null,
            "paused": false,
            "signatureVerified": true,
            "lastVerifiedAt": "2026-12-09T00:00:00Z"
        }))),
        convergence_calls: Arc::new(AtomicUsize::new(0)),
    };

    let router = Router::new()
        .route(
            "/api/v1/releases",
            get(|State(h): State<MockComputeApolloHub>| async move {
                Json(Value::Array(h.releases.lock().await.clone()))
            }),
        )
        .route(
            "/api/v1/artifacts/{digest}",
            get(
                |State(h): State<MockComputeApolloHub>,
                 axum::extract::Path(digest): axum::extract::Path<String>| async move {
                    if let Some(bytes) = h.artifacts.lock().await.get(&digest).cloned() {
                        (StatusCode::OK, bytes).into_response()
                    } else {
                        (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" })))
                            .into_response()
                    }
                },
            ),
        )
        .route(
            "/api/v1/installations",
            get(|State(h): State<MockComputeApolloHub>| async move {
                Json(json!([h.installation.lock().await.clone()]))
            }),
        )
        .route(
            "/api/v1/installations/{id}",
            get(|State(h): State<MockComputeApolloHub>| async move {
                Json(h.installation.lock().await.clone())
            }),
        )
        .route(
            "/api/v1/installations/{id}/desired",
            put(|State(h): State<MockComputeApolloHub>| async move {
                Json(h.installation.lock().await.clone())
            }),
        )
        .route(
            "/api/v1/solve",
            post(|| async {
                Json(json!({
                    "planDigest": "a".repeat(64),
                    "upToDate": true,
                    "steps": []
                }))
            }),
        )
        .route("/api/v1/waves", get(|| async { Json(json!([])) }))
        .route(
            "/api/v1/installations/{id}/verify-convergence",
            post(|State(h): State<MockComputeApolloHub>| async move {
                h.convergence_calls.fetch_add(1, Ordering::SeqCst);
                let inst = h.installation.lock().await.clone();
                Json(json!({
                    "matched": true,
                    "reasons": [],
                    "observed": { "active_candidate_digest": inst["active_candidate_digest"] }
                }))
            }),
        )
        .with_state(hub.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{addr}"), hub, handle)
}

async fn spawn_mock_compute_vault(
    expected_token: &str,
    bearer_secret: &str,
) -> (String, tokio::task::JoinHandle<()>) {
    let expected_token = expected_token.to_string();
    let bearer_secret = bearer_secret.to_string();
    let app = Router::new().route(
        "/v1/secret/data/{*path}",
        get(move |headers: AxumHeaderMap| {
            let expected_token = expected_token.clone();
            let bearer_secret = bearer_secret.clone();
            async move {
                let token = headers
                    .get("x-vault-token")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default();
                if token != expected_token {
                    return (StatusCode::FORBIDDEN, Json(json!({ "errors": ["denied"] })))
                        .into_response();
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "data": { "data": { "bearer_token": bearer_secret } }
                    })),
                )
                    .into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

async fn setup_team_and_foundry_mcp_server(
    app: &Router,
    endpoint_url: &str,
    allowlist: Value,
) -> (Team, McpServerRecord) {
    let org: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({ "name": "Compute ML Org", "slug": format!("ml-org-{}", Uuid::new_v4().simple()) }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org.id),
            json!({ "name": "ML Platform", "slug": format!("ml-team-{}", Uuid::new_v4().simple()) }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (sec_status, sec_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/vault/secrets",
            json!({
                "name": format!("foundry-token-{}", Uuid::new_v4().simple()),
                "path": "mcp/foundry-compute",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team.id
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK, "{sec_body}");

    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": format!("foundry-ml-{}", Uuid::new_v4().simple()),
                "transport": "streamable_http",
                "tool_allowlist": allowlist,
                "config": {
                    "endpoint": endpoint_url,
                    "auth_secret_ref": "vault:mcp/foundry-compute#bearer_token",
                    "pinned_ontology": "RiskOps",
                    "pinned_organization_id": "org-alpha",
                    "timeout_seconds": 15
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    (team, server)
}

#[tokio::test]
async fn compute_ml_e2e_closed_loop_apollo_verified_reload_and_drift_retrain() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-e2e-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-e2e-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "a".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    // 1. Create compute_ml evolve job.
    let created: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_ml",
                "team_id": team.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "delivery_mode": "artifact_backed",
                "max_rounds": 2,
                "max_compute_budget_usd": 25.0,
                "allowed_mutation_fields": ["learning_rate", "max_depth"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 },
                    "max_depth": { "kind": "int", "min": 3, "max": 10, "step": 1, "default": 6 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1, "max_depth": 6 },
                "model_name": "fwa-risk-scorer",
                "ontology_release": mock_active_ontology_release_digest(),
                "bundle_policy": "ml_holdout_eval",
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "holdout_split_name": "holdout_v1",
                    "training_split_name": "train_v1",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 500,
                    "min_primary_metric": 0.80
                },
                "drift_policy": {
                    "min_sample_count": 20,
                    "metric_name": "mae",
                    "direction": "higher_is_worse",
                    "retrain_threshold": 0.15,
                    "rollback_threshold": 0.40,
                    "max_error_rate": 0.10,
                    "cooldown_secs": 3600,
                    "max_auto_retrain_chains": 2,
                    "auto_queue_retrain": true
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ml-eng-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(created.job.target_kind, "compute_ml");
    assert_eq!(created.job.delivery_mode, "artifact_backed");
    assert_eq!(created.job.status, "queued");
    assert!(created.job.agent_id.is_none());

    // 2. Run multi-round ML evolve loop.
    let finished: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ml-eng-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(finished.job.status, "completed_winner", "{finished:?}");
    assert_eq!(finished.rounds.len(), 2);
    assert!(finished.rounds.iter().all(|r| r.round_state == "completed"));
    let winner_digest = finished
        .job
        .winning_model_digest
        .clone()
        .expect("winning_model_digest");
    let winner_tr_id = finished
        .job
        .winning_training_run_id
        .clone()
        .expect("winning_training_run_id");
    let winner_bundle_digest = finished
        .job
        .winning_candidate_bundle_digest
        .clone()
        .expect("winning_candidate_bundle_digest");
    assert_eq!(winner_digest.len(), 64);
    assert_eq!(winner_bundle_digest.len(), 64);
    assert!(finished.job.compute_cost_used_usd > 0.0);

    // Live inference endpoint MUST remain untouched on baseline before four-eyes approval!
    assert_eq!(
        foundry_state.active_binding_digest().await.as_deref(),
        Some(baseline_digest.as_str())
    );

    // 3. Build signed Apollo archive bound to exact 6-key evolve_provenance & launch Apollo Hub stub.
    let winning_holdout_inv_id = finished
        .rounds
        .iter()
        .find(|r| r.selected_as_best)
        .and_then(|r| r.holdout_invocation_id)
        .map(|u| u.to_string());
    let expected_prov = ApolloEvolveProvenance {
        candidate_digest: winner_digest.clone(),
        proposal_id: finished.job.id.to_string(),
        eval_run_id: winner_tr_id.clone(),
        holdout_eval_run_id: winning_holdout_inv_id,
        agent_version_id: None,
        delivery_mode: "artifact_backed".to_string(),
    };
    let manifest_bytes = serde_json::to_vec(&json!({
        "solution": "ml-risk-runtime",
        "solutionVersion": "2.0.0",
        "evolve_provenance": expected_prov
    }))
    .unwrap();
    let (archive_bytes, archive_digest) =
        build_test_ustar_gzip_archive(&[("release.json", &manifest_bytes)]);
    let (apollo_url, apollo_hub, apollo_handle) =
        spawn_mock_compute_apollo_hub(&archive_digest, archive_bytes, &expected_prov).await;
    let _g_apollo_mode = EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE", "apollo");
    let _g_apollo_url = EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &apollo_url);
    let _g_apollo_sig = EnvVarGuard::set("MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE", "true");

    // 4. Request compute release (alice).
    let requested: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                finished.job.id
            ),
            json!({
                "environment": "production",
                "delivery_mode": "artifact_backed",
                "artifact_digest": archive_digest,
                "expected_model_digest": winner_digest,
                "expected_bundle_digest": winner_bundle_digest,
                "apollo": {
                    "solution": "ml-risk-runtime",
                    "solution_version": "2.0.0",
                    "installation_id": "prod-ml-spoke-1",
                    "archive_digest": archive_digest,
                    "require_signature": true
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ml-eng-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(requested.status, "pending_approval");
    assert_eq!(requested.delivery_mode, "artifact_backed");
    assert_eq!(requested.model_artifact_digest, winner_digest);

    // 5. Independent approver (bob) approves -> Foundry gate + Apollo convergence + verified reload + probe!
    let promoted: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", requested.id),
            json!({ "reason": "Verified holdout AUC gain and Apollo convergence" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(promoted.status, "promoted");
    assert_eq!(promoted.promoted_by.as_deref(), Some("approver-bob"));
    assert!(promoted.active_binding_id.is_some());
    assert_eq!(
        promoted
            .previous_binding_json
            .as_ref()
            .and_then(|v| v.get("artifactDigest"))
            .and_then(Value::as_str),
        Some(baseline_digest.as_str())
    );
    assert_eq!(
        promoted
            .reload_receipt_json
            .as_ref()
            .and_then(|v| v.get("verifiedDigest"))
            .and_then(Value::as_str),
        Some(winner_digest.as_str())
    );
    assert_eq!(
        promoted
            .promotion_readback_json
            .as_ref()
            .and_then(|v| v.get("identity_verified"))
            .and_then(Value::as_bool),
        Some(true)
    );
    assert!(apollo_hub.convergence_calls.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        foundry_state.active_binding_digest().await.as_deref(),
        Some(winner_digest.as_str())
    );

    // GET /api/evolve/compute-releases/{id} returns persisted promoted record.
    let fetched_rel: EvolveComputeRelease = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/compute-releases/{}", promoted.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(fetched_rel.status, "promoted");

    // 6. Healthy ML feedback with real Foundry DESC pagination -> forward RFC3339 watermark advances
    //    and captures newly arrived T4, T5 (and same-timestamp T3b) without skipping or re-counting T3!
    *foundry_state.outcomes.lock().await = vec![
        json!({
            "id": "00000000-0000-4000-8000-000000000001",
            "invocationId": Uuid::new_v4(),
            "endpointId": inference_ep_id,
            "modelArtifactDigest": winner_digest,
            "observedAt": "2026-12-09T10:00:01.000000Z",
            "errorMetrics": { "mae": 0.08 }
        }),
        json!({
            "id": "00000000-0000-4000-8000-000000000002",
            "invocationId": Uuid::new_v4(),
            "endpointId": inference_ep_id,
            "modelArtifactDigest": winner_digest,
            "observedAt": "2026-12-09T10:00:02.000000Z",
            "errorMetrics": { "mae": 0.07 }
        }),
        json!({
            "id": "00000000-0000-4000-8000-000000000003",
            "invocationId": Uuid::new_v4(),
            "endpointId": inference_ep_id,
            "modelArtifactDigest": winner_digest,
            "observedAt": "2026-12-09T10:00:03.000000Z",
            "errorMetrics": { "mae": 0.09 }
        }),
    ];
    let healthy_fb: IngestMlFeedbackResponse = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({ "page_limit": 2, "max_pages": 5 }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(healthy_fb.recommendation, "healthy_keep_promoted");
    assert!(healthy_fb.retrain_job.is_none());
    assert_eq!(healthy_fb.outcomes_fetched, 3);
    assert_eq!(healthy_fb.pages_fetched, 2);
    assert_eq!(
        healthy_fb.next_cursor.as_deref(),
        Some("2026-12-09T10:00:03.000000Z")
    );

    // Append NEW outcomes T4, T5 AND a same-microsecond boundary outcome T3b -> Call 2 MUST capture
    // all 3 new outcomes (skipping already-ingested T3, never skipping T4/T5!).
    {
        let mut outcomes = foundry_state.outcomes.lock().await;
        outcomes.push(json!({
            "id": "00000000-0000-4000-8000-00000000003b",
            "invocationId": Uuid::new_v4(),
            "endpointId": inference_ep_id,
            "modelArtifactDigest": winner_digest,
            "observedAt": "2026-12-09T10:00:03.000000Z",
            "errorMetrics": { "mae": 0.08 }
        }));
        outcomes.push(json!({
            "id": "00000000-0000-4000-8000-000000000004",
            "invocationId": Uuid::new_v4(),
            "endpointId": inference_ep_id,
            "modelArtifactDigest": winner_digest,
            "observedAt": "2026-12-09T10:00:04.000000Z",
            "errorMetrics": { "mae": 0.08 }
        }));
        outcomes.push(json!({
            "id": "00000000-0000-4000-8000-000000000005",
            "invocationId": Uuid::new_v4(),
            "endpointId": inference_ep_id,
            "modelArtifactDigest": winner_digest,
            "observedAt": "2026-12-09T10:00:05.000000Z",
            "errorMetrics": { "mae": 0.08 }
        }));
    }
    let healthy_fb2: IngestMlFeedbackResponse = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({ "page_limit": 2, "max_pages": 5 }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(healthy_fb2.outcomes_fetched, 3, "{healthy_fb2:?}");
    assert_eq!(
        healthy_fb2.next_cursor.as_deref(),
        Some("2026-12-09T10:00:05.000000Z")
    );

    // Call 3 with no new outcomes -> 0 outcomes fetched and watermark stays at T5!
    let healthy_fb3: IngestMlFeedbackResponse = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({ "page_limit": 2, "max_pages": 5 }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(healthy_fb3.outcomes_fetched, 0, "{healthy_fb3:?}");
    assert_eq!(
        healthy_fb3.next_cursor.as_deref(),
        Some("2026-12-09T10:00:05.000000Z")
    );

    // 7. Drifted ML feedback -> retrain_recommended -> queues ONE child job (never auto-promoted!).
    *foundry_state.outcome_summary_override.lock().await = Some(json!({
        "owner": "org-alpha",
        "ontology": "RiskOps",
        "endpoint": { "id": inference_ep_id, "name": "infer-prod", "version": "1.0.0" },
        "modelArtifactDigest": winner_digest,
        "invocations": { "total": 200, "succeeded": 198, "failed": 2, "errorRate": 0.01, "truncated": false },
        "outcomes": { "outcomeCount": 80, "labeledOutcomeCount": 80, "distinctInvocationCount": 80, "truncated": false },
        "errorMetrics": {
            "mae": { "count": 80, "mean": 0.24, "min": 0.12, "max": 0.35, "p50": 0.23, "p95": 0.33 }
        },
        "baselineComparison": { "source": "baseline_artifact", "deltas": {} }
    }));
    let drifted_fb: IngestMlFeedbackResponse = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(drifted_fb.recommendation, "retrain_recommended");
    let child_job = drifted_fb.retrain_job.expect("queued child retrain job");
    assert_eq!(child_job.status, "queued");
    assert_eq!(child_job.parent_job_id, Some(finished.job.id));
    assert_eq!(child_job.retrain_chain_depth, 1);
    assert_eq!(
        child_job.baseline_model_digest.as_deref(),
        Some(winner_digest.as_str())
    );
    assert!(child_job.compute_release_id.is_none());

    // Duplicate feedback ingestion while child job is queued MUST NOT queue a second child!
    let duplicate_fb: IngestMlFeedbackResponse = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-carol"),
            ],
        ),
    )
    .await;
    assert!(duplicate_fb.retrain_job.is_none());
    assert!(
        duplicate_fb
            .retrain_suppressed_reason
            .as_deref()
            .is_some_and(|r| r.contains("retrain_job_already_active"))
    );

    apollo_handle.abort();
    mcp_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn compute_optimizer_e2e_closed_loop_and_manual_rollback() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-opt-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-opt-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "b".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        true,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    let created: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_optimizer",
                "team_id": team.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "minimize_cost",
                "max_rounds": 2,
                "allowed_mutation_fields": ["solver_strategy", "penalty_weight"],
                "parameter_bounds": {
                    "solver_strategy": { "kind": "enum", "allowed_values": ["greedy", "branch_and_bound", "alns"], "default": "greedy" },
                    "penalty_weight": { "kind": "float", "min": 0.5, "max": 5.0, "step": 0.5, "default": 1.0 }
                },
                "baseline_hyperparams": { "solver_strategy": "greedy", "penalty_weight": 1.0 },
                "model_name": "route-optimizer",
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-routes-1",
                    "training_snapshot_digest": "snap-train-routes-1",
                    "primary_metric": "route_cost",
                    "higher_is_better": false,
                    "min_samples": 100
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "opt-author"),
            ],
        ),
    )
    .await;
    assert_eq!(created.job.target_kind, "compute_optimizer");

    let finished: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "opt-author"),
            ],
        ),
    )
    .await;
    assert_eq!(finished.job.status, "completed_winner", "{finished:?}");
    let winner_digest = finished.job.winning_model_digest.clone().unwrap();
    let winner_tr_id = finished.job.winning_training_run_id.clone().unwrap();
    let winning_holdout_inv_id = finished
        .rounds
        .iter()
        .find(|r| r.selected_as_best)
        .and_then(|r| r.holdout_invocation_id)
        .map(|u| u.to_string());

    let expected_prov = ApolloEvolveProvenance {
        candidate_digest: winner_digest.clone(),
        proposal_id: finished.job.id.to_string(),
        eval_run_id: winner_tr_id,
        holdout_eval_run_id: winning_holdout_inv_id,
        agent_version_id: None,
        delivery_mode: "artifact_backed".to_string(),
    };
    let manifest_bytes =
        serde_json::to_vec(&json!({ "evolve_provenance": expected_prov })).unwrap();
    let (archive_bytes, archive_digest) =
        build_test_ustar_gzip_archive(&[("release.json", &manifest_bytes)]);
    let (apollo_url, _hub, apollo_handle) =
        spawn_mock_compute_apollo_hub(&archive_digest, archive_bytes, &expected_prov).await;
    let _g_apollo_mode = EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE", "apollo");
    let _g_apollo_url = EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &apollo_url);

    let rel: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                finished.job.id
            ),
            json!({
                "environment": "production",
                "artifact_digest": archive_digest,
                "apollo": {
                    "solution": "ml-risk-runtime",
                    "solution_version": "2.0.0",
                    "installation_id": "prod-ml-spoke-1"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "opt-author"),
            ],
        ),
    )
    .await;

    let promoted: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "opt-approver"),
            ],
        ),
    )
    .await;
    assert_eq!(promoted.status, "promoted");
    assert_eq!(
        foundry_state.active_binding_digest().await.as_deref(),
        Some(winner_digest.as_str())
    );

    // Operator triggers manual rollback -> restores baseline digest and verifies readback!
    let rolled_back: EvolveComputeRelease = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/rollback", promoted.id),
            json!({ "reason": "canary regression detected" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "sre-oncall"),
            ],
        ),
    )
    .await;
    assert_eq!(rolled_back.status, "rolled_back");
    assert_eq!(
        foundry_state.active_binding_digest().await.as_deref(),
        Some(baseline_digest.as_str())
    );

    apollo_handle.abort();
    mcp_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn compute_ml_crash_restart_mid_training_and_holdout_zero_duplicate_gpu_invocations() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-crash-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-crash-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "c".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    // Part A: Crash mid-training right after training_invocation_id is persisted!
    let job_a: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_ml",
                "team_id": team.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "max_rounds": 1,
                "allowed_mutation_fields": ["learning_rate"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1 },
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 100
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    foundry_state
        .fail_next_get_training_invocation
        .store(true, Ordering::SeqCst);
    let (st_crash, err_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job_a.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert!(
        st_crash.is_client_error() || st_crash.is_server_error(),
        "expected crash error, got {st_crash}: {err_body}"
    );
    assert_eq!(
        foundry_state.training_invoke_count.load(Ordering::SeqCst),
        1
    );

    // Inspect persisted round: training_invocation_id and deterministic training_idempotency_key are saved!
    let mid_crash: EvolveJobDetail = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/jobs/{}", job_a.job.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(mid_crash.job.status, "running");
    assert_eq!(mid_crash.rounds.len(), 1);
    assert!(mid_crash.rounds[0].training_invocation_id.is_some());
    assert_eq!(
        mid_crash.rounds[0].training_idempotency_key.as_deref(),
        Some(format!("evolve:{}:r1:train", job_a.job.id).as_str())
    );
    assert_eq!(mid_crash.rounds[0].round_state, "training_running");

    // Also inject a second crash mid-holdout to prove zero duplicate holdout invocations too!
    foundry_state
        .fail_next_get_holdout_invocation
        .store(true, Ordering::SeqCst);
    let (st_crash_holdout, holdout_err_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job_a.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert!(
        st_crash_holdout.is_client_error() || st_crash_holdout.is_server_error(),
        "expected holdout crash error, got {st_crash_holdout}: {holdout_err_body}"
    );
    // Training was NOT re-invoked!
    assert_eq!(
        foundry_state.training_invoke_count.load(Ordering::SeqCst),
        1
    );
    // Holdout invoked once for baseline + once for round 1 = 2 total!
    assert_eq!(foundry_state.holdout_invoke_count.load(Ordering::SeqCst), 2);

    let mid_holdout: EvolveJobDetail = request_json(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/jobs/{}", job_a.job.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(mid_holdout.rounds[0].round_state, "holdout_evaluating");
    assert!(mid_holdout.rounds[0].holdout_invocation_id.is_some());

    // Final resume completes round 1 with ZERO extra training or holdout invocations!
    let resumed: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job_a.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(resumed.job.status, "completed_winner", "{resumed:?}");
    assert_eq!(
        foundry_state.training_invoke_count.load(Ordering::SeqCst),
        1
    );
    assert_eq!(foundry_state.holdout_invoke_count.load(Ordering::SeqCst), 2);

    // Part B: `unknown` training invocation reconciliation (fail-closed AND training-run-backed recovery).
    let job_b: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_ml",
                "team_id": team.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "max_rounds": 1,
                "allowed_mutation_fields": ["learning_rate"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1 },
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 100
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    foundry_state
        .return_unknown_for_training_once
        .store(true, Ordering::SeqCst);
    foundry_state
        .reconcile_via_training_run
        .store(false, Ordering::SeqCst);
    let unknown_failed: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job_b.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(unknown_failed.job.status, "completed_no_better_candidate");
    assert_eq!(unknown_failed.rounds[0].round_state, "failed");
    assert!(
        foundry_state
            .calls
            .lock()
            .await
            .iter()
            .any(|(tool, _)| tool == "ontology_reconcile_compute_invocation")
    );

    // Now test unknown reconciliation when TrainingRun settled as succeeded -> recovers winner!
    let job_c: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_ml",
                "team_id": team.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "max_rounds": 1,
                "allowed_mutation_fields": ["learning_rate"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1 },
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 100
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    foundry_state
        .return_unknown_for_training_once
        .store(true, Ordering::SeqCst);
    foundry_state
        .reconcile_via_training_run
        .store(true, Ordering::SeqCst);
    let unknown_recovered: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job_c.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        unknown_recovered.job.status, "completed_winner",
        "{unknown_recovered:?}"
    );
    foundry_state
        .reconcile_via_training_run
        .store(false, Ordering::SeqCst);

    // F-02 regression: crash AFTER complete_training_run succeeds (503 at register_model_artifact)
    // MUST recover cleanly without hitting real Foundry 409 on terminal TrainingRun AND MUST NOT
    // double-count GPU training cost ($0.25 baseline + $1.25 train + $0.25 holdout = $1.75).
    let job_d: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_ml",
                "team_id": team.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "max_rounds": 1,
                "allowed_mutation_fields": ["learning_rate"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1 },
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 100
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    foundry_state
        .fail_next_register_model_artifact
        .store(true, Ordering::SeqCst);
    let (st_reg_crash, body_reg_crash) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job_d.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert!(
        !st_reg_crash.is_success(),
        "expected crash at register_model_artifact, got {st_reg_crash}: {body_reg_crash}"
    );
    let after_reg_crash = state.get_evolve_job(job_d.job.id).await.unwrap();
    assert!(
        (after_reg_crash.compute_cost_used_usd - 1.50).abs() < 1e-6,
        "expected baseline $0.25 + training $1.25 = $1.50, got {}",
        after_reg_crash.compute_cost_used_usd
    );

    let recovered_d: EvolveJobDetail = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job_d.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        recovered_d.job.status, "completed_winner",
        "{recovered_d:?}"
    );
    assert!(
        (recovered_d.job.compute_cost_used_usd - 1.75).abs() < 1e-6,
        "GPU training cost was double-counted on crash retry! expected $1.75, got {}",
        recovered_d.job.compute_cost_used_usd
    );

    mcp_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn compute_ml_negative_creation_preflight_leakage_and_holdout_fail_closed() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-neg-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-neg-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "d".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    // Create a second team to test cross-team mcp_server_id rejection.
    let other_org: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({ "name": "Other Org", "slug": format!("other-org-{}", Uuid::new_v4().simple()) }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let other_team: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", other_org.id),
            json!({ "name": "Other Team", "slug": format!("other-team-{}", Uuid::new_v4().simple()) }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let base_job_payload = || {
        json!({
            "target_kind": "compute_ml",
            "team_id": team.id,
            "foundry_mcp_server_id": server.id,
            "training_compute_endpoint_id": training_ep_id,
            "inference_compute_endpoint_id": inference_ep_id,
            "baseline_model_artifact_id": "art-baseline-v0",
            "baseline_model_digest": baseline_digest,
            "objective": "maximize_quality",
            "max_rounds": 1,
            "allowed_mutation_fields": ["learning_rate"],
            "parameter_bounds": {
                "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
            },
            "baseline_hyperparams": { "learning_rate": 0.1 },
            "holdout_dataset_config": {
                "holdout_snapshot_digest": "snap-holdout-frozen-001",
                "training_snapshot_digest": "snap-train-001",
                "primary_metric": "auc",
                "higher_is_better": true,
                "min_samples": 100
            },
            "drift_policy": {
                "min_sample_count": 20,
                "metric_name": "mae",
                "direction": "higher_is_worse",
                "retrain_threshold": 0.15,
                "cooldown_secs": 0,
                "max_auto_retrain_chains": 0,
                "auto_queue_retrain": true
            }
        })
    };

    // 1. Cross-team mcp_server_id rejected (403).
    let mut cross_team = base_job_payload();
    cross_team["team_id"] = json!(other_team.id);
    let (st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            cross_team,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. delivery_mode = behavior_config_only rejected (409).
    let mut downgrade = base_job_payload();
    downgrade["delivery_mode"] = json!("behavior_config_only");
    let (st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            downgrade,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // 3. Raw URL / shell injection rejected (400).
    let mut raw_url = base_job_payload();
    raw_url["execution_config"] = json!({ "endpoint_url": "http://169.254.169.254/latest" });
    let (st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            raw_url,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 4. Holdout == training split leakage at creation rejected (400), including F-05 canonicalization
    //    tricks (sha256: prefix, s3:// query/fragment/trailing-slash) and training_input_base injection!
    let mut leak = base_job_payload();
    leak["holdout_dataset_config"]["training_snapshot_digest"] = json!("snap-holdout-frozen-001");
    let (st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            leak,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 4a. F-05: sha256:<hex> vs <hex> leakage rejected (400).
    let mut leak_sha = base_job_payload();
    let hex_snap = "a".repeat(64);
    leak_sha["holdout_dataset_config"]["holdout_snapshot_digest"] = json!(hex_snap);
    leak_sha["holdout_dataset_config"]["training_snapshot_digest"] =
        json!(format!("SHA256:{}", "A".repeat(64)));
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            leak_sha,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 4b. F-05: s3:// trailing-slash + query + fragment leakage rejected (400).
    let mut leak_uri = base_job_payload();
    leak_uri["holdout_dataset_config"]["holdout_snapshot_digest"] =
        json!("s3://ml-bucket/datasets/fwa-v1");
    leak_uri["holdout_dataset_config"]["training_snapshot_digest"] =
        json!("S3://ML-Bucket/datasets/fwa-v1/?part=all#top");
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            leak_uri,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 4c. F-05: execution_config.training_input_base reserved key injection rejected (400).
    let mut leak_reserved = base_job_payload();
    leak_reserved["holdout_dataset_config"]
        .as_object_mut()
        .unwrap()
        .remove("training_snapshot_digest");
    leak_reserved["execution_config"] = json!({
        "training_input_base": {
            "datasetSnapshotDigest": "snap-holdout-frozen-001",
            "trainingSplitName": "holdout_gold"
        }
    });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            leak_reserved,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 4d. F-05: execution_config.training_input_base custom key referencing holdout snapshot/split rejected (400).
    let mut leak_custom = base_job_payload();
    leak_custom["holdout_dataset_config"]["holdout_snapshot_digest"] =
        json!("s3://ml-bucket/datasets/fwa-v1");
    leak_custom["holdout_dataset_config"]["holdout_split_name"] = json!("holdout_gold");
    leak_custom["execution_config"] = json!({
        "training_input_base": {
            "custom_ref": "s3://ml-bucket/datasets/fwa-v1/?part=all#frag"
        }
    });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            leak_custom,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 4e. P2-4: MCP server missing required loop tools fails closed at job creation (403).
    let (_, restricted_server) = setup_team_and_foundry_mcp_server(
        &app,
        &mcp_url,
        json!(["ontology_list_compute_endpoints"]),
    )
    .await;
    let mut bad_tools_job = base_job_payload();
    bad_tools_job["team_id"] = json!(restricted_server.team_id);
    bad_tools_job["foundry_mcp_server_id"] = json!(restricted_server.id);
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            bad_tools_job,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{body}");

    // 4f. P2-2: omitting ontology_release when server lacks ontology_list_resources fails closed (400)
    //     BEFORE running any GPU training invocation (never falls back to "1.0.0")!
    let (_, no_res_server) = setup_team_and_foundry_mcp_server(
        &app,
        &mcp_url,
        json!(crate::foundry_compute_ml::FOUNDRY_COMPUTE_ML_ALL_TOOLS),
    )
    .await;
    let mut no_rel_payload = base_job_payload();
    no_rel_payload["team_id"] = json!(no_res_server.team_id);
    no_rel_payload["foundry_mcp_server_id"] = json!(no_res_server.id);
    let no_rel_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            no_rel_payload,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let train_before_no_rel = foundry_state.training_invoke_count.load(Ordering::SeqCst);
    let (st_no_rel, body_no_rel) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", no_rel_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_no_rel, StatusCode::BAD_REQUEST, "{body_no_rel}");
    assert!(
        body_no_rel.to_string().contains("missing_ontology_release"),
        "{body_no_rel}"
    );
    assert_eq!(
        foundry_state.training_invoke_count.load(Ordering::SeqCst),
        train_before_no_rel,
        "must fail closed before invoking training GPU when ontology_release cannot be resolved"
    );

    // 5. Wrong endpoint kind (ml_model used as training endpoint) rejected at run (400).
    let mut wrong_kind = base_job_payload();
    wrong_kind["training_compute_endpoint_id"] = json!(inference_ep_id);
    let wrong_kind_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            wrong_kind,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", wrong_kind_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 6. Disabled endpoint rejected (409).
    {
        let mut eps = foundry_state.endpoints.lock().await;
        eps[0]["status"] = json!("disabled");
    }
    let disabled_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            base_job_payload(),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", disabled_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{body}");
    {
        let mut eps = foundry_state.endpoints.lock().await;
        eps[0]["status"] = json!("active");
    }

    // 7. Runtime holdout/training leakage -> round fails closed!
    foundry_state
        .force_training_split_leakage
        .store(true, Ordering::SeqCst);
    let leak_run: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", disabled_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(leak_run.job.status, "completed_no_better_candidate");
    assert!(
        leak_run.rounds[0]
            .selection_reason
            .contains("holdout_training_split_leakage")
    );
    foundry_state
        .force_training_split_leakage
        .store(false, Ordering::SeqCst);

    // 8. Spoofed ModelArtifact digest on readback -> round fails closed!
    foundry_state
        .spoof_model_artifact_digest_on_readback
        .store(true, Ordering::SeqCst);
    let spoof_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            base_job_payload(),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let spoof_res: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", spoof_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(spoof_res.job.status, "completed_no_better_candidate");
    assert!(
        spoof_res.rounds[0]
            .selection_reason
            .contains("model_artifact_digest_mismatch")
    );
    foundry_state
        .spoof_model_artifact_digest_on_readback
        .store(false, Ordering::SeqCst);

    // 9. Spoofed holdout echoed modelArtifactDigest -> round fails closed!
    foundry_state
        .spoof_holdout_echo_digest
        .store(true, Ordering::SeqCst);
    let spoof_h_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            base_job_payload(),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let spoof_h_res: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", spoof_h_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(spoof_h_res.job.status, "completed_no_better_candidate");
    assert!(
        spoof_h_res.rounds[0]
            .selection_reason
            .contains("holdout_model_digest_mismatch")
    );
    foundry_state
        .spoof_holdout_echo_digest
        .store(false, Ordering::SeqCst);

    // 9a. P2-3: Holdout omitting sampleCount MUST fail closed (never silently default to min_samples)!
    foundry_state
        .omit_holdout_sample_count
        .store(true, Ordering::SeqCst);
    let no_samples_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            base_job_payload(),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let no_samples_res: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", no_samples_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(no_samples_res.job.status, "completed_no_better_candidate");
    assert!(
        no_samples_res.rounds[0]
            .selection_reason
            .contains("holdout_missing_sample_count"),
        "{:?}",
        no_samples_res.rounds[0].selection_reason
    );
    foundry_state
        .omit_holdout_sample_count
        .store(false, Ordering::SeqCst);

    // 9b. P2-3: Holdout omitting safetyScore under zero_safety_regression=true MUST fail closed!
    foundry_state
        .omit_holdout_safety_score
        .store(true, Ordering::SeqCst);
    let no_safety_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            base_job_payload(),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let no_safety_res: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", no_safety_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(no_safety_res.job.status, "completed_no_better_candidate");
    assert!(
        no_safety_res.rounds[0]
            .selection_reason
            .contains("holdout_missing_safety_score"),
        "{:?}",
        no_safety_res.rounds[0].selection_reason
    );
    foundry_state
        .omit_holdout_safety_score
        .store(false, Ordering::SeqCst);

    mcp_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn compute_ml_negative_four_eyes_bundle_gate_compensating_rollback_and_feedback() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-neg2-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-neg2-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "d".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    let base_job_payload = || {
        json!({
            "target_kind": "compute_ml",
            "team_id": team.id,
            "foundry_mcp_server_id": server.id,
            "training_compute_endpoint_id": training_ep_id,
            "inference_compute_endpoint_id": inference_ep_id,
            "baseline_model_artifact_id": "art-baseline-v0",
            "baseline_model_digest": baseline_digest,
            "objective": "maximize_quality",
            "max_rounds": 1,
            "allowed_mutation_fields": ["learning_rate"],
            "parameter_bounds": {
                "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
            },
            "baseline_hyperparams": { "learning_rate": 0.1 },
            "holdout_dataset_config": {
                "holdout_snapshot_digest": "snap-holdout-frozen-001",
                "training_snapshot_digest": "snap-train-001",
                "primary_metric": "auc",
                "higher_is_better": true,
                "min_samples": 100
            },
            "drift_policy": {
                "min_sample_count": 20,
                "metric_name": "mae",
                "direction": "higher_is_worse",
                "retrain_threshold": 0.15,
                "cooldown_secs": 0,
                "max_auto_retrain_chains": 0,
                "auto_queue_retrain": true
            }
        })
    };

    // 10. Create a clean winner job to test self-approval (initial + retry), Apollo provenance mismatch,
    // compensating rollback (rolled_back + rollback_partial_manual_required), F-03 recovery, F-08 gate,
    // poisoned feedback, and retrain depth cap!
    let good_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            base_job_payload(),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    let winner_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", good_job.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(winner_job.job.status, "completed_winner");
    let winner_digest = winner_job.job.winning_model_digest.clone().unwrap();
    let winner_tr_id = winner_job.job.winning_training_run_id.clone().unwrap();
    let holdout_inv_id = winner_job
        .rounds
        .iter()
        .find(|r| r.selected_as_best)
        .and_then(|r| r.holdout_invocation_id)
        .map(|u| u.to_string());

    // Build Apollo archive with WRONG candidate_digest to trigger Apollo provenance mismatch!
    let wrong_prov = ApolloEvolveProvenance {
        candidate_digest: "e".repeat(64),
        proposal_id: winner_job.job.id.to_string(),
        eval_run_id: winner_tr_id.clone(),
        holdout_eval_run_id: holdout_inv_id.clone(),
        agent_version_id: None,
        delivery_mode: "artifact_backed".to_string(),
    };
    let wrong_manifest = serde_json::to_vec(&json!({ "evolve_provenance": wrong_prov })).unwrap();
    let (wrong_bytes, wrong_archive_digest) =
        build_test_ustar_gzip_archive(&[("release.json", &wrong_manifest)]);
    let (bad_apollo_url, _bad_hub, bad_apollo_handle) =
        spawn_mock_compute_apollo_hub(&wrong_archive_digest, wrong_bytes, &wrong_prov).await;
    let _g_mode = EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE", "apollo");
    let _g_url = EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &bad_apollo_url);

    let rel_bad: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                winner_job.job.id
            ),
            json!({
                "environment": "production",
                "artifact_digest": wrong_archive_digest,
                "apollo": {
                    "solution": "ml-risk-runtime",
                    "solution_version": "2.0.0",
                    "installation_id": "prod-ml-spoke-1"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;

    // 10a. Self-approval blocked on initial pending_approval (403).
    let (st_self1, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_bad.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(st_self1, StatusCode::FORBIDDEN);

    // 10b. Independent approver hits Apollo provenance mismatch -> promotion_failed & live binding untouched!
    let (st_prov_fail, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_bad.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(st_prov_fail, StatusCode::CONFLICT);
    assert_eq!(
        state
            .get_evolve_compute_release(rel_bad.id)
            .await
            .unwrap()
            .status,
        "promotion_failed"
    );
    assert_eq!(
        foundry_state.active_binding_digest().await.as_deref(),
        Some(baseline_digest.as_str())
    );

    // 10c. Self-approval ALSO blocked on retry after promotion_failed (403)!
    let (st_self_retry, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_bad.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(st_self_retry, StatusCode::FORBIDDEN);

    // 10d. Four-eyes reject transitions promotion_failed -> rejected.
    let rejected: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/reject", rel_bad.id),
            json!({ "reason": "bad archive provenance" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(rejected.status, "rejected");
    bad_apollo_handle.abort();

    // 11. Valid Apollo Hub + post-switch probe mismatch -> compensating rollback -> `rolled_back`!
    let good_prov = ApolloEvolveProvenance {
        candidate_digest: winner_digest.clone(),
        proposal_id: winner_job.job.id.to_string(),
        eval_run_id: winner_tr_id,
        holdout_eval_run_id: holdout_inv_id,
        agent_version_id: None,
        delivery_mode: "artifact_backed".to_string(),
    };
    let good_manifest = serde_json::to_vec(&json!({ "evolve_provenance": good_prov })).unwrap();
    let (good_bytes, good_archive_digest) =
        build_test_ustar_gzip_archive(&[("release.json", &good_manifest)]);
    let (good_apollo_url, _good_hub, good_apollo_handle) =
        spawn_mock_compute_apollo_hub(&good_archive_digest, good_bytes, &good_prov).await;
    let _g_url2 = EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &good_apollo_url);

    let rel_rb: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                winner_job.job.id
            ),
            json!({
                "environment": "production",
                "artifact_digest": good_archive_digest,
                "apollo": {
                    "solution": "ml-risk-runtime",
                    "solution_version": "2.0.0",
                    "installation_id": "prod-ml-spoke-1"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    // Inject stale digest reported by health probe after bind_endpoint_model -> compensating rollback succeeds!
    *foundry_state.probe_reported_digest_override.lock().await = Some("7".repeat(64));
    foundry_state
        .fail_rollback_probe
        .store(false, Ordering::SeqCst);
    let (st_rb, rb_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_rb.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(st_rb, StatusCode::CONFLICT, "{rb_body}");
    assert_eq!(
        state
            .get_evolve_compute_release(rel_rb.id)
            .await
            .unwrap()
            .status,
        "rolled_back"
    );
    assert_eq!(
        foundry_state.active_binding_digest().await.as_deref(),
        Some(baseline_digest.as_str())
    );

    // 12. Inject post-switch probe mismatch WHERE rollback readback ALSO fails -> rollback_partial_manual_required!
    let rel_partial: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                winner_job.job.id
            ),
            json!({
                "environment": "production",
                "artifact_digest": good_archive_digest,
                "apollo": {
                    "solution": "ml-risk-runtime",
                    "solution_version": "2.0.0",
                    "installation_id": "prod-ml-spoke-1"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    *foundry_state.probe_reported_digest_override.lock().await = Some("7".repeat(64));
    foundry_state
        .fail_rollback_probe
        .store(true, Ordering::SeqCst);
    let (st_part, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_partial.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(st_part, StatusCode::CONFLICT);
    assert_eq!(
        state
            .get_evolve_compute_release(rel_partial.id)
            .await
            .unwrap()
            .status,
        "rollback_partial_manual_required"
    );

    // Clear probe fault, recover from rollback_partial_manual_required via /rollback (F-03!):
    // Foundry's active binding ALREADY equals baseline_digest, so real Foundry v0.20.0 returns
    // 409 Conflict if rollback_endpoint_model is called again — recovery MUST detect already-active
    // binding, verify live probe readback, and transition rollback_partial_manual_required -> rolled_back!
    foundry_state
        .fail_rollback_probe
        .store(false, Ordering::SeqCst);
    *foundry_state.probe_reported_digest_override.lock().await = None;
    let rollback_calls_before_recovery = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|(t, _)| t == "ontology_rollback_endpoint_model")
        .count();
    let recovered_rollback: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/rollback", rel_partial.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(recovered_rollback.status, "rolled_back");
    assert_eq!(
        recovered_rollback
            .promotion_readback_json
            .as_ref()
            .and_then(|v| v.pointer("/manual_rollback/already_actively_bound"))
            .and_then(Value::as_bool),
        Some(true)
    );
    let rollback_calls_after_recovery = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|(t, _)| t == "ontology_rollback_endpoint_model")
        .count();
    assert_eq!(
        rollback_calls_after_recovery, rollback_calls_before_recovery,
        "F-03: must skip redundant rollback_endpoint_model when Foundry is already actively bound to target digest"
    );

    // 12b. F-08 regression: with ontology_required_policies=[] (real Foundry default) AND recorded
    //      ml_holdout_eval marked passed=false, approve MUST fail closed via second evaluate_bundle_gate
    //      call with requiredPolicies=[{policy, evaluatorKind: 'agent_eval'}] and 0 bind calls!
    let winner_bundle_digest = winner_job
        .job
        .winning_candidate_bundle_digest
        .clone()
        .unwrap();
    {
        let mut evals_map = foundry_state.bundle_evaluations.lock().await;
        if let Some(list) = evals_map.get_mut(&winner_bundle_digest)
            && let Some(first) = list.last_mut()
        {
            first["passed"] = json!(false);
        }
    }
    let rel_f08: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                winner_job.job.id
            ),
            json!({
                "environment": "production",
                "artifact_digest": good_archive_digest,
                "apollo": {
                    "solution": "ml-risk-runtime",
                    "solution_version": "2.0.0",
                    "installation_id": "prod-ml-spoke-1"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    let bind_calls_before_f08 = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|(t, _)| t == "ontology_bind_endpoint_model")
        .count();
    let (st_f08, body_f08) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_f08.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(st_f08, StatusCode::CONFLICT, "{body_f08}");
    assert!(
        body_f08
            .to_string()
            .contains("foundry_bundle_gate_policy_failed"),
        "{body_f08}"
    );
    let bind_calls_after_f08 = foundry_state
        .calls
        .lock()
        .await
        .iter()
        .filter(|(t, _)| t == "ontology_bind_endpoint_model")
        .count();
    assert_eq!(
        bind_calls_after_f08, bind_calls_before_f08,
        "F-08: must never bind live endpoint when release.bundle_policy failed despite gate.policies=[]"
    );
    // Restore passed=true on ml_holdout_eval and retry approving rel_f08 -> succeeds cleanly!
    {
        let mut evals_map = foundry_state.bundle_evaluations.lock().await;
        if let Some(list) = evals_map.get_mut(&winner_bundle_digest)
            && let Some(first) = list.last_mut()
        {
            first["passed"] = json!(true);
        }
    }
    let promoted_ok: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_f08.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "approver-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(promoted_ok.status, "promoted");

    // 13. Cross-scope poisoned outcome rejected (409).
    foundry_state
        .inject_cross_scope_outcome
        .store(true, Ordering::SeqCst);
    let (st_poison, poison_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", winner_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_poison, StatusCode::CONFLICT, "{poison_body}");
    foundry_state
        .inject_cross_scope_outcome
        .store(false, Ordering::SeqCst);

    // 14. retrain_chain_depth >= max_auto_retrain_chains (0 >= 0) suppresses child job queueing!
    *foundry_state.outcome_summary_override.lock().await = Some(json!({
        "owner": "org-alpha",
        "ontology": "RiskOps",
        "endpoint": { "id": inference_ep_id, "name": "infer-prod", "version": "1.0.0" },
        "modelArtifactDigest": winner_digest,
        "invocations": { "total": 100, "succeeded": 100, "failed": 0, "errorRate": 0.0, "truncated": false },
        "outcomes": { "outcomeCount": 60, "labeledOutcomeCount": 60, "distinctInvocationCount": 60, "truncated": false },
        "errorMetrics": {
            "mae": { "count": 60, "mean": 0.25, "min": 0.15, "max": 0.35, "p50": 0.24, "p95": 0.34 }
        },
        "baselineComparison": { "source": "baseline_artifact", "deltas": {} }
    }));
    let capped_fb: IngestMlFeedbackResponse = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", winner_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(capped_fb.recommendation, "retrain_recommended");
    assert!(capped_fb.retrain_job.is_none());
    assert!(
        capped_fb
            .retrain_suppressed_reason
            .as_deref()
            .is_some_and(|r| r.contains("retrain_chain_depth_limit_reached"))
    );

    good_apollo_handle.abort();
    mcp_handle.abort();
    vault_handle.abort();
}

/// F-07 regression: cancelling a compute_ml evolve job while holdout evaluation is strictly in
/// flight MUST preserve `status = "cancelled"`, abort the round, and NEVER stage a Foundry
/// `CandidateBundle` or overwrite status back to `completed_winner`.
#[tokio::test]
async fn compute_ml_mid_holdout_cancellation_preserves_cancelled_and_skips_bundle_staging() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-cancel-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-cancel-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "f".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let entered = Arc::new(tokio::sync::Notify::new());
    let proceed = Arc::new(tokio::sync::Notify::new());
    *foundry_state.pause_on_holdout.lock().await = Some((entered.clone(), proceed.clone()));
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    let created: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_ml",
                "team_id": team.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "max_rounds": 1,
                "allowed_mutation_fields": ["learning_rate"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1 },
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 100
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let app_run = app.clone();
    let job_id = created.job.id;
    let run_task = tokio::spawn(async move {
        request_json::<EvolveJobDetail>(
            app_run,
            json_request_with_headers(
                "POST",
                &format!("/api/evolve/jobs/{job_id}/run"),
                json!({}),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await
    });

    // Wait until candidate holdout evaluation is strictly in flight, then cancel!
    entered.notified().await;
    let cancelled: EvolveJob = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{job_id}/cancel"),
            json!({ "reason": "operator aborted mid-holdout" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cancelled.status, "cancelled");

    // Release holdout response and confirm /run does NOT clobber cancelled or create a CandidateBundle!
    proceed.notify_one();
    let run_result = run_task.await.expect("run task finished");
    assert_eq!(run_result.job.status, "cancelled", "{run_result:?}");
    let persisted = state.get_evolve_job(job_id).await.unwrap();
    assert_eq!(persisted.status, "cancelled");
    assert!(persisted.winning_candidate_bundle_digest.is_none());
    assert!(
        foundry_state.bundles.lock().await.is_empty(),
        "F-07: cancelled job must NEVER create a Foundry CandidateBundle"
    );

    mcp_handle.abort();
    vault_handle.abort();
}

/// P2-4 regression: `resource_scope("evolve_compute_release")` MUST NOT fail open when
/// `release.team_id` is `None` and the referenced MCP server lookup fails; it propagates the
/// error cleanly instead of falling back to `TeamProject { team_id: None, project_id: None }`.
#[tokio::test]
async fn evolve_compute_release_resource_scope_fails_closed_when_team_and_server_missing() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let now = Utc::now();
    let release_id = Uuid::new_v4();
    let missing_server_id = Uuid::new_v4();
    state
        .create_evolve_compute_release(EvolveComputeRelease {
            id: release_id,
            tenant_id: state.current_tenant_id(),
            team_id: None,
            evolve_job_id: Uuid::new_v4(),
            foundry_mcp_server_id: missing_server_id,
            inference_compute_endpoint_id: Uuid::new_v4(),
            training_run_id: "tr-scope-test".to_string(),
            model_artifact_id: "art-scope-test".to_string(),
            model_artifact_digest: "a".repeat(64),
            candidate_bundle_digest: "b".repeat(64),
            bundle_policy: "ml_holdout_eval".to_string(),
            environment: "production".to_string(),
            delivery_mode: "artifact_backed".to_string(),
            apollo_archive_digest: "c".repeat(64),
            apollo_policy_json: json!({}),
            evolve_provenance_json: json!({}),
            status: "pending_approval".to_string(),
            previous_binding_json: None,
            active_binding_id: None,
            reload_receipt_json: None,
            promotion_readback_json: None,
            requested_by: "alice".to_string(),
            approver_subject: None,
            decision_by: None,
            decided_at: None,
            decision_reason: None,
            promoted_by: None,
            promoted_at: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    let operator = Principal {
        tenant_id: state.current_tenant_id(),
        subject_id: "scoped-operator-bob".to_string(),
        roles: vec![Role::Operator],
        roles_from_credentials: false,
    };
    let auth_req = AuthorizationRequest {
        tenant_id: state.current_tenant_id(),
        permission: Permission::Admin,
        resource_type: "evolve_compute_release".to_string(),
        resource_id: Some(release_id),
    };
    let scope_err = enforce_resource_scope(&state, &operator, &auth_req)
        .await
        .expect_err("missing team_id + missing MCP server MUST fail closed instead of TeamProject(None, None)");
    assert_eq!(scope_err.status, StatusCode::NOT_FOUND);
}

/// Live Postgres 17 migration `0098_evolve_compute_ml_loop.sql` constraint, idempotency,
/// and forced cross-tenant RLS isolation test for `evolve_compute_releases`, `evolve_jobs`,
/// and `evolve_job_rounds`.
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_evolve_compute_ml_migration_0098_constraints_and_forced_tenant_rls() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-pg-compute-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-pg-compute-token");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await
        .expect("connect bootstrap postgres");
    run_migrations(&bootstrap_pool)
        .await
        .expect("run migrations first pass");

    // Verify 0098 SQL is idempotent when re-applied.
    let sql_0098 = include_str!("../../../../db/migrations/0098_evolve_compute_ml_loop.sql");
    bootstrap_pool
        .execute(sql_0098)
        .await
        .expect("0098 migration must be idempotent");

    // Verify ENABLE + FORCE ROW LEVEL SECURITY on all three evolve tables in pg_class.
    for table in [
        "evolve_jobs",
        "evolve_job_rounds",
        "evolve_compute_releases",
    ] {
        let (rls_enabled, rls_forced): (bool, bool) = sqlx::query_as(
            "SELECT relrowsecurity, relforcerowsecurity
             FROM pg_class
             WHERE relname = $1 AND relnamespace = 'public'::regnamespace",
        )
        .bind(table)
        .fetch_one(&bootstrap_pool)
        .await
        .expect("query pg_class RLS flags");
        assert!(rls_enabled, "{table} must have RLS enabled");
        assert!(rls_forced, "{table} must have FORCE ROW LEVEL SECURITY");
    }

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tid, label) in [(tenant_a, "a"), (tenant_b, "b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tid)
            .bind(format!("PG Compute ML Tenant {label}"))
            .bind(format!("pg-compute-ml-{label}-{}", tid.simple()))
            .execute(&bootstrap_pool)
            .await
            .expect("insert tenant");
    }

    // Create a non-BYPASSRLS role to verify genuine Postgres RLS enforcement across tenants.
    let rls_role = format!(
        "evolve_ml_rls_{}",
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
        .expect("create non-bypassrls role");
    bootstrap_pool
        .execute(
            format!(
                "GRANT USAGE ON SCHEMA public TO {rls_role};
                 GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {rls_role};"
            )
            .as_str(),
        )
        .await
        .expect("grant table permissions to rls role");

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
        .expect("connect non-bypassrls tenant-routed postgres");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = ProcessRole::Api;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    state.tenant_id = tenant_a;
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let app = build_router(state.clone());

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "a".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let tenant_req = |method: &str, uri: &str, tid: Uuid, subject: &str, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mdn-agents-subject", subject)
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tid.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid request")
    };

    // Provision org + team + secret + MCP server under Tenant A.
    let org_a: Organization = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/organizations",
            tenant_a,
            "pg-admin-a",
            json!({ "name": "PG ML Org A", "slug": format!("pg-ml-org-a-{}", Uuid::new_v4().simple()) }),
        ),
    )
    .await;
    let team_a: Team = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/organizations/{}/teams", org_a.id),
            tenant_a,
            "pg-admin-a",
            json!({ "name": "PG ML Team A", "slug": format!("pg-ml-team-a-{}", Uuid::new_v4().simple()) }),
        ),
    )
    .await;
    let (sec_status, sec_body) = request_value(
        app.clone(),
        tenant_req(
            "POST",
            "/api/vault/secrets",
            tenant_a,
            "pg-admin-a",
            json!({
                "name": format!("pg-ml-secret-{}", Uuid::new_v4().simple()),
                "path": "mcp/foundry-compute",
                "key": "bearer_token",
                "scope_type": "team",
                "scope_id": team_a.id
            }),
        ),
    )
    .await;
    assert_eq!(sec_status, StatusCode::OK, "{sec_body}");
    let server_a: McpServerRecord = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team_a.id),
            tenant_a,
            "pg-admin-a",
            json!({
                "name": format!("pg-foundry-ml-{}", Uuid::new_v4().simple()),
                "transport": "streamable_http",
                "tool_allowlist": all_compute_ml_tool_allowlist(),
                "config": {
                    "endpoint": mcp_url,
                    "auth_secret_ref": "vault:mcp/foundry-compute#bearer_token",
                    "pinned_ontology": "RiskOps",
                    "pinned_organization_id": "org-alpha"
                }
            }),
        ),
    )
    .await;

    // Create + run compute_ml job in Postgres under Tenant A.
    let created_a: EvolveJobDetail = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/evolve/jobs",
            tenant_a,
            "pg-author-a",
            json!({
                "target_kind": "compute_ml",
                "team_id": team_a.id,
                "foundry_mcp_server_id": server_a.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "max_rounds": 1,
                "allowed_mutation_fields": ["learning_rate"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1 },
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 100
                },
                "drift_policy": {
                    "min_sample_count": 20,
                    "metric_name": "mae",
                    "direction": "higher_is_worse",
                    "retrain_threshold": 0.15,
                    "cooldown_secs": 3600,
                    "max_auto_retrain_chains": 3,
                    "auto_queue_retrain": true
                }
            }),
        ),
    )
    .await;
    let finished_a: EvolveJobDetail = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created_a.job.id),
            tenant_a,
            "pg-author-a",
            json!({}),
        ),
    )
    .await;
    assert_eq!(finished_a.job.status, "completed_winner");

    let winner_digest_a = finished_a.job.winning_model_digest.clone().unwrap();
    let winner_tr_a = finished_a.job.winning_training_run_id.clone().unwrap();
    let holdout_inv_a = finished_a
        .rounds
        .iter()
        .find(|r| r.selected_as_best)
        .and_then(|r| r.holdout_invocation_id)
        .map(|u| u.to_string());
    let prov_a = ApolloEvolveProvenance {
        candidate_digest: winner_digest_a.clone(),
        proposal_id: finished_a.job.id.to_string(),
        eval_run_id: winner_tr_a,
        holdout_eval_run_id: holdout_inv_a,
        agent_version_id: None,
        delivery_mode: "artifact_backed".to_string(),
    };
    let manifest_a = serde_json::to_vec(&json!({ "evolve_provenance": prov_a })).unwrap();
    let (archive_bytes_a, archive_digest) =
        build_test_ustar_gzip_archive(&[("release.json", &manifest_a)]);
    let (apollo_url_a, _apollo_hub_a, apollo_handle_a) =
        spawn_mock_compute_apollo_hub(&archive_digest, archive_bytes_a, &prov_a).await;
    let _g_apollo_mode = EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE", "apollo");
    let _g_apollo_url = EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &apollo_url_a);

    // P2-1 regression on live Postgres 17: 4x concurrent request-compute-release MUST create
    // strictly 1 pending_approval release (200) and reject the other 3 with 409 Conflict!
    let mut release_futs = Vec::new();
    for _ in 0..4 {
        let app_c = app.clone();
        let uri = format!(
            "/api/evolve/jobs/{}/request-compute-release",
            finished_a.job.id
        );
        let body = json!({
            "environment": "production",
            "artifact_digest": archive_digest,
            "apollo": {
                "solution": "ml-risk-runtime",
                "solution_version": "2.0.0",
                "installation_id": "prod-ml-spoke-1"
            }
        });
        release_futs.push(async move {
            request_value(
                app_c,
                tenant_req("POST", &uri, tenant_a, "pg-author-a", body),
            )
            .await
        });
    }
    let release_results = futures_util::future::join_all(release_futs).await;
    let created_releases: Vec<EvolveComputeRelease> = release_results
        .iter()
        .filter(|(st, _)| *st == StatusCode::OK)
        .map(|(_, body)| serde_json::from_value(body.clone()).expect("valid release JSON"))
        .collect();
    let conflict_releases = release_results
        .iter()
        .filter(|(st, _)| *st == StatusCode::CONFLICT)
        .count();
    assert_eq!(
        created_releases.len(),
        1,
        "P2-1: expected strictly 1 release created under 4x concurrency, got {release_results:?}"
    );
    assert_eq!(conflict_releases, 3, "{release_results:?}");
    let release_a = created_releases.into_iter().next().unwrap();
    assert_eq!(release_a.status, "pending_approval");

    // Verify Tenant B CANNOT read Tenant A's evolve_job or evolve_compute_release via REST API!
    let (st_b_job, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/jobs/{}", finished_a.job.id))
            .header("x-mdn-agents-subject", "pg-admin-b")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_b.to_string())
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st_b_job, StatusCode::NOT_FOUND);

    let (st_b_rel, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/compute-releases/{}", release_a.id))
            .header("x-mdn-agents-subject", "pg-admin-b")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_b.to_string())
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st_b_rel, StatusCode::NOT_FOUND);

    // Direct SQL RLS verification under non-BYPASSRLS role switched to Tenant B: 0 rows visible across all 3 tables!
    let mut conn_b = pool.acquire().await.expect("acquire rls conn");
    conn_b
        .execute(format!("SET mandoforge.tenant_id = '{tenant_b}'").as_str())
        .await
        .expect("set tenant b");
    for table in [
        "evolve_jobs",
        "evolve_job_rounds",
        "evolve_compute_releases",
    ] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&mut *conn_b)
            .await
            .expect("count under tenant b");
        assert_eq!(
            count, 0,
            "FORCE ROW LEVEL SECURITY leaked {table} rows from tenant A to tenant B!"
        );
    }

    // Verify DB-level constraints fail closed on invalid inserts under Tenant A!
    conn_b
        .execute(format!("SET mandoforge.tenant_id = '{tenant_a}'").as_str())
        .await
        .expect("set tenant a");

    // (a) compute_ml with delivery_mode='behavior_config_only' MUST fail CHECK constraint (23514).
    let bad_mode_err = sqlx::query(
        "INSERT INTO evolve_jobs (
            id, tenant_id, target_kind, objective, delivery_mode, allowed_mutation_fields,
            max_rounds, trials_per_candidate, max_token_budget, max_duration_secs, status,
            foundry_mcp_server_id, training_compute_endpoint_id, inference_compute_endpoint_id,
            holdout_dataset_config_json, created_by
         ) VALUES (
            $1, $2, 'compute_ml', 'maximize_quality', 'behavior_config_only', '[\"lr\"]'::jsonb,
            1, 1, 1000, 60, 'queued', $3, $4, $5, '{}'::jsonb, 'sql-check'
         )",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_a)
    .bind(server_a.id)
    .bind(training_ep_id)
    .bind(inference_ep_id)
    .execute(&mut *conn_b)
    .await
    .expect_err("compute_ml behavior_config_only must fail CHECK constraint");
    assert_eq!(
        bad_mode_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );

    // (b) evolve_compute_releases self-approval (decision_by == requested_by) MUST fail CHECK constraint (23514).
    let bad_four_eyes =
        sqlx::query("UPDATE evolve_compute_releases SET decision_by = requested_by WHERE id = $1")
            .bind(release_a.id)
            .execute(&mut *conn_b)
            .await
            .expect_err("four-eyes CHECK constraint must reject decision_by = requested_by");
    assert_eq!(
        bad_four_eyes
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );

    // (c) evolve_compute_releases invalid non-64-hex digest MUST fail CHECK constraint (23514).
    let bad_digest = sqlx::query(
        "UPDATE evolve_compute_releases SET apollo_archive_digest = 'not-a-hex-digest' WHERE id = $1",
    )
    .bind(release_a.id)
    .execute(&mut *conn_b)
    .await
    .expect_err("64-hex CHECK constraint must reject malformed apollo_archive_digest");
    assert_eq!(
        bad_digest
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );

    // F-04 regression on live Postgres 17: promote release_a, inject drifted summary, and fire
    // 6x CONCURRENT POST /api/evolve/jobs/{id}/ingest-ml-feedback requests! Strictly 1 child
    // retrain job MUST be created and 5 MUST be suppressed (with DB partial unique index enforced).
    let promoted_a: EvolveComputeRelease = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", release_a.id),
            tenant_a,
            "pg-approver-a",
            json!({}),
        ),
    )
    .await;
    assert_eq!(promoted_a.status, "promoted");

    *foundry_state.outcome_summary_override.lock().await = Some(json!({
        "owner": "org-alpha",
        "ontology": "RiskOps",
        "endpoint": { "id": inference_ep_id, "name": "infer-prod", "version": "1.0.0" },
        "modelArtifactDigest": winner_digest_a,
        "invocations": { "total": 200, "succeeded": 198, "failed": 2, "errorRate": 0.01, "truncated": false },
        "outcomes": { "outcomeCount": 80, "labeledOutcomeCount": 80, "distinctInvocationCount": 80, "truncated": false },
        "errorMetrics": {
            "mae": { "count": 80, "mean": 0.25, "min": 0.12, "max": 0.35, "p50": 0.24, "p95": 0.34 }
        },
        "baselineComparison": { "source": "baseline_artifact", "deltas": {} }
    }));
    let mut fb_futs = Vec::new();
    for _ in 0..6 {
        let app_c = app.clone();
        let uri = format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished_a.job.id);
        fb_futs.push(async move {
            request_json::<IngestMlFeedbackResponse>(
                app_c,
                tenant_req("POST", &uri, tenant_a, "pg-ops-a", json!({})),
            )
            .await
        });
    }
    let fb_results = futures_util::future::join_all(fb_futs).await;
    let created_children: Vec<Uuid> = fb_results
        .iter()
        .filter_map(|r| r.retrain_job.as_ref().map(|j| j.id))
        .collect();
    let suppressed_children = fb_results
        .iter()
        .filter(|r| {
            r.retrain_job.is_none()
                && r.retrain_suppressed_reason
                    .as_deref()
                    .is_some_and(|s| s.contains("retrain_job_already_active"))
        })
        .count();
    assert_eq!(
        created_children.len(),
        1,
        "F-04: concurrent 6x ingest-ml-feedback MUST create strictly 1 child retrain job, got {created_children:?}"
    );
    assert_eq!(
        suppressed_children, 5,
        "F-04: expected 5 suppressed responses with retrain_job_already_active, got {fb_results:?}"
    );
    let persisted_children: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM evolve_jobs WHERE tenant_id = $1 AND parent_job_id = $2",
    )
    .bind(tenant_a)
    .bind(finished_a.job.id)
    .fetch_one(&mut *conn_b)
    .await
    .expect("count children");
    assert_eq!(persisted_children, 1);

    // (d) Direct SQL verify partial unique index uq_evolve_jobs_active_retrain_child rejects duplicate active child (23505).
    let dup_child_err = sqlx::query(
        "INSERT INTO evolve_jobs (
            id, tenant_id, target_kind, objective, delivery_mode, allowed_mutation_fields,
            max_rounds, trials_per_candidate, max_token_budget, max_duration_secs, status,
            foundry_mcp_server_id, training_compute_endpoint_id, inference_compute_endpoint_id,
            holdout_dataset_config_json, parent_job_id, retrain_chain_depth, created_by
         ) VALUES (
            $1, $2, 'compute_ml', 'maximize_quality', 'artifact_backed', '[\"lr\"]'::jsonb,
            1, 1, 1000, 60, 'queued', $3, $4, $5, '{}'::jsonb, $6, 1, 'sql-dup-check'
         )",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_a)
    .bind(server_a.id)
    .bind(training_ep_id)
    .bind(inference_ep_id)
    .bind(finished_a.job.id)
    .execute(&mut *conn_b)
    .await
    .expect_err("uq_evolve_jobs_active_retrain_child must reject second active child");
    assert_eq!(
        dup_child_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );

    apollo_handle_a.abort();
    drop(conn_b);
    pool.close().await;
    // Cleanup temporary RLS test role cleanly.
    let _ = bootstrap_pool
        .execute(format!("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {rls_role}; REVOKE USAGE ON SCHEMA public FROM {rls_role}; DROP ROLE IF EXISTS {rls_role};").as_str())
        .await;
    bootstrap_pool.close().await;
    mcp_handle.abort();
    vault_handle.abort();
}

/// Round-3 regressions for R2-01 (forbid rollback to promoted release model_artifact_digest) and
/// R2-02 (preserve persistent forward watermark when pages_truncated==true or explicit since_observed_at).
#[tokio::test]
async fn compute_ml_r2_01_forbids_rollback_to_promoted_digest_and_r2_02_preserves_watermark() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-r2-01-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-r2-01-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "c".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    let created: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_ml",
                "team_id": team.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "max_rounds": 1,
                "allowed_mutation_fields": ["learning_rate"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1 },
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 100
                },
                "drift_policy": {
                    "min_sample_count": 20,
                    "metric_name": "mae",
                    "direction": "higher_is_worse",
                    "retrain_threshold": 0.15,
                    "cooldown_secs": 3600,
                    "max_auto_retrain_chains": 2,
                    "auto_queue_retrain": false
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "r2-requester"),
            ],
        ),
    )
    .await;
    let finished: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "r2-requester"),
            ],
        ),
    )
    .await;
    assert_eq!(finished.job.status, "completed_winner");
    let winner_digest = finished.job.winning_model_digest.clone().unwrap();
    let winner_tr_id = finished.job.winning_training_run_id.clone().unwrap();
    let holdout_inv_id = finished
        .rounds
        .iter()
        .find(|r| r.selected_as_best)
        .and_then(|r| r.holdout_invocation_id)
        .map(|u| u.to_string());

    let prov = ApolloEvolveProvenance {
        candidate_digest: winner_digest.clone(),
        proposal_id: finished.job.id.to_string(),
        eval_run_id: winner_tr_id,
        holdout_eval_run_id: holdout_inv_id,
        agent_version_id: None,
        delivery_mode: "artifact_backed".to_string(),
    };
    let manifest_bytes = serde_json::to_vec(&json!({ "evolve_provenance": prov })).unwrap();
    let (archive_bytes, archive_digest) =
        build_test_ustar_gzip_archive(&[("release.json", &manifest_bytes)]);
    let (apollo_url, _hub, apollo_handle) =
        spawn_mock_compute_apollo_hub(&archive_digest, archive_bytes, &prov).await;
    let _g_apollo_mode = EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE", "apollo");
    let _g_apollo_url = EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &apollo_url);

    let rel: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                finished.job.id
            ),
            json!({
                "environment": "production",
                "artifact_digest": archive_digest,
                "apollo": {
                    "solution": "ml-risk-runtime",
                    "solution_version": "2.0.0",
                    "installation_id": "prod-ml-spoke-1"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "r2-requester"),
            ],
        ),
    )
    .await;
    let promoted: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "r2-approver"),
            ],
        ),
    )
    .await;
    assert_eq!(promoted.status, "promoted");

    // R2-01: Rolling back to the release's own promoted digest (bare or sha256:-prefixed) MUST
    // return 400 Bad Request, leave release status == "promoted", and skip any rollback short-circuit!
    let calls_before_r2_01 = foundry_state.calls.lock().await.len();
    for bad_target in [winner_digest.clone(), format!("sha256:{winner_digest}")] {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/evolve/compute-releases/{}/rollback", promoted.id),
                json!({ "target_artifact_digest": bad_target }),
                &[
                    ("x-mdn-agents-roles", "admin"),
                    ("x-mdn-agents-subject", "r2-approver"),
                ],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body.to_string()
                .contains("target_model_artifact_digest must differ from promoted release model_artifact_digest"),
            "{body}"
        );
    }
    assert_eq!(
        state
            .get_evolve_compute_release(promoted.id)
            .await
            .unwrap()
            .status,
        "promoted",
        "R2-01: release must remain 'promoted' after rejected same-digest rollback"
    );
    assert_eq!(
        foundry_state.calls.lock().await.len(),
        calls_before_r2_01,
        "R2-01: must reject same-digest rollback before touching Foundry endpoints or bindings"
    );

    // R2-02: Establish initial watermark at T5, then inject burst [T6(poisoned), T7, T8, T9].
    *foundry_state.outcomes.lock().await = vec![json!({
        "id": "00000000-0000-4000-8000-000000000005",
        "invocationId": Uuid::new_v4(),
        "endpointId": inference_ep_id,
        "modelArtifactDigest": winner_digest,
        "observedAt": "2026-12-09T10:00:05.000000Z",
        "errorMetrics": { "mae": 0.08 }
    })];
    let init_fb: IngestMlFeedbackResponse = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({ "page_limit": 2, "max_pages": 5 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(init_fb.outcomes_fetched, 1);
    assert_eq!(
        init_fb.next_cursor.as_deref(),
        Some("2026-12-09T10:00:05.000000Z")
    );

    // Append burst: T6 (cross-scope poison!), T7, T8, T9.
    {
        let mut outcomes = foundry_state.outcomes.lock().await;
        outcomes.push(json!({
            "id": "00000000-0000-4000-8000-000000000006",
            "invocationId": Uuid::new_v4(),
            "endpointId": Uuid::new_v4(),
            "modelArtifactDigest": "0".repeat(64),
            "observedAt": "2026-12-09T10:00:06.000000Z",
            "errorMetrics": { "mae": 0.99 }
        }));
        for (sec, id_suffix) in [(7, "0007"), (8, "0008"), (9, "0009")] {
            outcomes.push(json!({
                "id": format!("00000000-0000-4000-8000-00000000{id_suffix}"),
                "invocationId": Uuid::new_v4(),
                "endpointId": inference_ep_id,
                "modelArtifactDigest": winner_digest,
                "observedAt": format!("2026-12-09T10:00:0{sec}.000000Z"),
                "errorMetrics": { "mae": 0.08 }
            }));
        }
    }

    // Call A (limit=2, max_pages=1 -> pages_truncated=true): fetches T9, T8 ONLY, and MUST keep
    // job.last_feedback_cursor pinned at T5 (NEVER advance to T9!).
    let trunc_fb: IngestMlFeedbackResponse = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({ "page_limit": 2, "max_pages": 1 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(trunc_fb.outcomes_fetched, 2);
    assert_eq!(
        trunc_fb
            .job
            .post_deploy_observation_json
            .as_ref()
            .and_then(|v| v.get("pages_truncated"))
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        trunc_fb.next_cursor.as_deref(),
        Some("2026-12-09T10:00:05.000000Z"),
        "R2-02: pages_truncated==true must NOT advance persistent watermark to T9"
    );

    // Call B (limit=2, max_pages=10): drains all remaining outcomes from T5 -> MUST detect cross-scope T6!
    let (st_poison, poison_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({ "page_limit": 2, "max_pages": 10 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st_poison, StatusCode::CONFLICT, "{poison_body}");
    assert!(
        poison_body.to_string().contains("feedback_scope_mismatch"),
        "{poison_body}"
    );

    // Replace poisoned T6 with valid in-scope T6, then verify explicit since_observed_at does NOT
    // mutate persistent job.last_feedback_cursor!
    {
        let mut outcomes = foundry_state.outcomes.lock().await;
        outcomes[1] = json!({
            "id": "00000000-0000-4000-8000-000000000006",
            "invocationId": Uuid::new_v4(),
            "endpointId": inference_ep_id,
            "modelArtifactDigest": winner_digest,
            "observedAt": "2026-12-09T10:00:06.000000Z",
            "errorMetrics": { "mae": 0.08 }
        });
    }
    let adhoc_fb: IngestMlFeedbackResponse = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({
                "since_observed_at": "2026-12-09T10:00:08.000000Z",
                "page_limit": 2,
                "max_pages": 5
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(adhoc_fb.outcomes_fetched, 2);
    assert_eq!(
        adhoc_fb.next_cursor.as_deref(),
        Some("2026-12-09T10:00:05.000000Z"),
        "R2-02: explicit since_observed_at must NOT advance persistent watermark past unread T6/T7"
    );

    // Call C (untruncated full drain): fetches all 4 new outcomes T9, T8, T7, T6 (deduping T5)
    // and now advances persistent watermark cleanly to T9!
    let drained_fb: IngestMlFeedbackResponse = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({ "page_limit": 2, "max_pages": 10 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(drained_fb.outcomes_fetched, 4, "{drained_fb:?}");
    assert_eq!(
        drained_fb.next_cursor.as_deref(),
        Some("2026-12-09T10:00:09.000000Z")
    );

    apollo_handle.abort();
    mcp_handle.abort();
    vault_handle.abort();
}

/// Round-3 regression for R2-03: blocks holdout anti-leakage bypasses via `allowed_mutation_fields`,
/// `baseline_hyperparams`, `parameter_bounds` (reserved keys & holdout values), URI dot-segments
/// (`/./`, `/../`), percent-encoding (`%2d`, `%252d`), and embedded `@sha256:<64hex>` digests.
#[tokio::test]
async fn compute_ml_r2_03_blocks_hyperparam_and_uri_canonicalization_holdout_leakage() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-r2-03-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-r2-03-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "d".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state);
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    let base_payload = || {
        json!({
            "target_kind": "compute_ml",
            "team_id": team.id,
            "foundry_mcp_server_id": server.id,
            "training_compute_endpoint_id": training_ep_id,
            "inference_compute_endpoint_id": inference_ep_id,
            "objective": "maximize_quality",
            "max_rounds": 1,
            "allowed_mutation_fields": ["learning_rate"],
            "parameter_bounds": {
                "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
            },
            "baseline_hyperparams": { "learning_rate": 0.1 },
            "holdout_dataset_config": {
                "holdout_snapshot_digest": "s3://ml-bucket/datasets/fwa-v1",
                "training_snapshot_digest": "s3://ml-bucket/datasets/train-v1",
                "holdout_split_name": "holdout_gold",
                "training_split_name": "train_silver",
                "primary_metric": "auc",
                "higher_is_better": true,
                "min_samples": 100
            }
        })
    };

    // 1. Reserved key in allowed_mutation_fields rejected (400).
    let mut p = base_payload();
    p["allowed_mutation_fields"] = json!(["datasetSnapshotDigest"]);
    p["parameter_bounds"] = json!({
        "datasetSnapshotDigest": { "kind": "enum", "allowed_values": ["snap-a"], "default": "snap-a" }
    });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 2. Reserved key in baseline_hyperparams rejected (400).
    let mut p = base_payload();
    p["baseline_hyperparams"] = json!({
        "learning_rate": 0.1,
        "datasetSnapshotDigest": "snap-train-safe",
        "holdoutSplitName": "train_silver"
    });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 3. Reserved key in parameter_bounds rejected (400).
    let mut p = base_payload();
    p["parameter_bounds"]["holdoutSplitName"] = json!({
        "kind": "enum",
        "allowed_values": ["train_silver"],
        "default": "train_silver"
    });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 4. Custom non-reserved key in baseline_hyperparams carrying holdout snapshot/split rejected (400).
    for leaked_val in [
        "s3://ml-bucket/datasets/fwa-v1",
        "s3://ml-bucket/datasets/sub/../fwa%2dv1",
        "holdout_gold",
        "holdout%5fgold",
    ] {
        let mut p = base_payload();
        p["baseline_hyperparams"] = json!({ "learning_rate": 0.1, "custom_src": leaked_val });
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/evolve/jobs",
                p,
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "baseline_hyperparams={leaked_val}: {body}"
        );
    }

    // 5. Enum parameter_bounds allowed_values / default carrying holdout snapshot or split rejected (400).
    let mut p = base_payload();
    p["allowed_mutation_fields"] = json!(["learning_rate", "feature_tag"]);
    p["parameter_bounds"]["feature_tag"] = json!({
        "kind": "enum",
        "allowed_values": ["safe_tag", "s3://ml-bucket/datasets/./fwa%2dv1"],
        "default": "safe_tag"
    });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");

    // 6. URI dot-segments (/./, /../) and percent-encoding (%2d, %252d) rejected (400).
    for alias in [
        "s3://ml-bucket/datasets/./fwa-v1",
        "s3://ml-bucket/datasets/sub/../fwa-v1",
        "s3://ml-bucket/datasets/fwa%2dv1",
        "s3://ml-bucket/datasets/fwa%252dv1",
        "s3://ml-bucket/datasets/sub%2f..%2ffwa%2Dv1?part=1#top",
    ] {
        let mut p = base_payload();
        p["holdout_dataset_config"]["training_snapshot_digest"] = json!(alias);
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/evolve/jobs",
                p,
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "URI alias={alias}: {body}");
    }

    // 7. Embedded 64-hex SHA-256 digest (oci://...@sha256:<hex> vs bare <hex>, both directions) rejected (400).
    let hex_b = "b".repeat(64);
    let oci_wrapped = format!("oci://registry.internal/ds@sha256:{hex_b}");
    for (h_snap, t_snap) in [(&hex_b, &oci_wrapped), (&oci_wrapped, &hex_b)] {
        let mut p = base_payload();
        p["holdout_dataset_config"]["holdout_snapshot_digest"] = json!(h_snap);
        p["holdout_dataset_config"]["training_snapshot_digest"] = json!(t_snap);
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/evolve/jobs",
                p,
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "h={h_snap} t={t_snap}: {body}");
    }

    mcp_handle.abort();
    vault_handle.abort();
}

/// Round-4 regression for R3-01 (unchecked UTF-8 byte-slice panic `s[..7]` in
/// `canonicalize_dataset_identifier` on multi-byte UTF-8 and `%XX` sequences) plus P2 hardening
/// for JSON object keys and query-hidden holdout URIs/digests.
#[tokio::test]
async fn compute_ml_r3_01_utf8_percent_decode_never_panics_and_hardens_object_keys_and_query_digests()
 {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-compute-r3-01-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-compute-r3-01-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "e".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state);
    let (team, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;

    let base_payload = || {
        json!({
            "target_kind": "compute_ml",
            "team_id": team.id,
            "foundry_mcp_server_id": server.id,
            "training_compute_endpoint_id": training_ep_id,
            "inference_compute_endpoint_id": inference_ep_id,
            "objective": "maximize_quality",
            "max_rounds": 1,
            "allowed_mutation_fields": ["learning_rate"],
            "parameter_bounds": {
                "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 }
            },
            "baseline_hyperparams": { "learning_rate": 0.1 },
            "holdout_dataset_config": {
                "holdout_snapshot_digest": "s3://ml-bucket/datasets/fwa-v1",
                "training_snapshot_digest": "s3://ml-bucket/datasets/train-v1",
                "holdout_split_name": "holdout_gold",
                "training_split_name": "train_silver",
                "primary_metric": "auc",
                "higher_is_better": true,
                "min_samples": 100
            }
        })
    };

    // 1. All 4 exact R3-01 live panic repro inputs MUST succeed cleanly with 200 OK (zero panic)!
    let mut p_ff = base_payload();
    p_ff["holdout_dataset_config"]["training_snapshot_digest"] = json!("s3://a%ff/train-v1");
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p_ff,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "s3://a%ff/train-v1: {body}");

    let mut p_utf8_pct = base_payload();
    p_utf8_pct["holdout_dataset_config"]["training_snapshot_digest"] =
        json!("s3://a%c3%a9/train-v1");
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p_utf8_pct,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "s3://a%c3%a9/train-v1: {body}");

    let mut p_cjk_hp = base_payload();
    p_cjk_hp["baseline_hyperparams"] = json!({ "learning_rate": 0.1, "note": "模型训练配置" });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p_cjk_hp,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "CJK baseline_hyperparams: {body}");

    let mut p_cjk_holdout = base_payload();
    p_cjk_holdout["holdout_dataset_config"]["holdout_snapshot_digest"] = json!("数据集测试快照");
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p_cjk_holdout,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "CJK holdout_snapshot_digest: {body}");

    // Matching CJK holdout == sha256:CJK training MUST return 400 (not panic!).
    let mut p_cjk_leak = base_payload();
    p_cjk_leak["holdout_dataset_config"]["holdout_snapshot_digest"] = json!("数据集测试快照");
    p_cjk_leak["holdout_dataset_config"]["training_snapshot_digest"] =
        json!("sha256:数据集测试快照");
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p_cjk_leak,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "CJK holdout leakage: {body}");

    // 2. P2 hardening: JSON object keys referencing holdout_snapshot_digest rejected (400).
    let mut p_obj_key = base_payload();
    p_obj_key["execution_config"] = json!({
        "training_input_base": {
            "dataset_weights": {
                "s3://ml-bucket/datasets/fwa-v1": 0.5
            }
        }
    });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p_obj_key,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "object key holdout: {body}");

    // 3. P2 hardening: query-hidden holdout URI & query-hidden 64-hex digest rejected (400).
    let mut p_query_uri = base_payload();
    p_query_uri["execution_config"] = json!({
        "training_input_base": {
            "custom_src": "s3://ml-bucket/datasets/train-v1?also=s3://ml-bucket/datasets/fwa-v1"
        }
    });
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p_query_uri,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "query URI holdout: {body}");

    let hex_c = "c".repeat(64);
    let mut p_query_hex = base_payload();
    p_query_hex["holdout_dataset_config"]["holdout_snapshot_digest"] = json!(hex_c);
    p_query_hex["holdout_dataset_config"]["training_snapshot_digest"] =
        json!(format!("s3://ml-bucket/datasets/train-v1?also={hex_c}"));
    let (st, body) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            p_query_hex,
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "query 64-hex holdout: {body}");

    mcp_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn evolve_compute_release_approver_rbac_four_eyes_and_team_isolation() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let (vault_url, vault_handle) =
        spawn_mock_compute_vault("vault-rbac-token", MOCK_FOUNDRY_BEARER).await;
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _g_provider = EnvVarGuard::set("MDN_AGENTS_SECRET_PROVIDER", "vault");
    let _g_vaddr = EnvVarGuard::set("MDN_AGENTS_VAULT_ADDR", &vault_url);
    let _g_vmount = EnvVarGuard::set("MDN_AGENTS_VAULT_MOUNT", "secret");
    let _g_vtok = EnvVarGuard::set("MDN_AGENTS_VAULT_TOKEN", "vault-rbac-token");

    let training_ep_id = Uuid::new_v4();
    let inference_ep_id = Uuid::new_v4();
    let baseline_digest = "a".repeat(64);
    let foundry_state = MockFoundryComputeState::new(
        training_ep_id,
        inference_ep_id,
        "art-baseline-v0",
        &baseline_digest,
        false,
    );
    let (mcp_url, mcp_handle) = spawn_mock_foundry_compute_mcp(foundry_state.clone()).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (team_a, server) =
        setup_team_and_foundry_mcp_server(&app, &mcp_url, all_compute_ml_tool_allowlist()).await;
    let team_b: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", team_a.organization_id),
            json!({ "name": "Other ML Team", "slug": format!("ml-team-b-{}", Uuid::new_v4().simple()) }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Enroll team-scoped roles in Team A and an Approver strictly in Team B.
    for (sub, role, tid) in [
        ("approver-team-a", "approver", team_a.id),
        ("approver-team-b", "approver", team_b.id),
        ("operator-team-a", "operator", team_a.id),
        ("worker-team-a", "worker", team_a.id),
        ("viewer-team-a", "viewer", team_a.id),
    ] {
        let (ms, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/organizations/{}/memberships", team_a.organization_id),
                json!({ "user_id": sub, "role": role, "team_id": tid }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(ms, StatusCode::OK);
    }

    // Create & run compute_ml job to obtain a verified winner.
    let created: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "target_kind": "compute_ml",
                "team_id": team_a.id,
                "foundry_mcp_server_id": server.id,
                "training_compute_endpoint_id": training_ep_id,
                "inference_compute_endpoint_id": inference_ep_id,
                "baseline_model_artifact_id": "art-baseline-v0",
                "baseline_model_digest": baseline_digest,
                "objective": "maximize_quality",
                "delivery_mode": "artifact_backed",
                "max_rounds": 2,
                "max_compute_budget_usd": 25.0,
                "allowed_mutation_fields": ["learning_rate", "max_depth"],
                "parameter_bounds": {
                    "learning_rate": { "kind": "float", "min": 0.01, "max": 0.3, "step": 0.05, "default": 0.1 },
                    "max_depth": { "kind": "int", "min": 3, "max": 10, "step": 1, "default": 6 }
                },
                "baseline_hyperparams": { "learning_rate": 0.1, "max_depth": 6 },
                "model_name": "fwa-risk-scorer",
                "ontology_release": mock_active_ontology_release_digest(),
                "bundle_policy": "ml_holdout_eval",
                "holdout_dataset_config": {
                    "holdout_snapshot_digest": "snap-holdout-frozen-001",
                    "training_snapshot_digest": "snap-train-001",
                    "holdout_split_name": "holdout_v1",
                    "training_split_name": "train_v1",
                    "primary_metric": "auc",
                    "higher_is_better": true,
                    "min_samples": 500,
                    "min_primary_metric": 0.80
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ml-admin-owner"),
            ],
        ),
    )
    .await;
    let finished: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ml-admin-owner"),
            ],
        ),
    )
    .await;
    assert_eq!(finished.job.status, "completed_winner", "{finished:?}");
    let winner_digest = finished.job.winning_model_digest.clone().unwrap();
    let winner_tr_id = finished.job.winning_training_run_id.clone().unwrap();
    let winner_bundle_digest = finished
        .job
        .winning_candidate_bundle_digest
        .clone()
        .unwrap();
    let winning_holdout_inv_id = finished
        .rounds
        .iter()
        .find(|r| r.selected_as_best)
        .and_then(|r| r.holdout_invocation_id)
        .map(|u| u.to_string());
    let expected_prov = ApolloEvolveProvenance {
        candidate_digest: winner_digest.clone(),
        proposal_id: finished.job.id.to_string(),
        eval_run_id: winner_tr_id,
        holdout_eval_run_id: winning_holdout_inv_id,
        agent_version_id: None,
        delivery_mode: "artifact_backed".to_string(),
    };
    let manifest_bytes = serde_json::to_vec(&json!({
        "solution": "ml-risk-runtime",
        "solutionVersion": "2.0.0",
        "evolve_provenance": expected_prov
    }))
    .unwrap();
    let (archive_bytes, archive_digest) =
        build_test_ustar_gzip_archive(&[("release.json", &manifest_bytes)]);
    let (apollo_url, _apollo_hub, apollo_handle) =
        spawn_mock_compute_apollo_hub(&archive_digest, archive_bytes, &expected_prov).await;
    let _g_apollo_mode = EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE", "apollo");
    let _g_apollo_url = EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &apollo_url);
    let _g_apollo_sig = EnvVarGuard::set("MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE", "true");

    let req_body = json!({
        "environment": "production",
        "delivery_mode": "artifact_backed",
        "artifact_digest": archive_digest,
        "expected_model_digest": winner_digest,
        "expected_bundle_digest": winner_bundle_digest,
        "apollo": {
            "solution": "ml-risk-runtime",
            "solution_version": "2.0.0",
            "installation_id": "prod-ml-spoke-1",
            "archive_digest": archive_digest,
            "require_signature": true
        }
    });

    // Approver MUST get 403 on request-compute-release (write endpoint stays Admin-only).
    let (st_approver_req, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                finished.job.id
            ),
            req_body.clone(),
            &[
                ("x-mdn-agents-roles", "approver"),
                ("x-mdn-agents-subject", "approver-team-a"),
            ],
        ),
    )
    .await;
    assert_eq!(st_approver_req, StatusCode::FORBIDDEN);

    // 1. Admin requests compute release #1 -> test GET, 403 matrix, and Approver /reject.
    let rel_reject: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                finished.job.id
            ),
            req_body.clone(),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ml-admin-owner"),
            ],
        ),
    )
    .await;
    assert_eq!(rel_reject.status, "pending_approval");

    // Team A Approver CAN GET /api/evolve/compute-releases/{id} (200); Team B Approver gets 403!
    let (st_get_a, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/compute-releases/{}", rel_reject.id))
            .header("x-mdn-agents-roles", "approver")
            .header("x-mdn-agents-subject", "approver-team-a")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st_get_a, StatusCode::OK);
    let (st_get_b, _) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/evolve/compute-releases/{}", rel_reject.id))
            .header("x-mdn-agents-roles", "approver")
            .header("x-mdn-agents-subject", "approver-team-b")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st_get_b, StatusCode::FORBIDDEN);

    // Non-approver roles and cross-team Approver MUST get 403 on BOTH /approve and /reject.
    for action in ["approve", "reject"] {
        for (role, sub) in [
            ("operator", "operator-team-a"),
            ("worker", "worker-team-a"),
            ("viewer", "viewer-team-a"),
            ("approver", "approver-team-b"),
            ("admin", "ml-admin-owner"), // four-eyes self-decision
        ] {
            let (st, _) = request_value(
                app.clone(),
                json_request_with_headers(
                    "POST",
                    &format!("/api/evolve/compute-releases/{}/{action}", rel_reject.id),
                    json!({ "reason": "probe" }),
                    &[("x-mdn-agents-roles", role), ("x-mdn-agents-subject", sub)],
                ),
            )
            .await;
            assert_eq!(
                st,
                StatusCode::FORBIDDEN,
                "role={role} sub={sub} must get 403 on compute-release /{action}"
            );
        }
    }

    // Team A Approver CAN reject compute release -> 200 rejected!
    let rejected: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/reject", rel_reject.id),
            json!({ "reason": "hold for next window" }),
            &[
                ("x-mdn-agents-roles", "approver"),
                ("x-mdn-agents-subject", "approver-team-a"),
            ],
        ),
    )
    .await;
    assert_eq!(rejected.status, "rejected");
    assert_eq!(rejected.decision_by.as_deref(), Some("approver-team-a"));

    // 2. Admin requests compute release #2 -> Team A Approver approves -> 200 promoted!
    let rel_approve: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                finished.job.id
            ),
            req_body,
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ml-admin-owner"),
            ],
        ),
    )
    .await;
    let promoted: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_approve.id),
            json!({ "reason": "Team A approver sign-off" }),
            &[
                ("x-mdn-agents-roles", "approver"),
                ("x-mdn-agents-subject", "approver-team-a"),
            ],
        ),
    )
    .await;
    assert_eq!(promoted.status, "promoted");
    assert_eq!(promoted.promoted_by.as_deref(), Some("approver-team-a"));

    // Approver STILL gets 403 on /rollback (Admin-only).
    let (st_rb, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/rollback", promoted.id),
            json!({ "reason": "approver cannot rollback" }),
            &[
                ("x-mdn-agents-roles", "approver"),
                ("x-mdn-agents-subject", "approver-team-a"),
            ],
        ),
    )
    .await;
    assert_eq!(st_rb, StatusCode::FORBIDDEN);

    apollo_handle.abort();
    mcp_handle.abort();
    vault_handle.abort();
}
