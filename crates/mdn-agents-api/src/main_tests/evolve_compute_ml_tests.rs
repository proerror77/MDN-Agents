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
    json!(crate::foundry_compute_ml::FOUNDRY_COMPUTE_ML_ALL_TOOLS)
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

#[derive(Clone)]
struct MockFoundryComputeState {
    expected_bearer: String,
    expected_ontology: String,
    expected_org: String,
    inference_ep_id: Uuid,
    endpoints: Arc<tokio::sync::Mutex<Vec<Value>>>,
    training_runs: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    model_artifacts: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    invocations: Arc<tokio::sync::Mutex<HashMap<Uuid, Value>>>,
    idempotency_index: Arc<tokio::sync::Mutex<HashMap<String, Uuid>>>,
    bundles: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    bundle_evaluations: Arc<tokio::sync::Mutex<HashMap<String, Vec<Value>>>>,
    bindings: Arc<tokio::sync::Mutex<Vec<Value>>>,
    outcomes: Arc<tokio::sync::Mutex<Vec<Value>>>,
    outcome_summary_override: Arc<tokio::sync::Mutex<Option<Value>>>,
    calls: Arc<tokio::sync::Mutex<Vec<(String, Value)>>>,
    training_invoke_count: Arc<AtomicUsize>,
    holdout_invoke_count: Arc<AtomicUsize>,
    // Fault injection toggles for crash-recovery & negative adversarial tests
    fail_next_get_training_invocation: Arc<AtomicBool>,
    fail_next_get_holdout_invocation: Arc<AtomicBool>,
    return_unknown_for_training_once: Arc<AtomicBool>,
    reconcile_via_training_run: Arc<AtomicBool>,
    spoof_model_artifact_digest_on_readback: Arc<AtomicBool>,
    spoof_holdout_echo_digest: Arc<AtomicBool>,
    force_training_split_leakage: Arc<AtomicBool>,
    fail_bundle_gate: Arc<AtomicBool>,
    probe_reported_digest_override: Arc<tokio::sync::Mutex<Option<String>>>,
    fail_rollback_probe: Arc<AtomicBool>,
    inject_cross_scope_outcome: Arc<AtomicBool>,
    optimizer_mode: Arc<AtomicBool>,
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
            inference_ep_id,
            endpoints: Arc::new(tokio::sync::Mutex::new(endpoints)),
            training_runs: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            model_artifacts: Arc::new(tokio::sync::Mutex::new(artifacts)),
            invocations: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            idempotency_index: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            bundles: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            bundle_evaluations: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            bindings: Arc::new(tokio::sync::Mutex::new(vec![initial_binding])),
            outcomes: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            outcome_summary_override: Arc::new(tokio::sync::Mutex::new(None)),
            calls: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            training_invoke_count: Arc::new(AtomicUsize::new(0)),
            holdout_invoke_count: Arc::new(AtomicUsize::new(0)),
            fail_next_get_training_invocation: Arc::new(AtomicBool::new(false)),
            fail_next_get_holdout_invocation: Arc::new(AtomicBool::new(false)),
            return_unknown_for_training_once: Arc::new(AtomicBool::new(false)),
            reconcile_via_training_run: Arc::new(AtomicBool::new(false)),
            spoof_model_artifact_digest_on_readback: Arc::new(AtomicBool::new(false)),
            spoof_holdout_echo_digest: Arc::new(AtomicBool::new(false)),
            force_training_split_leakage: Arc::new(AtomicBool::new(false)),
            fail_bundle_gate: Arc::new(AtomicBool::new(false)),
            probe_reported_digest_override: Arc::new(tokio::sync::Mutex::new(None)),
            fail_rollback_probe: Arc::new(AtomicBool::new(false)),
            inject_cross_scope_outcome: Arc::new(AtomicBool::new(false)),
            optimizer_mode: Arc::new(AtomicBool::new(optimizer_mode)),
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
                    entry["status"] = args["status"].clone();
                    if let Some(m) = args.get("metrics") {
                        entry["metrics"] = m.clone();
                    }
                    if let Some(e) = args.get("error") {
                        entry["error"] = e.clone();
                    }
                    Ok(entry.clone())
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
                        let result_payload = if opt_mode {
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
                        "ontologyRelease": args["ontologyRelease"],
                        "state": "draft",
                        "createdBy": "evolve-worker",
                        "createdAt": Utc::now().to_rfc3339(),
                        "modelDigest": model_digest,
                        "duplicate": false
                    });
                    st.bundles.lock().await.insert(digest.clone(), rec.clone());
                    Ok(rec)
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
                    Ok(eval_rec)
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
                    let gate_passed = !st.fail_bundle_gate.load(Ordering::SeqCst);
                    let mut policies: Vec<Value> = evals
                        .iter()
                        .map(|e| {
                            json!({
                                "policy": e["policy"],
                                "status": if gate_passed { "passed" } else { "failed" },
                                "evaluation": e
                            })
                        })
                        .collect();
                    policies.push(json!({
                        "policy": "human_four_eyes_signoff",
                        "status": if gate_passed { "passed" } else { "missing" },
                        "evaluation": {
                            "policy": "human_four_eyes_signoff",
                            "evaluatorKind": "human_signoff",
                            "passed": gate_passed,
                            "recordedBy": "approver-bob"
                        }
                    }));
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
                            "gate_passed": gate_passed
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
                    let mut items = st.outcomes.lock().await.clone();
                    if st.inject_cross_scope_outcome.load(Ordering::SeqCst) {
                        items.push(json!({
                            "id": "out-poisoned",
                            "invocationId": Uuid::new_v4(),
                            "endpointId": Uuid::new_v4(),
                            "modelArtifactDigest": "0".repeat(64),
                            "errorMetrics": { "mae": 0.99 }
                        }));
                    }
                    let cursor = if args.get("cursor").is_none() {
                        Some("cursor-page-2")
                    } else {
                        None
                    };
                    Ok(json!({ "items": items, "cursor": cursor }))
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
                "ontology_release": "1.2.0",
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

    // 6. Healthy ML feedback -> healthy_keep_promoted, cursor advances, no retrain queued.
    *foundry_state.outcomes.lock().await = vec![json!({
        "id": "out-healthy-1",
        "invocationId": Uuid::new_v4(),
        "endpointId": inference_ep_id,
        "modelArtifactDigest": winner_digest,
        "errorMetrics": { "mae": 0.08 }
    })];
    let healthy_fb: IngestMlFeedbackResponse = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/ingest-ml-feedback", finished.job.id),
            json!({ "page_limit": 50, "max_pages": 2 }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "ops-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(healthy_fb.recommendation, "healthy_keep_promoted");
    assert!(healthy_fb.retrain_job.is_none());
    assert_eq!(healthy_fb.next_cursor.as_deref(), Some("cursor-page-2"));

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
        app,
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

    mcp_handle.abort();
    vault_handle.abort();
}

#[tokio::test]
async fn compute_ml_negative_fail_closed_security_and_compensating_rollback() {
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

    // 4. Holdout == training split leakage at creation rejected (400).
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

    // 10. Create a clean winner job to test self-approval (initial + retry), Apollo provenance mismatch,
    // compensating rollback (rolled_back + rollback_partial_manual_required), poisoned feedback, and retrain depth cap!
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

    // Clear probe fault, finish manual rollback, then promote cleanly to test retrain_chain_depth cap & poisoned outcomes!
    foundry_state
        .fail_rollback_probe
        .store(false, Ordering::SeqCst);
    *foundry_state.probe_reported_digest_override.lock().await = None;
    let _: EvolveComputeRelease = request_json(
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

    let rel_ok: EvolveComputeRelease = request_json(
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
    let promoted_ok: EvolveComputeRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/compute-releases/{}/approve", rel_ok.id),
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

    let archive_digest = "e".repeat(64);
    let release_a: EvolveComputeRelease = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!(
                "/api/evolve/jobs/{}/request-compute-release",
                finished_a.job.id
            ),
            tenant_a,
            "pg-author-a",
            json!({
                "environment": "production",
                "artifact_digest": archive_digest,
                "apollo": {
                    "solution": "ml-risk-runtime",
                    "solution_version": "2.0.0",
                    "installation_id": "prod-ml-spoke-1"
                }
            }),
        ),
    )
    .await;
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
