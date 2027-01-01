use std::collections::BTreeMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::{
    AppError, AppState, McpServerRecord,
    foundry_bridge::{
        FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT, FOUNDRY_TOOL_CREATE_CANDIDATE_BUNDLE,
        FOUNDRY_TOOL_LIST_RESOURCES, FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION,
        validate_governed_foundry_server,
    },
    mcp_gateway::{StreamableHttpMcpTraceContext, call_streamable_http_mcp_tool},
    resolve_mcp_runtime_secrets,
    rid::is_foundry_wire_accepted_rid,
    secrets::SecretValue,
};

pub(crate) const FOUNDRY_TOOL_LIST_COMPUTE_ENDPOINTS: &str = "ontology_list_compute_endpoints";
pub(crate) const FOUNDRY_TOOL_INVOKE_COMPUTE_ENDPOINT: &str = "ontology_invoke_compute_endpoint";
pub(crate) const FOUNDRY_TOOL_GET_COMPUTE_INVOCATION: &str = "ontology_get_compute_invocation";
pub(crate) const FOUNDRY_TOOL_LIST_COMPUTE_INVOCATIONS: &str = "ontology_list_compute_invocations";
pub(crate) const FOUNDRY_TOOL_RECONCILE_COMPUTE_INVOCATION: &str =
    "ontology_reconcile_compute_invocation";
pub(crate) const FOUNDRY_TOOL_PROBE_COMPUTE_ENDPOINT: &str = "ontology_probe_compute_endpoint";
pub(crate) const FOUNDRY_TOOL_REGISTER_TRAINING_RUN: &str = "ontology_register_training_run";
pub(crate) const FOUNDRY_TOOL_COMPLETE_TRAINING_RUN: &str = "ontology_complete_training_run";
pub(crate) const FOUNDRY_TOOL_GET_TRAINING_RUN: &str = "ontology_get_training_run";
pub(crate) const FOUNDRY_TOOL_LIST_TRAINING_RUNS: &str = "ontology_list_training_runs";
pub(crate) const FOUNDRY_TOOL_REGISTER_MODEL_ARTIFACT: &str = "ontology_register_model_artifact";
pub(crate) const FOUNDRY_TOOL_GET_MODEL_ARTIFACT: &str = "ontology_get_model_artifact";
pub(crate) const FOUNDRY_TOOL_LIST_MODEL_ARTIFACTS: &str = "ontology_list_model_artifacts";
pub(crate) const FOUNDRY_TOOL_BIND_ENDPOINT_MODEL: &str = "ontology_bind_endpoint_model";
pub(crate) const FOUNDRY_TOOL_ROLLBACK_ENDPOINT_MODEL: &str = "ontology_rollback_endpoint_model";
pub(crate) const FOUNDRY_TOOL_LIST_ENDPOINT_MODEL_BINDINGS: &str =
    "ontology_list_endpoint_model_bindings";
pub(crate) const FOUNDRY_TOOL_RECORD_COMPUTE_OUTCOME: &str = "ontology_record_compute_outcome";
pub(crate) const FOUNDRY_TOOL_LIST_COMPUTE_OUTCOMES: &str = "ontology_list_compute_outcomes";
pub(crate) const FOUNDRY_TOOL_SUMMARIZE_COMPUTE_OUTCOMES: &str =
    "ontology_summarize_compute_outcomes";
pub(crate) const FOUNDRY_TOOL_EVALUATE_BUNDLE_GATE: &str = "ontology_evaluate_bundle_gate";
pub(crate) const FOUNDRY_TOOL_GET_BUNDLE_DELIVERY_PROVENANCE: &str =
    "ontology_get_bundle_delivery_provenance";

#[allow(dead_code)]
pub(crate) const FOUNDRY_COMPUTE_ML_ALL_TOOLS: &[&str] = &[
    FOUNDRY_TOOL_LIST_COMPUTE_ENDPOINTS,
    FOUNDRY_TOOL_INVOKE_COMPUTE_ENDPOINT,
    FOUNDRY_TOOL_GET_COMPUTE_INVOCATION,
    FOUNDRY_TOOL_LIST_COMPUTE_INVOCATIONS,
    FOUNDRY_TOOL_RECONCILE_COMPUTE_INVOCATION,
    FOUNDRY_TOOL_PROBE_COMPUTE_ENDPOINT,
    FOUNDRY_TOOL_REGISTER_TRAINING_RUN,
    FOUNDRY_TOOL_COMPLETE_TRAINING_RUN,
    FOUNDRY_TOOL_GET_TRAINING_RUN,
    FOUNDRY_TOOL_LIST_TRAINING_RUNS,
    FOUNDRY_TOOL_REGISTER_MODEL_ARTIFACT,
    FOUNDRY_TOOL_GET_MODEL_ARTIFACT,
    FOUNDRY_TOOL_LIST_MODEL_ARTIFACTS,
    FOUNDRY_TOOL_BIND_ENDPOINT_MODEL,
    FOUNDRY_TOOL_ROLLBACK_ENDPOINT_MODEL,
    FOUNDRY_TOOL_LIST_ENDPOINT_MODEL_BINDINGS,
    FOUNDRY_TOOL_RECORD_COMPUTE_OUTCOME,
    FOUNDRY_TOOL_LIST_COMPUTE_OUTCOMES,
    FOUNDRY_TOOL_SUMMARIZE_COMPUTE_OUTCOMES,
    FOUNDRY_TOOL_CREATE_CANDIDATE_BUNDLE,
    FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION,
    FOUNDRY_TOOL_EVALUATE_BUNDLE_GATE,
    FOUNDRY_TOOL_GET_BUNDLE_DELIVERY_PROVENANCE,
];

pub(crate) const FOUNDRY_COMPUTE_ML_LOOP_REQUIRED_TOOLS: &[&str] = &[
    FOUNDRY_TOOL_LIST_COMPUTE_ENDPOINTS,
    FOUNDRY_TOOL_INVOKE_COMPUTE_ENDPOINT,
    FOUNDRY_TOOL_GET_COMPUTE_INVOCATION,
    FOUNDRY_TOOL_RECONCILE_COMPUTE_INVOCATION,
    FOUNDRY_TOOL_REGISTER_TRAINING_RUN,
    FOUNDRY_TOOL_COMPLETE_TRAINING_RUN,
    FOUNDRY_TOOL_GET_TRAINING_RUN,
    FOUNDRY_TOOL_REGISTER_MODEL_ARTIFACT,
    FOUNDRY_TOOL_GET_MODEL_ARTIFACT,
    FOUNDRY_TOOL_CREATE_CANDIDATE_BUNDLE,
    FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION,
];

pub(crate) const FOUNDRY_COMPUTE_ML_RELEASE_REQUIRED_TOOLS: &[&str] = &[
    FOUNDRY_TOOL_LIST_COMPUTE_ENDPOINTS,
    FOUNDRY_TOOL_EVALUATE_BUNDLE_GATE,
    FOUNDRY_TOOL_GET_MODEL_ARTIFACT,
    FOUNDRY_TOOL_LIST_ENDPOINT_MODEL_BINDINGS,
    FOUNDRY_TOOL_BIND_ENDPOINT_MODEL,
    FOUNDRY_TOOL_ROLLBACK_ENDPOINT_MODEL,
];

pub(crate) const FOUNDRY_COMPUTE_ML_ROLLBACK_REQUIRED_TOOLS: &[&str] = &[
    FOUNDRY_TOOL_LIST_COMPUTE_ENDPOINTS,
    FOUNDRY_TOOL_LIST_ENDPOINT_MODEL_BINDINGS,
    FOUNDRY_TOOL_ROLLBACK_ENDPOINT_MODEL,
];

pub(crate) const FOUNDRY_COMPUTE_ML_FEEDBACK_REQUIRED_TOOLS: &[&str] = &[
    FOUNDRY_TOOL_SUMMARIZE_COMPUTE_OUTCOMES,
    FOUNDRY_TOOL_LIST_COMPUTE_OUTCOMES,
];

pub(crate) fn validate_safe_idempotency_key(raw: &str, label: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(AppError::bad_request(format!(
            "{label} must be between 1 and 128 bytes"
        )));
    }
    if trimmed.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(AppError::bad_request(format!(
            "{label} must not contain ASCII control characters"
        )));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn validate_foundry_server_tools_allowed(
    server: &McpServerRecord,
    required_tools: &[&str],
) -> Result<(), AppError> {
    for &tool in required_tools {
        validate_governed_foundry_server(server, tool)?;
    }
    Ok(())
}

// =============================================================================
// Foundry ComputeRegistry & ML Lifecycle Wire Models (strictly aligned with
// MDN-Foundry PR #77/#78/#80/#82 `compute-registry.ts` & `candidate-bundles.ts`)
// =============================================================================

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryListComputeEndpointsInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryActiveEndpointModelBindingSummary {
    pub(crate) binding_id: String,
    pub(crate) model_artifact_id: String,
    pub(crate) artifact_digest: String,
    pub(crate) model_name: String,
    pub(crate) model_version: String,
    #[serde(default)]
    pub(crate) bundle_digest: Option<String>,
    #[serde(default)]
    pub(crate) apollo_delivery_id: Option<String>,
    #[serde(default)]
    pub(crate) bound_by: Option<String>,
    #[serde(default)]
    pub(crate) bound_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeEndpoint {
    pub(crate) id: Uuid,
    pub(crate) rid: String,
    #[serde(default)]
    pub(crate) owner: Option<String>,
    #[serde(default)]
    pub(crate) ontology: Option<String>,
    pub(crate) name: String,
    pub(crate) version: String,
    pub(crate) kind: String,
    #[serde(default)]
    pub(crate) execution_mode: Option<String>,
    #[serde(default)]
    pub(crate) reload_url: Option<String>,
    #[serde(default)]
    pub(crate) health_url: Option<String>,
    #[serde(default)]
    pub(crate) reload_timeout_ms: Option<u64>,
    #[serde(default)]
    pub(crate) require_verified_reload: bool,
    #[serde(default)]
    pub(crate) config_digest: Option<String>,
    pub(crate) status: String,
    #[serde(default)]
    pub(crate) active_model_binding: Option<FoundryActiveEndpointModelBindingSummary>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryInvokeComputeEndpointInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) function_name: Option<String>,
    pub(crate) input: Map<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryGetComputeInvocationInput {
    pub(crate) invocation_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) include_outcomes: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryListComputeInvocationsInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) since_created_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) until_created_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryReconcileComputeInvocationInput {
    pub(crate) invocation_id: Uuid,
    pub(crate) status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) callback_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) external_job_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeInvocation {
    #[serde(default)]
    pub(crate) id: Option<Uuid>,
    #[serde(default)]
    pub(crate) invocation_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) endpoint_rid: Option<String>,
    #[serde(default)]
    pub(crate) external_job_id: Option<String>,
    pub(crate) status: String,
    #[serde(default)]
    pub(crate) input_digest: Option<String>,
    #[serde(default)]
    pub(crate) output_digest: Option<String>,
    #[serde(default)]
    pub(crate) idempotency_key: Option<String>,
    #[serde(default)]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) model_name: Option<String>,
    #[serde(default)]
    pub(crate) model_version: Option<String>,
    #[serde(default)]
    pub(crate) model_binding_id: Option<String>,
    #[serde(default)]
    pub(crate) served_model_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) served_digest_mismatch: Option<bool>,
    #[serde(default)]
    pub(crate) duration_ms: Option<f64>,
    #[serde(default)]
    pub(crate) result: Option<Value>,
    #[serde(default)]
    pub(crate) error: Option<String>,
    #[serde(default)]
    pub(crate) created_at: Option<String>,
    #[serde(default)]
    pub(crate) completed_at: Option<String>,
}

impl FoundryComputeInvocation {
    pub(crate) fn resolved_invocation_id(&self) -> Option<Uuid> {
        self.invocation_id.or(self.id)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeInvocationsPage {
    #[serde(default)]
    pub(crate) items: Vec<FoundryComputeInvocation>,
    #[serde(default)]
    pub(crate) cursor: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryProbeComputeEndpointInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeEndpointProbe {
    pub(crate) endpoint_id: Uuid,
    #[serde(default)]
    pub(crate) endpoint_rid: Option<String>,
    #[serde(default)]
    pub(crate) endpoint_name: Option<String>,
    #[serde(default)]
    pub(crate) endpoint_version: Option<String>,
    #[serde(default)]
    pub(crate) health_url: Option<String>,
    pub(crate) reachable: bool,
    pub(crate) healthy: bool,
    #[serde(default)]
    pub(crate) status_code: Option<u16>,
    #[serde(default)]
    pub(crate) duration_ms: Option<f64>,
    #[serde(default)]
    pub(crate) probed_at: Option<String>,
    #[serde(default)]
    pub(crate) expected_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) reported_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) header_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) body_artifact_digest: Option<String>,
    pub(crate) digest_parity: String,
    #[serde(default)]
    pub(crate) digest_matched: Option<bool>,
    #[serde(default)]
    pub(crate) active_binding_id: Option<String>,
    #[serde(default)]
    pub(crate) error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryRegisterTrainingRunInput {
    pub(crate) model_name: String,
    pub(crate) target_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) dataset_snapshot_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) pipeline_build_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) input_snapshot_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) feature_spec_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) hyperparameters: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) metrics: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) compute_endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) invocation_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) metadata: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryCompleteTrainingRunInput {
    pub(crate) training_run_id: String,
    pub(crate) status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) metrics: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) compute_endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) invocation_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) completed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) metadata: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryListTrainingRunsInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) target_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryTrainingRun {
    pub(crate) id: String,
    #[serde(default)]
    pub(crate) rid: Option<String>,
    pub(crate) model_name: String,
    pub(crate) target_version: String,
    #[serde(default)]
    pub(crate) dataset_snapshot_digest: Option<String>,
    #[serde(default)]
    pub(crate) hyperparameters: Value,
    #[serde(default)]
    pub(crate) metrics: Value,
    #[serde(default)]
    pub(crate) compute_endpoint_name: Option<String>,
    #[serde(default)]
    pub(crate) invocation_id: Option<Uuid>,
    pub(crate) status: String,
    #[serde(default)]
    pub(crate) error: Option<String>,
    #[serde(default)]
    pub(crate) metadata: Value,
    #[serde(default)]
    pub(crate) created_by: Option<String>,
    #[serde(default)]
    pub(crate) created_at: Option<String>,
    #[serde(default)]
    pub(crate) completed_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryRegisterModelArtifactInput {
    pub(crate) artifact_digest: String,
    pub(crate) model_name: String,
    pub(crate) model_version: String,
    pub(crate) artifact_kind: String,
    pub(crate) artifact_uri: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) training_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) eval_summary: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) metadata: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryGetModelArtifactInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryListModelArtifactsInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) training_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryModelArtifact {
    pub(crate) id: String,
    #[serde(default)]
    pub(crate) rid: Option<String>,
    pub(crate) artifact_digest: String,
    pub(crate) model_name: String,
    pub(crate) model_version: String,
    pub(crate) artifact_kind: String,
    pub(crate) artifact_uri: String,
    #[serde(default)]
    pub(crate) training_run_id: Option<String>,
    #[serde(default)]
    pub(crate) eval_summary: Value,
    #[serde(default)]
    pub(crate) metadata: Value,
    #[serde(default)]
    pub(crate) created_by: Option<String>,
    #[serde(default)]
    pub(crate) created_at: Option<String>,
    #[serde(default)]
    pub(crate) duplicate: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryEndpointReloadReceipt {
    pub(crate) reload_url: String,
    pub(crate) reload_status_code: u16,
    pub(crate) reload_duration_ms: f64,
    pub(crate) reload_idempotency_key: String,
    #[serde(default)]
    pub(crate) reload_reported_digest: Option<String>,
    #[serde(default)]
    pub(crate) health_url: Option<String>,
    pub(crate) health_checked: bool,
    #[serde(default)]
    pub(crate) health_status_code: Option<u16>,
    #[serde(default)]
    pub(crate) health_duration_ms: Option<f64>,
    #[serde(default)]
    pub(crate) health_reported_digest: Option<String>,
    pub(crate) verified_digest: String,
    pub(crate) verified_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryEndpointModelBinding {
    pub(crate) id: String,
    #[serde(default)]
    pub(crate) sequence: Option<i64>,
    pub(crate) endpoint_id: Uuid,
    #[serde(default)]
    pub(crate) endpoint_rid: Option<String>,
    #[serde(default)]
    pub(crate) endpoint_name: Option<String>,
    #[serde(default)]
    pub(crate) endpoint_version: Option<String>,
    pub(crate) model_artifact_id: String,
    #[serde(default)]
    pub(crate) model_artifact_rid: Option<String>,
    pub(crate) artifact_digest: String,
    pub(crate) model_name: String,
    pub(crate) model_version: String,
    pub(crate) binding_status: String,
    #[serde(default)]
    pub(crate) previous_binding_id: Option<String>,
    #[serde(default)]
    pub(crate) bundle_digest: Option<String>,
    #[serde(default)]
    pub(crate) apollo_delivery_id: Option<String>,
    #[serde(default)]
    pub(crate) reload_receipt: Option<FoundryEndpointReloadReceipt>,
    #[serde(default)]
    pub(crate) reason: Option<String>,
    #[serde(default)]
    pub(crate) bound_by: Option<String>,
    #[serde(default)]
    pub(crate) bound_at: Option<String>,
    #[serde(default)]
    pub(crate) deactivated_by: Option<String>,
    #[serde(default)]
    pub(crate) deactivated_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryEndpointModelBindingTransition {
    pub(crate) binding: FoundryEndpointModelBinding,
    #[serde(default)]
    pub(crate) previous_binding: Option<FoundryEndpointModelBinding>,
    #[serde(default)]
    pub(crate) unchanged: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryBindEndpointModelInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bundle_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) apollo_delivery_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) verify_reload: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reload_idempotency_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) transition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryRollbackEndpointModelInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) target_artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bundle_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) apollo_delivery_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) verify_reload: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reload_idempotency_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryListEndpointModelBindingsInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) binding_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bundle_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryRecordComputeOutcomeInput {
    pub(crate) invocation_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) actual_value: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) outcome_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error_metrics: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) observed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) linked_object_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) linked_object_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) decision_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) metadata: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryListComputeOutcomesInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) invocation_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) outcome_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) linked_object_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) linked_object_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) decision_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) since_observed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) until_observed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) before_observed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryPredictionOutcome {
    pub(crate) id: String,
    pub(crate) invocation_id: Uuid,
    pub(crate) endpoint_id: Uuid,
    #[serde(default)]
    pub(crate) endpoint_rid: Option<String>,
    #[serde(default)]
    pub(crate) endpoint_name: Option<String>,
    #[serde(default)]
    pub(crate) endpoint_version: Option<String>,
    #[serde(default)]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) model_name: Option<String>,
    #[serde(default)]
    pub(crate) model_version: Option<String>,
    #[serde(default)]
    pub(crate) predicted_result: Option<Value>,
    #[serde(default)]
    pub(crate) actual_value: Option<Value>,
    #[serde(default)]
    pub(crate) outcome_label: Option<String>,
    #[serde(default)]
    pub(crate) error_metrics: Map<String, Value>,
    #[serde(default)]
    pub(crate) observed_at: Option<String>,
    #[serde(default)]
    pub(crate) linked_object_type: Option<String>,
    #[serde(default)]
    pub(crate) linked_object_id: Option<String>,
    #[serde(default)]
    pub(crate) decision_id: Option<String>,
    #[serde(default)]
    pub(crate) metadata: Value,
    #[serde(default)]
    pub(crate) idempotency_key: Option<String>,
    #[serde(default)]
    pub(crate) duplicate: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeOutcomesPage {
    #[serde(default)]
    pub(crate) items: Vec<FoundryPredictionOutcome>,
    #[serde(default)]
    pub(crate) cursor: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundrySummarizeComputeOutcomesInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) since_observed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) until_observed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) baseline_model_artifact_digest: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryNumericMetricAggregate {
    #[serde(default)]
    pub(crate) count: i64,
    #[serde(default)]
    pub(crate) mean: Option<f64>,
    #[serde(default)]
    pub(crate) min: Option<f64>,
    #[serde(default)]
    pub(crate) max: Option<f64>,
    #[serde(default)]
    pub(crate) p50: Option<f64>,
    #[serde(default)]
    pub(crate) p95: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryMetricDriftDelta {
    pub(crate) metric: String,
    pub(crate) observed_mean: f64,
    pub(crate) baseline_value: f64,
    pub(crate) delta: f64,
    #[serde(default)]
    pub(crate) relative_delta: Option<f64>,
    pub(crate) baseline_source: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeOutcomeBaselineComparison {
    #[serde(default)]
    pub(crate) source: String,
    #[serde(default)]
    pub(crate) baseline_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) baseline_model_name: Option<String>,
    #[serde(default)]
    pub(crate) baseline_model_version: Option<String>,
    #[serde(default)]
    pub(crate) baseline_eval_summary: Option<Value>,
    #[serde(default)]
    pub(crate) baseline_outcome_count: i64,
    #[serde(default)]
    pub(crate) baseline_metrics: BTreeMap<String, FoundryNumericMetricAggregate>,
    #[serde(default)]
    pub(crate) deltas: BTreeMap<String, FoundryMetricDriftDelta>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeInvocationStats {
    #[serde(default)]
    pub(crate) total: i64,
    #[serde(default)]
    pub(crate) pending: i64,
    #[serde(default)]
    pub(crate) queued: i64,
    #[serde(default)]
    pub(crate) running: i64,
    #[serde(default)]
    pub(crate) succeeded: i64,
    #[serde(default)]
    pub(crate) failed: i64,
    #[serde(default)]
    pub(crate) unknown: i64,
    #[serde(default)]
    pub(crate) error_rate: f64,
    #[serde(default)]
    pub(crate) duration_ms: FoundryNumericMetricAggregate,
    #[serde(default)]
    pub(crate) truncated: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeOutcomeStats {
    #[serde(default)]
    pub(crate) outcome_count: i64,
    #[serde(default)]
    pub(crate) labeled_outcome_count: i64,
    #[serde(default)]
    pub(crate) distinct_invocation_count: i64,
    #[serde(default)]
    pub(crate) label_coverage: f64,
    #[serde(default)]
    pub(crate) outcome_label_coverage: f64,
    #[serde(default)]
    pub(crate) invocation_outcome_coverage: f64,
    #[serde(default)]
    pub(crate) outcome_label_histogram: BTreeMap<String, i64>,
    #[serde(default)]
    pub(crate) truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryComputeOutcomeDriftSummary {
    #[serde(default)]
    pub(crate) owner: Option<String>,
    #[serde(default)]
    pub(crate) ontology: Option<String>,
    #[serde(default)]
    pub(crate) endpoint: Value,
    #[serde(default)]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(default)]
    pub(crate) model_name: Option<String>,
    #[serde(default)]
    pub(crate) model_version: Option<String>,
    #[serde(default)]
    pub(crate) target_model_artifact: Option<Value>,
    #[serde(default)]
    pub(crate) window: Value,
    #[serde(default)]
    pub(crate) invocations: FoundryComputeInvocationStats,
    #[serde(default)]
    pub(crate) outcomes: FoundryComputeOutcomeStats,
    #[serde(default)]
    pub(crate) error_metrics: BTreeMap<String, FoundryNumericMetricAggregate>,
    #[serde(default)]
    pub(crate) baseline_comparison: FoundryComputeOutcomeBaselineComparison,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryExternalArtifactRefInput {
    pub(crate) rid: String,
    pub(crate) kind: String,
    pub(crate) version: String,
    pub(crate) digest: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryBundleArtifactRefInput {
    pub(crate) kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) rid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_artifact_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) training_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_uri: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryCreateCandidateBundleInput {
    pub(crate) name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) base_bundle_digest: Option<String>,
    pub(crate) ontology_release: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) projection_fingerprint: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) external_artifacts: BTreeMap<String, FoundryExternalArtifactRefInput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_refs: Option<Vec<FoundryBundleArtifactRefInput>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryCandidateBundle {
    pub(crate) bundle_digest: String,
    #[serde(default)]
    pub(crate) sequence: Option<i64>,
    #[serde(default)]
    pub(crate) name: Option<String>,
    #[serde(default)]
    pub(crate) ontology_release: Option<String>,
    #[serde(default)]
    pub(crate) state: Option<String>,
    #[serde(default)]
    pub(crate) created_by: Option<String>,
    #[serde(default)]
    pub(crate) created_at: Option<String>,
    #[serde(default)]
    pub(crate) duplicate: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryBundleEvaluationCheckInput {
    pub(crate) name: String,
    pub(crate) passed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryRecordBundleEvaluationInput {
    pub(crate) bundle_digest: String,
    pub(crate) policy: String,
    pub(crate) evaluator_kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) eval_suite_digest: Option<String>,
    pub(crate) passed: bool,
    pub(crate) checks: Vec<FoundryBundleEvaluationCheckInput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) summary: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) expires_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryBundleEvaluationRecord {
    #[serde(default)]
    pub(crate) id: Option<String>,
    #[serde(default)]
    pub(crate) bundle_digest: Option<String>,
    pub(crate) policy: String,
    pub(crate) evaluator_kind: String,
    #[serde(default)]
    pub(crate) eval_suite_digest: Option<String>,
    pub(crate) passed: bool,
    #[serde(default)]
    pub(crate) recorded_by: Option<String>,
    #[serde(default)]
    pub(crate) recorded_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryRecordBundleEvaluationResponse {
    pub(crate) evaluation: FoundryBundleEvaluationRecord,
    #[serde(default)]
    pub(crate) bundle_state: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryEvaluateBundleGateInput {
    pub(crate) bundle_digest: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) required_policies: Option<Vec<Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FoundryBundleGatePolicyStatus {
    pub(crate) policy: String,
    pub(crate) status: String,
    #[serde(default)]
    pub(crate) evaluation: Option<FoundryBundleEvaluationRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryBundleGateResult {
    #[serde(rename = "bundleDigest")]
    pub(crate) bundle_digest: String,
    #[serde(default)]
    pub(crate) candidate_digest: Option<String>,
    pub(crate) passed: bool,
    #[serde(default, rename = "artifactKinds")]
    pub(crate) artifact_kinds: Vec<String>,
    #[serde(default, rename = "changeClasses")]
    pub(crate) change_classes: Vec<String>,
    #[serde(default)]
    pub(crate) policies: Vec<FoundryBundleGatePolicyStatus>,
    #[serde(default)]
    pub(crate) evolve_provenance: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryBundleDeliveryProvenance {
    pub(crate) candidate_digest: String,
    pub(crate) bundle_digest: String,
    #[serde(default)]
    pub(crate) ontology: Option<String>,
    #[serde(default)]
    pub(crate) ontology_release: Option<String>,
    #[serde(default)]
    pub(crate) state: Option<String>,
    #[serde(default)]
    pub(crate) model_artifacts: Vec<Value>,
    #[serde(default)]
    pub(crate) evolve_provenance: Value,
}

// =============================================================================
// FoundryComputeMlClient Trait + Governed MCP Implementation
// =============================================================================

#[async_trait]
#[allow(dead_code)]
pub(crate) trait FoundryComputeMlClient: Send + Sync {
    async fn list_compute_endpoints(
        &self,
        input: &FoundryListComputeEndpointsInput,
    ) -> Result<Vec<FoundryComputeEndpoint>, AppError>;

    async fn invoke_compute_endpoint(
        &self,
        input: &FoundryInvokeComputeEndpointInput,
    ) -> Result<FoundryComputeInvocation, AppError>;

    async fn get_compute_invocation(
        &self,
        input: &FoundryGetComputeInvocationInput,
    ) -> Result<FoundryComputeInvocation, AppError>;

    async fn list_compute_invocations(
        &self,
        input: &FoundryListComputeInvocationsInput,
    ) -> Result<FoundryComputeInvocationsPage, AppError>;

    async fn reconcile_compute_invocation(
        &self,
        input: &FoundryReconcileComputeInvocationInput,
    ) -> Result<FoundryComputeInvocation, AppError>;

    async fn probe_compute_endpoint(
        &self,
        input: &FoundryProbeComputeEndpointInput,
    ) -> Result<FoundryComputeEndpointProbe, AppError>;

    async fn register_training_run(
        &self,
        input: &FoundryRegisterTrainingRunInput,
    ) -> Result<FoundryTrainingRun, AppError>;

    async fn complete_training_run(
        &self,
        input: &FoundryCompleteTrainingRunInput,
    ) -> Result<FoundryTrainingRun, AppError>;

    async fn get_training_run(&self, training_run_id: &str)
    -> Result<FoundryTrainingRun, AppError>;

    async fn list_training_runs(
        &self,
        input: &FoundryListTrainingRunsInput,
    ) -> Result<Vec<FoundryTrainingRun>, AppError>;

    async fn register_model_artifact(
        &self,
        input: &FoundryRegisterModelArtifactInput,
    ) -> Result<FoundryModelArtifact, AppError>;

    async fn get_model_artifact(
        &self,
        input: &FoundryGetModelArtifactInput,
    ) -> Result<FoundryModelArtifact, AppError>;

    async fn list_model_artifacts(
        &self,
        input: &FoundryListModelArtifactsInput,
    ) -> Result<Vec<FoundryModelArtifact>, AppError>;

    async fn bind_endpoint_model(
        &self,
        input: &FoundryBindEndpointModelInput,
    ) -> Result<FoundryEndpointModelBindingTransition, AppError>;

    async fn rollback_endpoint_model(
        &self,
        input: &FoundryRollbackEndpointModelInput,
    ) -> Result<FoundryEndpointModelBindingTransition, AppError>;

    async fn list_endpoint_model_bindings(
        &self,
        input: &FoundryListEndpointModelBindingsInput,
    ) -> Result<Vec<FoundryEndpointModelBinding>, AppError>;

    async fn record_compute_outcome(
        &self,
        input: &FoundryRecordComputeOutcomeInput,
    ) -> Result<FoundryPredictionOutcome, AppError>;

    async fn list_compute_outcomes(
        &self,
        input: &FoundryListComputeOutcomesInput,
    ) -> Result<FoundryComputeOutcomesPage, AppError>;

    async fn summarize_compute_outcomes(
        &self,
        input: &FoundrySummarizeComputeOutcomesInput,
    ) -> Result<FoundryComputeOutcomeDriftSummary, AppError>;

    async fn create_candidate_bundle(
        &self,
        input: &FoundryCreateCandidateBundleInput,
    ) -> Result<FoundryCandidateBundle, AppError>;

    async fn record_bundle_evaluation(
        &self,
        input: &FoundryRecordBundleEvaluationInput,
    ) -> Result<FoundryBundleEvaluationRecord, AppError>;

    async fn evaluate_bundle_gate(
        &self,
        input: &FoundryEvaluateBundleGateInput,
    ) -> Result<FoundryBundleGateResult, AppError>;

    async fn get_bundle_delivery_provenance(
        &self,
        bundle_digest: &str,
    ) -> Result<FoundryBundleDeliveryProvenance, AppError>;

    async fn resolve_active_ontology_release(&self) -> Result<Option<String>, AppError>;
}

pub(crate) struct McpFoundryComputeMlClient {
    state: AppState,
    server: McpServerRecord,
    trace: StreamableHttpMcpTraceContext,
}

impl McpFoundryComputeMlClient {
    pub(crate) fn new(state: AppState, server: McpServerRecord) -> Self {
        let tenant_id = Some(state.current_tenant_id());
        Self {
            state,
            server,
            trace: StreamableHttpMcpTraceContext {
                tenant_id,
                session_id: None,
                tool_call_id: None,
            },
        }
    }

    pub(crate) fn tool_allowed(&self, tool_name: &str) -> bool {
        self.server.tool_allowlist.iter().any(|t| t == tool_name)
    }

    async fn call_tool_value(&self, tool_name: &str, args: Value) -> Result<Value, AppError> {
        let server_cfg = validate_governed_foundry_server(&self.server, tool_name)?;
        let secrets = resolve_mcp_runtime_secrets(&self.state, &self.server).await?;
        let bearer_token = secrets
            .bearer_token
            .as_ref()
            .map(SecretValue::expose_for_provider_use);
        let response = call_streamable_http_mcp_tool(
            server_cfg,
            tool_name,
            &args,
            &crate::mcp_identity::McpIdentity::Service(bearer_token),
            &self.trace,
        )
        .await?;
        if !response.result.is_object() {
            return Err(AppError::bad_gateway(format!(
                "MDN Foundry {tool_name} returned a non-object response"
            )));
        }
        Ok(response.result)
    }

    async fn call_tool_typed<T: for<'de> Deserialize<'de>>(
        &self,
        tool_name: &str,
        args: Value,
    ) -> Result<T, AppError> {
        let value = self.call_tool_value(tool_name, args).await?;
        serde_json::from_value::<T>(value).map_err(|error| {
            AppError::bad_gateway(format!(
                "MDN Foundry {tool_name} returned unexpected payload shape: {error}"
            ))
        })
    }

    async fn call_tool_items<T: for<'de> Deserialize<'de>>(
        &self,
        tool_name: &str,
        args: Value,
    ) -> Result<Vec<T>, AppError> {
        #[derive(Deserialize)]
        struct ItemsEnvelope<U> {
            items: Vec<U>,
        }
        let envelope: ItemsEnvelope<T> = self.call_tool_typed(tool_name, args).await?;
        Ok(envelope.items)
    }
}

#[async_trait]
impl FoundryComputeMlClient for McpFoundryComputeMlClient {
    async fn list_compute_endpoints(
        &self,
        input: &FoundryListComputeEndpointsInput,
    ) -> Result<Vec<FoundryComputeEndpoint>, AppError> {
        self.call_tool_items(
            FOUNDRY_TOOL_LIST_COMPUTE_ENDPOINTS,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn invoke_compute_endpoint(
        &self,
        input: &FoundryInvokeComputeEndpointInput,
    ) -> Result<FoundryComputeInvocation, AppError> {
        if let Some(ref key) = input.idempotency_key {
            validate_safe_idempotency_key(key, "idempotencyKey")?;
        }
        self.call_tool_typed(
            FOUNDRY_TOOL_INVOKE_COMPUTE_ENDPOINT,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn get_compute_invocation(
        &self,
        input: &FoundryGetComputeInvocationInput,
    ) -> Result<FoundryComputeInvocation, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_GET_COMPUTE_INVOCATION,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn list_compute_invocations(
        &self,
        input: &FoundryListComputeInvocationsInput,
    ) -> Result<FoundryComputeInvocationsPage, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_LIST_COMPUTE_INVOCATIONS,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn reconcile_compute_invocation(
        &self,
        input: &FoundryReconcileComputeInvocationInput,
    ) -> Result<FoundryComputeInvocation, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_RECONCILE_COMPUTE_INVOCATION,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn probe_compute_endpoint(
        &self,
        input: &FoundryProbeComputeEndpointInput,
    ) -> Result<FoundryComputeEndpointProbe, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_PROBE_COMPUTE_ENDPOINT,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn register_training_run(
        &self,
        input: &FoundryRegisterTrainingRunInput,
    ) -> Result<FoundryTrainingRun, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_REGISTER_TRAINING_RUN,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn complete_training_run(
        &self,
        input: &FoundryCompleteTrainingRunInput,
    ) -> Result<FoundryTrainingRun, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_COMPLETE_TRAINING_RUN,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn get_training_run(
        &self,
        training_run_id: &str,
    ) -> Result<FoundryTrainingRun, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_GET_TRAINING_RUN,
            json!({ "trainingRunId": training_run_id }),
        )
        .await
    }

    async fn list_training_runs(
        &self,
        input: &FoundryListTrainingRunsInput,
    ) -> Result<Vec<FoundryTrainingRun>, AppError> {
        self.call_tool_items(
            FOUNDRY_TOOL_LIST_TRAINING_RUNS,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn register_model_artifact(
        &self,
        input: &FoundryRegisterModelArtifactInput,
    ) -> Result<FoundryModelArtifact, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_REGISTER_MODEL_ARTIFACT,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn get_model_artifact(
        &self,
        input: &FoundryGetModelArtifactInput,
    ) -> Result<FoundryModelArtifact, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_GET_MODEL_ARTIFACT,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn list_model_artifacts(
        &self,
        input: &FoundryListModelArtifactsInput,
    ) -> Result<Vec<FoundryModelArtifact>, AppError> {
        self.call_tool_items(
            FOUNDRY_TOOL_LIST_MODEL_ARTIFACTS,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn bind_endpoint_model(
        &self,
        input: &FoundryBindEndpointModelInput,
    ) -> Result<FoundryEndpointModelBindingTransition, AppError> {
        if let Some(ref key) = input.reload_idempotency_key {
            validate_safe_idempotency_key(key, "reloadIdempotencyKey")?;
        }
        self.call_tool_typed(
            FOUNDRY_TOOL_BIND_ENDPOINT_MODEL,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn rollback_endpoint_model(
        &self,
        input: &FoundryRollbackEndpointModelInput,
    ) -> Result<FoundryEndpointModelBindingTransition, AppError> {
        if let Some(ref key) = input.reload_idempotency_key {
            validate_safe_idempotency_key(key, "reloadIdempotencyKey")?;
        }
        self.call_tool_typed(
            FOUNDRY_TOOL_ROLLBACK_ENDPOINT_MODEL,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn list_endpoint_model_bindings(
        &self,
        input: &FoundryListEndpointModelBindingsInput,
    ) -> Result<Vec<FoundryEndpointModelBinding>, AppError> {
        self.call_tool_items(
            FOUNDRY_TOOL_LIST_ENDPOINT_MODEL_BINDINGS,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn record_compute_outcome(
        &self,
        input: &FoundryRecordComputeOutcomeInput,
    ) -> Result<FoundryPredictionOutcome, AppError> {
        if let Some(ref key) = input.idempotency_key {
            validate_safe_idempotency_key(key, "idempotencyKey")?;
        }
        self.call_tool_typed(
            FOUNDRY_TOOL_RECORD_COMPUTE_OUTCOME,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn list_compute_outcomes(
        &self,
        input: &FoundryListComputeOutcomesInput,
    ) -> Result<FoundryComputeOutcomesPage, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_LIST_COMPUTE_OUTCOMES,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn summarize_compute_outcomes(
        &self,
        input: &FoundrySummarizeComputeOutcomesInput,
    ) -> Result<FoundryComputeOutcomeDriftSummary, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_SUMMARIZE_COMPUTE_OUTCOMES,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn create_candidate_bundle(
        &self,
        input: &FoundryCreateCandidateBundleInput,
    ) -> Result<FoundryCandidateBundle, AppError> {
        for (alias, artifact) in &input.external_artifacts {
            if !is_foundry_wire_accepted_rid(&artifact.rid) {
                return Err(AppError::bad_request(format!(
                    "externalArtifacts.{alias}.rid '{}' is not in the MDN Foundry v0.20.0 accepted RID catalog",
                    artifact.rid
                )));
            }
        }
        if let Some(ref refs) = input.artifact_refs {
            for (idx, item) in refs.iter().enumerate() {
                if let Some(ref rid) = item.rid
                    && !is_foundry_wire_accepted_rid(rid)
                {
                    return Err(AppError::bad_request(format!(
                        "artifactRefs[{idx}].rid '{rid}' is not in the MDN Foundry v0.20.0 accepted RID catalog"
                    )));
                }
            }
        }
        self.call_tool_typed(
            FOUNDRY_TOOL_CREATE_CANDIDATE_BUNDLE,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn record_bundle_evaluation(
        &self,
        input: &FoundryRecordBundleEvaluationInput,
    ) -> Result<FoundryBundleEvaluationRecord, AppError> {
        let wrapped: FoundryRecordBundleEvaluationResponse = self
            .call_tool_typed(
                FOUNDRY_TOOL_RECORD_BUNDLE_EVALUATION,
                serde_json::to_value(input)?,
            )
            .await?;
        Ok(wrapped.evaluation)
    }

    async fn evaluate_bundle_gate(
        &self,
        input: &FoundryEvaluateBundleGateInput,
    ) -> Result<FoundryBundleGateResult, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_EVALUATE_BUNDLE_GATE,
            serde_json::to_value(input)?,
        )
        .await
    }

    async fn get_bundle_delivery_provenance(
        &self,
        bundle_digest: &str,
    ) -> Result<FoundryBundleDeliveryProvenance, AppError> {
        self.call_tool_typed(
            FOUNDRY_TOOL_GET_BUNDLE_DELIVERY_PROVENANCE,
            json!({ "bundleDigest": bundle_digest }),
        )
        .await
    }

    async fn resolve_active_ontology_release(&self) -> Result<Option<String>, AppError> {
        let probe_tool = if self.tool_allowed(FOUNDRY_TOOL_LIST_RESOURCES) {
            Some(FOUNDRY_TOOL_LIST_RESOURCES)
        } else if self.tool_allowed(FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT) {
            Some(FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT)
        } else {
            None
        };
        let Some(tool_name) = probe_tool else {
            return Ok(None);
        };
        let result = self.call_tool_value(tool_name, json!({})).await?;
        let release = result
            .get("ontologyRelease")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Ok(release)
    }
}
