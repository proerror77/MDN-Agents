use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::agent_release_automation::{
    ApolloArtifactDeliverySpec, agent_release_controller_blocked_reason,
    agent_release_controller_configured, execute_apollo_artifact_delivery_controller,
    normalize_apollo_release_policy,
};
use crate::evolve_engine::{
    constant_time_candidate_digest_eq, constant_time_digest_eq, evolve_job_locks,
    strip_sha256_prefix,
};
use crate::foundry_bridge::{
    FOUNDRY_EVALUATOR_KIND_AGENT_EVAL, validate_foundry_bounded_text, validate_foundry_policy_name,
};
use crate::foundry_compute_ml::{
    FOUNDRY_COMPUTE_ML_FEEDBACK_REQUIRED_TOOLS, FOUNDRY_COMPUTE_ML_LOOP_REQUIRED_TOOLS,
    FOUNDRY_COMPUTE_ML_RELEASE_REQUIRED_TOOLS, FOUNDRY_COMPUTE_ML_ROLLBACK_REQUIRED_TOOLS,
    FOUNDRY_TOOL_GET_BUNDLE_DELIVERY_PROVENANCE, FOUNDRY_TOOL_PROBE_COMPUTE_ENDPOINT,
    FoundryBindEndpointModelInput, FoundryBundleArtifactRefInput,
    FoundryBundleEvaluationCheckInput, FoundryCompleteTrainingRunInput, FoundryComputeEndpoint,
    FoundryComputeInvocation, FoundryComputeMlClient, FoundryCreateCandidateBundleInput,
    FoundryEndpointModelBinding, FoundryEvaluateBundleGateInput, FoundryExternalArtifactRefInput,
    FoundryGetComputeInvocationInput, FoundryGetModelArtifactInput,
    FoundryInvokeComputeEndpointInput, FoundryListComputeEndpointsInput,
    FoundryListComputeOutcomesInput, FoundryListEndpointModelBindingsInput,
    FoundryProbeComputeEndpointInput, FoundryReconcileComputeInvocationInput,
    FoundryRecordBundleEvaluationInput, FoundryRegisterModelArtifactInput,
    FoundryRegisterTrainingRunInput, FoundryRollbackEndpointModelInput,
    FoundrySummarizeComputeOutcomesInput, McpFoundryComputeMlClient,
    validate_foundry_server_tools_allowed, validate_safe_idempotency_key,
};
use crate::rid::{agents_evolve_job_rid, foundry_compute_endpoint_rid, foundry_model_artifact_rid};
use crate::{
    ApolloEvolveProvenance, AppError, AppState, DecideEvolveComputeReleaseRequest,
    EvolveComputeRelease, EvolveConstraints, EvolveDeliveryMode, EvolveJob, EvolveJobDetail,
    EvolveJobRound, EvolveObjective, EvolveTargetKind, IngestMlFeedbackRequest,
    IngestMlFeedbackResponse, McpServerRecord, RequestEvolveComputeRelease,
    RollbackEvolveComputeReleaseRequest, new_audit_log, optional_trimmed,
};

const FLOAT_EPS: f64 = 1e-9;
const MAX_FEEDBACK_CURSOR_BYTES: usize = 256;
const DEFAULT_POLL_INTERVAL_MS: u64 = 25;
const MAX_POLL_INTERVAL_MS: u64 = 5_000;
const DEFAULT_MAX_POLLS: u32 = 40;
const MAX_POLLS_LIMIT: u32 = 1_000;
const DEFAULT_BUNDLE_POLICY: &str = "ml_holdout_eval";

const RESERVED_COMPUTE_INPUT_KEYS: &[&str] = &[
    "op",
    "evolveJobId",
    "evolve_job_id",
    "roundNumber",
    "round_number",
    "modelName",
    "model_name",
    "targetVersion",
    "target_version",
    "trainingRunId",
    "training_run_id",
    "modelArtifactId",
    "model_artifact_id",
    "modelArtifactDigest",
    "model_artifact_digest",
    "artifactDigest",
    "artifact_digest",
    "datasetSnapshotDigest",
    "dataset_snapshot_digest",
    "trainingSnapshotDigest",
    "training_snapshot_digest",
    "holdoutSnapshotDigest",
    "holdout_snapshot_digest",
    "datasetUri",
    "dataset_uri",
    "trainingDatasetUri",
    "training_dataset_uri",
    "holdoutDatasetUri",
    "holdout_dataset_uri",
    "trainingSplitName",
    "training_split_name",
    "holdoutSplitName",
    "holdout_split_name",
    "splitName",
    "split_name",
    "split",
    "hyperparameters",
    "isBaseline",
    "is_baseline",
    "primaryMetric",
    "primary_metric",
    "minSamples",
    "min_samples",
];

const FORBIDDEN_COMPUTE_CONFIG_KEYS: &[&str] = &[
    "endpoint_url",
    "endpointUrl",
    "reload_url",
    "reloadUrl",
    "health_url",
    "healthUrl",
    "url",
    "raw_url",
    "rawUrl",
    "shell",
    "shell_command",
    "shellCommand",
    "command",
    "cmd",
    "script",
    "exec",
];

const VALID_ARTIFACT_KINDS: &[&str] = &[
    "weights_bundle",
    "container_image",
    "onnx_model",
    "wasm_model",
    "optimizer_package",
    "prompt_model_bundle",
];

fn default_higher_is_better() -> bool {
    true
}

fn default_min_samples() -> i64 {
    1
}

fn default_drift_min_samples() -> i64 {
    20
}

fn default_drift_direction() -> String {
    "higher_is_worse".to_string()
}

fn default_drift_cooldown_secs() -> i64 {
    3600
}

fn default_max_auto_retrain_chains() -> i32 {
    3
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ComputeHoldoutDatasetConfig {
    pub(crate) holdout_snapshot_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) training_snapshot_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) holdout_split_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) training_split_name: Option<String>,
    pub(crate) primary_metric: String,
    #[serde(default = "default_higher_is_better")]
    pub(crate) higher_is_better: bool,
    #[serde(default = "default_min_samples")]
    pub(crate) min_samples: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) min_primary_metric: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_primary_metric: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_primary_regression: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_latency_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_inference_cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub(crate) extra_eval_input: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ComputeMutationFieldSpec {
    pub(crate) kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) step: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) allowed_values: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) default: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ComputeDriftPolicy {
    #[serde(default = "default_drift_min_samples")]
    pub(crate) min_sample_count: i64,
    pub(crate) metric_name: String,
    #[serde(default = "default_drift_direction")]
    pub(crate) direction: String,
    pub(crate) retrain_threshold: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rollback_threshold: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_error_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_relative_degradation: Option<f64>,
    #[serde(default = "default_drift_cooldown_secs")]
    pub(crate) cooldown_secs: i64,
    #[serde(default = "default_max_auto_retrain_chains")]
    pub(crate) max_auto_retrain_chains: i32,
    #[serde(default)]
    pub(crate) auto_queue_retrain: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct ComputeHoldoutMetrics {
    pub(crate) primary_metric_name: String,
    pub(crate) primary_metric_value: f64,
    pub(crate) higher_is_better: bool,
    pub(crate) safety_score: f64,
    pub(crate) latency_ms: f64,
    pub(crate) inference_cost_usd: f64,
    pub(crate) sample_count: i64,
    #[serde(default)]
    pub(crate) eval_cost_usd: f64,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub(crate) extra_metrics: Map<String, Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct ComputeMlExecutionConfig {
    #[serde(default)]
    pub(crate) model_name: Option<String>,
    #[serde(default)]
    pub(crate) model_version_prefix: Option<String>,
    #[serde(default)]
    pub(crate) artifact_kind: Option<String>,
    #[serde(default)]
    pub(crate) ontology_release: Option<String>,
    #[serde(default)]
    pub(crate) bundle_policy: Option<String>,
    #[serde(default)]
    pub(crate) baseline_hyperparams: Map<String, Value>,
    #[serde(default)]
    pub(crate) parameter_bounds: BTreeMap<String, ComputeMutationFieldSpec>,
    #[serde(default)]
    pub(crate) training_poll_interval_ms: Option<u64>,
    #[serde(default)]
    pub(crate) training_max_polls: Option<u32>,
    #[serde(default)]
    pub(crate) training_input_base: Map<String, Value>,
    #[serde(default)]
    pub(crate) baseline_metrics: Option<ComputeHoldoutMetrics>,
    #[serde(default)]
    pub(crate) parent_drift_summary: Option<Value>,
}

fn is_valid_sha256_hex_lower(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Safely percent-decodes `%XX` sequences (iteratively up to 4 passes to collapse multi-encoding
/// such as `%252d` -> `%2d` -> `-`) without panicking on invalid UTF-8 sequences.
fn percent_decode_bounded(raw: &str) -> String {
    let mut current = raw.to_string();
    for _ in 0..4 {
        let bytes = current.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        let mut changed = false;
        while i < bytes.len() {
            if bytes[i] == b'%'
                && i + 2 < bytes.len()
                && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
            {
                out.push((hi << 4) | lo);
                i += 3;
                changed = true;
                continue;
            }
            out.push(bytes[i]);
            i += 1;
        }
        if !changed {
            break;
        }
        current = String::from_utf8_lossy(&out).into_owned();
    }
    current
}

fn normalize_path_segments_remove_dots(path: &str) -> String {
    let mut segments: Vec<&str> = Vec::new();
    for seg in path.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            segments.pop();
            continue;
        }
        segments.push(seg);
    }
    segments.join("/")
}

/// Extracts all standalone or embedded 64-hex SHA-256 digests (maximal contiguous `[0-9a-f]` runs
/// of length 64, such as `oci://registry.internal/ds@sha256:<64hex>` or `<64hex>`).
fn extract_embedded_sha256_digests(canonical_lower: &str) -> Vec<String> {
    let bytes = canonical_lower.as_bytes();
    let mut digests = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_hexdigit() {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_hexdigit() {
                i += 1;
            }
            if i - start == 64 {
                digests.push(canonical_lower[start..i].to_string());
            }
        } else {
            i += 1;
        }
    }
    digests
}

/// Canonicalizes a dataset/snapshot identifier before holdout anti-leakage comparisons:
/// strips `#fragment` / `?query`, percent-decodes `%XX` escapes, strips case-insensitive `sha256:`
/// prefixes, resolves `.` / `..` URI path segments (RFC 3986), collapses duplicate `/` separators,
/// trims trailing `/` and whitespace, and lowercases.
pub(crate) fn canonicalize_dataset_identifier(raw: &str) -> String {
    fn strip_query_frag(input: &str) -> &str {
        let s = input.split_once('#').map_or(input, |(before, _)| before);
        s.split_once('?').map_or(s, |(before, _)| before)
    }
    let pre_stripped = strip_query_frag(raw.trim());
    let decoded = percent_decode_bounded(pre_stripped);
    let mut s = strip_query_frag(decoded.trim()).trim();
    while s
        .as_bytes()
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"sha256:"))
    {
        s = s[7..].trim();
    }
    let lowered = s.trim().to_ascii_lowercase();
    if let Some((scheme, rest)) = lowered.split_once("://") {
        let rest_trimmed = rest.trim_start_matches('/');
        if let Some((authority, path)) = rest_trimmed.split_once('/') {
            let norm_path = normalize_path_segments_remove_dots(path);
            if norm_path.is_empty() {
                format!("{scheme}://{authority}")
            } else {
                format!("{scheme}://{authority}/{norm_path}")
            }
        } else {
            format!("{scheme}://{rest_trimmed}")
        }
    } else {
        normalize_path_segments_remove_dots(&lowered)
    }
}

fn canonical_dataset_ids_equal(lhs: &str, rhs: &str) -> bool {
    let a = canonicalize_dataset_identifier(lhs);
    let b = canonicalize_dataset_identifier(rhs);
    if a.is_empty() || b.is_empty() {
        return false;
    }
    if a == b {
        return true;
    }
    let decoded_a = percent_decode_bounded(lhs.trim()).to_ascii_lowercase();
    let decoded_b = percent_decode_bounded(rhs.trim()).to_ascii_lowercase();
    let mut digests_a = extract_embedded_sha256_digests(&a);
    for d in extract_embedded_sha256_digests(&decoded_a) {
        if !digests_a.contains(&d) {
            digests_a.push(d);
        }
    }
    let mut digests_b = extract_embedded_sha256_digests(&b);
    for d in extract_embedded_sha256_digests(&decoded_b) {
        if !digests_b.contains(&d) {
            digests_b.push(d);
        }
    }
    digests_a.iter().any(|da| digests_b.contains(da))
}

fn canonicalize_split_name(raw: &str) -> String {
    percent_decode_bounded(raw)
        .trim()
        .trim_matches('/')
        .to_ascii_lowercase()
}

fn is_reserved_compute_input_key(key: &str) -> bool {
    RESERVED_COMPUTE_INPUT_KEYS
        .iter()
        .any(|reserved| reserved.eq_ignore_ascii_case(key))
}

fn reject_reserved_compute_input_keys_in_value(value: &Value, path: &str) -> Result<(), AppError> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if is_reserved_compute_input_key(key) {
                    return Err(AppError::bad_request(format!(
                        "reserved_compute_input_field: '{path}.{key}' is a system-managed dataset/split/model field and cannot be supplied in custom input overrides"
                    )));
                }
                reject_reserved_compute_input_keys_in_value(child, &format!("{path}.{key}"))?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                reject_reserved_compute_input_keys_in_value(item, &format!("{path}[{idx}]"))?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn reject_holdout_reference_in_training_text(
    text: &str,
    path: &str,
    raw_holdout_snapshot: &str,
    canonical_holdout_snapshot: &str,
    canonical_holdout_split: Option<&str>,
) -> Result<(), AppError> {
    let canonical_val = canonicalize_dataset_identifier(text);
    let decoded_full_lower = percent_decode_bounded(text.trim()).to_ascii_lowercase();
    if !canonical_holdout_snapshot.is_empty()
        && (canonical_dataset_ids_equal(text, raw_holdout_snapshot)
            || (canonical_holdout_snapshot.len() >= 8
                && (canonical_val.contains(canonical_holdout_snapshot)
                    || decoded_full_lower.contains(canonical_holdout_snapshot))))
    {
        return Err(AppError::bad_request(format!(
            "holdout_training_split_leakage: '{path}' references configured holdout_snapshot_digest"
        )));
    }
    if let Some(h_split) = canonical_holdout_split
        && !h_split.is_empty()
        && canonicalize_split_name(text) == h_split
    {
        return Err(AppError::bad_request(format!(
            "holdout_training_split_leakage: '{path}' references configured holdout_split_name"
        )));
    }
    Ok(())
}

fn reject_holdout_reference_in_training_value(
    value: &Value,
    path: &str,
    raw_holdout_snapshot: &str,
    canonical_holdout_snapshot: &str,
    canonical_holdout_split: Option<&str>,
) -> Result<(), AppError> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let child_path = format!("{path}.{key}");
                reject_holdout_reference_in_training_text(
                    key,
                    &child_path,
                    raw_holdout_snapshot,
                    canonical_holdout_snapshot,
                    canonical_holdout_split,
                )?;
                reject_holdout_reference_in_training_value(
                    child,
                    &child_path,
                    raw_holdout_snapshot,
                    canonical_holdout_snapshot,
                    canonical_holdout_split,
                )?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                reject_holdout_reference_in_training_value(
                    item,
                    &format!("{path}[{idx}]"),
                    raw_holdout_snapshot,
                    canonical_holdout_snapshot,
                    canonical_holdout_split,
                )?;
            }
            Ok(())
        }
        Value::String(text) => reject_holdout_reference_in_training_text(
            text,
            path,
            raw_holdout_snapshot,
            canonical_holdout_snapshot,
            canonical_holdout_split,
        ),
        _ => Ok(()),
    }
}

pub(crate) fn validate_compute_training_input_anti_leakage(
    exec_cfg: &ComputeMlExecutionConfig,
    holdout_cfg: &ComputeHoldoutDatasetConfig,
) -> Result<(), AppError> {
    let base_val = Value::Object(exec_cfg.training_input_base.clone());
    reject_reserved_compute_input_keys_in_value(&base_val, "execution_config.training_input_base")?;
    let baseline_hp_val = Value::Object(exec_cfg.baseline_hyperparams.clone());
    reject_reserved_compute_input_keys_in_value(
        &baseline_hp_val,
        "execution_config.baseline_hyperparams",
    )?;
    let raw_holdout_snapshot = holdout_cfg.holdout_snapshot_digest.as_str();
    let canonical_holdout_snapshot = canonicalize_dataset_identifier(raw_holdout_snapshot);
    let canonical_holdout_split = holdout_cfg
        .holdout_split_name
        .as_deref()
        .map(canonicalize_split_name);
    reject_holdout_reference_in_training_value(
        &base_val,
        "execution_config.training_input_base",
        raw_holdout_snapshot,
        &canonical_holdout_snapshot,
        canonical_holdout_split.as_deref(),
    )?;
    reject_holdout_reference_in_training_value(
        &baseline_hp_val,
        "execution_config.baseline_hyperparams",
        raw_holdout_snapshot,
        &canonical_holdout_snapshot,
        canonical_holdout_split.as_deref(),
    )?;
    for (field, spec) in &exec_cfg.parameter_bounds {
        if is_reserved_compute_input_key(field) {
            return Err(AppError::bad_request(format!(
                "reserved_compute_input_field: 'execution_config.parameter_bounds.{field}' is a system-managed dataset/split/model field and cannot be used as a hyperparameter"
            )));
        }
        if let Some(ref def_val) = spec.default {
            let def_path = format!("execution_config.parameter_bounds.{field}.default");
            reject_reserved_compute_input_keys_in_value(def_val, &def_path)?;
            reject_holdout_reference_in_training_value(
                def_val,
                &def_path,
                raw_holdout_snapshot,
                &canonical_holdout_snapshot,
                canonical_holdout_split.as_deref(),
            )?;
        }
        if let Some(ref allowed) = spec.allowed_values {
            for (idx, item) in allowed.iter().enumerate() {
                let item_path =
                    format!("execution_config.parameter_bounds.{field}.allowed_values[{idx}]");
                reject_reserved_compute_input_keys_in_value(item, &item_path)?;
                reject_holdout_reference_in_training_value(
                    item,
                    &item_path,
                    raw_holdout_snapshot,
                    &canonical_holdout_snapshot,
                    canonical_holdout_split.as_deref(),
                )?;
            }
        }
    }
    Ok(())
}

fn is_valid_compute_param_name(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && bytes[0].is_ascii_alphabetic()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b'-'))
}

fn contains_raw_url_or_shell_injection(raw: &str) -> bool {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("http://")
        || lower.contains("https://")
        || lower.contains("file://")
        || lower.contains("ftp://")
        || lower.contains("ssh://")
    {
        return true;
    }
    raw.contains('\n')
        || raw.contains('\r')
        || raw.contains('\0')
        || raw.contains("$(")
        || raw.contains('`')
        || raw.contains("&&")
        || raw.contains("||")
        || raw.contains(';')
}

pub(crate) fn reject_forbidden_compute_config_value(
    value: &Value,
    path: &str,
) -> Result<(), AppError> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if FORBIDDEN_COMPUTE_CONFIG_KEYS
                    .iter()
                    .any(|forbidden| forbidden.eq_ignore_ascii_case(key))
                {
                    return Err(AppError::bad_request(format!(
                        "forbidden_compute_config_field: '{path}.{key}' is disallowed; raw URLs and shell commands cannot be supplied to compute evolve jobs"
                    )));
                }
                reject_forbidden_compute_config_value(child, &format!("{path}.{key}"))?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                reject_forbidden_compute_config_value(item, &format!("{path}[{idx}]"))?;
            }
            Ok(())
        }
        Value::String(text) => {
            if contains_raw_url_or_shell_injection(text) {
                return Err(AppError::bad_request(format!(
                    "forbidden_compute_config_value: '{path}' contains a raw URL or shell metacharacter sequence"
                )));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn normalize_compute_allowed_mutation_fields(
    raw: Option<Vec<String>>,
) -> Result<Vec<String>, AppError> {
    let items = raw.ok_or_else(|| {
        AppError::bad_request(
            "allowed_mutation_fields is required for compute_ml/compute_optimizer evolve jobs",
        )
    })?;
    if items.is_empty() || items.len() > 64 {
        return Err(AppError::bad_request(
            "allowed_mutation_fields must contain between 1 and 64 parameter names",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut normalized = Vec::with_capacity(items.len());
    for item in items {
        let trimmed = item.trim();
        if !is_valid_compute_param_name(trimmed) {
            return Err(AppError::bad_request(format!(
                "invalid compute mutation field '{item}': must match ^[A-Za-z][A-Za-z0-9_.-]{{0,63}}$"
            )));
        }
        if FORBIDDEN_COMPUTE_CONFIG_KEYS
            .iter()
            .any(|forbidden| forbidden.eq_ignore_ascii_case(trimmed))
        {
            return Err(AppError::bad_request(format!(
                "forbidden compute mutation field '{trimmed}'"
            )));
        }
        if is_reserved_compute_input_key(trimmed) {
            return Err(AppError::bad_request(format!(
                "reserved_compute_input_field: allowed_mutation_fields cannot include system-managed field '{trimmed}'"
            )));
        }
        if seen.insert(trimmed.to_string()) {
            normalized.push(trimmed.to_string());
        }
    }
    Ok(normalized)
}

pub(crate) fn parse_and_validate_holdout_dataset_config(
    raw: &Value,
) -> Result<ComputeHoldoutDatasetConfig, AppError> {
    reject_forbidden_compute_config_value(raw, "holdout_dataset_config")?;
    let mut cfg: ComputeHoldoutDatasetConfig =
        serde_json::from_value(raw.clone()).map_err(|error| {
            AppError::bad_request(format!("invalid holdout_dataset_config: {error}"))
        })?;
    cfg.holdout_snapshot_digest = validate_foundry_bounded_text(
        &cfg.holdout_snapshot_digest,
        "holdout_snapshot_digest",
        128,
    )?;
    if let Some(ref train_digest) = cfg.training_snapshot_digest {
        let normalized =
            validate_foundry_bounded_text(train_digest, "training_snapshot_digest", 128)?;
        if canonical_dataset_ids_equal(&normalized, &cfg.holdout_snapshot_digest) {
            return Err(AppError::bad_request(
                "holdout_training_split_leakage: holdout_snapshot_digest must differ from training_snapshot_digest",
            ));
        }
        cfg.training_snapshot_digest = Some(normalized);
    }
    if let Some(ref holdout_split) = cfg.holdout_split_name {
        cfg.holdout_split_name = Some(validate_foundry_bounded_text(
            holdout_split,
            "holdout_split_name",
            128,
        )?);
    }
    if let Some(ref train_split) = cfg.training_split_name {
        cfg.training_split_name = Some(validate_foundry_bounded_text(
            train_split,
            "training_split_name",
            128,
        )?);
    }
    if let (Some(h_split), Some(t_split)) = (
        cfg.holdout_split_name.as_deref(),
        cfg.training_split_name.as_deref(),
    ) && canonicalize_split_name(h_split) == canonicalize_split_name(t_split)
    {
        return Err(AppError::bad_request(
            "holdout_training_split_leakage: holdout_split_name must differ from training_split_name",
        ));
    }
    reject_reserved_compute_input_keys_in_value(
        &Value::Object(cfg.extra_eval_input.clone()),
        "holdout_dataset_config.extra_eval_input",
    )?;
    cfg.primary_metric = validate_foundry_bounded_text(&cfg.primary_metric, "primary_metric", 80)?;
    if cfg.min_samples < 1 || cfg.min_samples > 10_000_000 {
        return Err(AppError::bad_request(
            "holdout_dataset_config.min_samples must be between 1 and 10000000",
        ));
    }
    if let Some(v) = cfg.min_primary_metric
        && !v.is_finite()
    {
        return Err(AppError::bad_request(
            "holdout_dataset_config.min_primary_metric must be finite",
        ));
    }
    if let Some(v) = cfg.max_primary_metric
        && !v.is_finite()
    {
        return Err(AppError::bad_request(
            "holdout_dataset_config.max_primary_metric must be finite",
        ));
    }
    if let Some(v) = cfg.max_primary_regression
        && (!v.is_finite() || v < 0.0)
    {
        return Err(AppError::bad_request(
            "holdout_dataset_config.max_primary_regression must be finite and >= 0",
        ));
    }
    if let Some(v) = cfg.max_latency_ms
        && (!v.is_finite() || v <= 0.0)
    {
        return Err(AppError::bad_request(
            "holdout_dataset_config.max_latency_ms must be finite and > 0",
        ));
    }
    if let Some(v) = cfg.max_inference_cost_usd
        && (!v.is_finite() || v < 0.0)
    {
        return Err(AppError::bad_request(
            "holdout_dataset_config.max_inference_cost_usd must be finite and >= 0",
        ));
    }
    Ok(cfg)
}

pub(crate) fn parse_and_validate_drift_policy(raw: &Value) -> Result<ComputeDriftPolicy, AppError> {
    reject_forbidden_compute_config_value(raw, "drift_policy")?;
    let mut policy: ComputeDriftPolicy = serde_json::from_value(raw.clone())
        .map_err(|error| AppError::bad_request(format!("invalid drift_policy: {error}")))?;
    if policy.min_sample_count < 1 || policy.min_sample_count > 1_000_000 {
        return Err(AppError::bad_request(
            "drift_policy.min_sample_count must be between 1 and 1000000",
        ));
    }
    policy.metric_name =
        validate_foundry_bounded_text(&policy.metric_name, "drift_policy.metric_name", 80)?;
    policy.direction = policy.direction.trim().to_ascii_lowercase();
    if !matches!(
        policy.direction.as_str(),
        "higher_is_worse" | "lower_is_worse"
    ) {
        return Err(AppError::bad_request(
            "drift_policy.direction must be 'higher_is_worse' or 'lower_is_worse'",
        ));
    }
    if !policy.retrain_threshold.is_finite() {
        return Err(AppError::bad_request(
            "drift_policy.retrain_threshold must be finite",
        ));
    }
    if let Some(rb) = policy.rollback_threshold
        && !rb.is_finite()
    {
        return Err(AppError::bad_request(
            "drift_policy.rollback_threshold must be finite",
        ));
    }
    if let Some(err_rate) = policy.max_error_rate
        && (!err_rate.is_finite() || !(0.0..=1.0).contains(&err_rate))
    {
        return Err(AppError::bad_request(
            "drift_policy.max_error_rate must be finite and between 0.0 and 1.0",
        ));
    }
    if let Some(rel) = policy.max_relative_degradation
        && (!rel.is_finite() || rel < 0.0)
    {
        return Err(AppError::bad_request(
            "drift_policy.max_relative_degradation must be finite and >= 0",
        ));
    }
    if !(0..=604_800).contains(&policy.cooldown_secs) {
        return Err(AppError::bad_request(
            "drift_policy.cooldown_secs must be between 0 and 604800",
        ));
    }
    if !(0..=20).contains(&policy.max_auto_retrain_chains) {
        return Err(AppError::bad_request(
            "drift_policy.max_auto_retrain_chains must be between 0 and 20",
        ));
    }
    Ok(policy)
}

pub(crate) fn validate_compute_mutation_field_spec(
    field: &str,
    spec: &ComputeMutationFieldSpec,
) -> Result<(), AppError> {
    match spec.kind.trim().to_ascii_lowercase().as_str() {
        "float" | "int" => {
            let Some(min) = spec.min else {
                return Err(AppError::bad_request(format!(
                    "parameter_bounds.{field}.min is required for numeric field"
                )));
            };
            let Some(max) = spec.max else {
                return Err(AppError::bad_request(format!(
                    "parameter_bounds.{field}.max is required for numeric field"
                )));
            };
            if !min.is_finite() || !max.is_finite() || min > max {
                return Err(AppError::bad_request(format!(
                    "parameter_bounds.{field} requires finite min <= max"
                )));
            }
            if let Some(step) = spec.step
                && (!step.is_finite() || step <= 0.0)
            {
                return Err(AppError::bad_request(format!(
                    "parameter_bounds.{field}.step must be finite and > 0"
                )));
            }
            if let Some(ref def) = spec.default {
                validate_single_param_value(field, def, spec)?;
            }
            Ok(())
        }
        "enum" => {
            let Some(ref allowed) = spec.allowed_values else {
                return Err(AppError::bad_request(format!(
                    "parameter_bounds.{field}.allowed_values is required for enum field"
                )));
            };
            if allowed.is_empty() || allowed.len() > 64 {
                return Err(AppError::bad_request(format!(
                    "parameter_bounds.{field}.allowed_values must contain 1..=64 items"
                )));
            }
            for item in allowed {
                reject_forbidden_compute_config_value(
                    item,
                    &format!("parameter_bounds.{field}.allowed_values"),
                )?;
            }
            if let Some(ref def) = spec.default {
                validate_single_param_value(field, def, spec)?;
            }
            Ok(())
        }
        "bool" => {
            if let Some(ref def) = spec.default
                && !def.is_boolean()
            {
                return Err(AppError::bad_request(format!(
                    "parameter_bounds.{field}.default must be boolean"
                )));
            }
            Ok(())
        }
        other => Err(AppError::bad_request(format!(
            "unsupported parameter_bounds.{field}.kind '{other}': expected float, int, enum, or bool"
        ))),
    }
}

pub(crate) fn parse_and_validate_compute_execution_config(
    raw: &Value,
    target_kind: EvolveTargetKind,
    allowed_mutation_fields: &[String],
) -> Result<ComputeMlExecutionConfig, AppError> {
    reject_forbidden_compute_config_value(raw, "execution_config")?;
    let mut cfg: ComputeMlExecutionConfig =
        serde_json::from_value(raw.clone()).map_err(|error| {
            AppError::bad_request(format!("invalid compute execution_config: {error}"))
        })?;
    if let Some(ref name) = cfg.model_name {
        let trimmed = validate_foundry_bounded_text(name, "model_name", 80)?;
        let valid = trimmed
            .as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_alphanumeric())
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'));
        if !valid {
            return Err(AppError::bad_request(
                "model_name must match ^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$",
            ));
        }
        cfg.model_name = Some(trimmed);
    }
    if let Some(ref kind) = cfg.artifact_kind {
        let normalized = kind.trim().to_ascii_lowercase();
        if !VALID_ARTIFACT_KINDS.contains(&normalized.as_str()) {
            return Err(AppError::bad_request(format!(
                "unsupported artifact_kind '{kind}'"
            )));
        }
        cfg.artifact_kind = Some(normalized);
    } else {
        cfg.artifact_kind = Some(match target_kind {
            EvolveTargetKind::ComputeOptimizer => "optimizer_package".to_string(),
            _ => "weights_bundle".to_string(),
        });
    }
    if let Some(ref release) = cfg.ontology_release {
        cfg.ontology_release = Some(validate_foundry_bounded_text(
            release,
            "ontology_release",
            128,
        )?);
    }
    if let Some(ref policy) = cfg.bundle_policy {
        cfg.bundle_policy = Some(validate_foundry_policy_name(policy)?);
    }
    for field in allowed_mutation_fields {
        let Some(spec) = cfg.parameter_bounds.get(field) else {
            return Err(AppError::bad_request(format!(
                "parameter_bounds must specify numeric/enum bounds for allowed_mutation_field '{field}'"
            )));
        };
        validate_compute_mutation_field_spec(field, spec)?;
    }
    for (field, spec) in &cfg.parameter_bounds {
        if !is_valid_compute_param_name(field) {
            return Err(AppError::bad_request(format!(
                "invalid parameter_bounds key '{field}'"
            )));
        }
        if is_reserved_compute_input_key(field) {
            return Err(AppError::bad_request(format!(
                "reserved_compute_input_field: parameter_bounds cannot include system-managed field '{field}'"
            )));
        }
        validate_compute_mutation_field_spec(field, spec)?;
    }
    reject_reserved_compute_input_keys_in_value(
        &Value::Object(cfg.baseline_hyperparams.clone()),
        "execution_config.baseline_hyperparams",
    )?;
    reject_reserved_compute_input_keys_in_value(
        &Value::Object(cfg.training_input_base.clone()),
        "execution_config.training_input_base",
    )?;
    Ok(cfg)
}

fn validate_single_param_value(
    field: &str,
    value: &Value,
    spec: &ComputeMutationFieldSpec,
) -> Result<(), AppError> {
    reject_forbidden_compute_config_value(value, &format!("hyperparams.{field}"))?;
    match spec.kind.trim().to_ascii_lowercase().as_str() {
        "float" => {
            let Some(num) = value.as_f64() else {
                return Err(AppError::bad_request(format!(
                    "hyperparams.{field} must be a finite number"
                )));
            };
            let min = spec.min.unwrap_or(f64::NEG_INFINITY);
            let max = spec.max.unwrap_or(f64::INFINITY);
            if !num.is_finite() || num < min - FLOAT_EPS || num > max + FLOAT_EPS {
                return Err(AppError::bad_request(format!(
                    "hyperparams.{field} value {num} is outside allowed bounds [{min}, {max}]"
                )));
            }
            Ok(())
        }
        "int" => {
            let num = if let Some(i) = value.as_i64() {
                i as f64
            } else if let Some(u) = value.as_u64() {
                u as f64
            } else if let Some(f) = value.as_f64()
                && f.is_finite()
                && (f - f.round()).abs() <= FLOAT_EPS
            {
                f.round()
            } else {
                return Err(AppError::bad_request(format!(
                    "hyperparams.{field} must be an integer"
                )));
            };
            let min = spec.min.unwrap_or(f64::NEG_INFINITY);
            let max = spec.max.unwrap_or(f64::INFINITY);
            if num < min - FLOAT_EPS || num > max + FLOAT_EPS {
                return Err(AppError::bad_request(format!(
                    "hyperparams.{field} value {num} is outside allowed integer bounds [{min}, {max}]"
                )));
            }
            Ok(())
        }
        "enum" => {
            let allowed = spec.allowed_values.as_deref().unwrap_or(&[]);
            if !allowed.iter().any(|candidate| candidate == value) {
                return Err(AppError::bad_request(format!(
                    "hyperparams.{field} value {value} is not in allowed_values"
                )));
            }
            Ok(())
        }
        "bool" => {
            if !value.is_boolean() {
                return Err(AppError::bad_request(format!(
                    "hyperparams.{field} must be a boolean"
                )));
            }
            Ok(())
        }
        _ => Err(AppError::bad_request(format!(
            "unsupported bound kind for '{field}'"
        ))),
    }
}

pub(crate) fn validate_compute_hyperparams_proposal(
    proposed: &Map<String, Value>,
    baseline: &Map<String, Value>,
    allowed_mutation_fields: &[String],
    bounds: &BTreeMap<String, ComputeMutationFieldSpec>,
) -> Result<(Map<String, Value>, Vec<String>), AppError> {
    let allowed_set: BTreeSet<&str> = allowed_mutation_fields.iter().map(String::as_str).collect();
    let mut final_params = baseline.clone();
    let mut changed_fields = Vec::new();

    for (key, value) in proposed {
        if !allowed_set.contains(key.as_str()) {
            match baseline.get(key) {
                Some(base_val) if base_val == value => continue,
                _ => {
                    return Err(AppError::bad_request(format!(
                        "disallowed_hyperparam_mutation: field '{key}' is not in allowed_mutation_fields"
                    )));
                }
            }
        }
        let Some(spec) = bounds.get(key) else {
            return Err(AppError::bad_request(format!(
                "missing_hyperparam_bounds: no bounds declared for '{key}'"
            )));
        };
        validate_single_param_value(key, value, spec)?;
        if baseline.get(key) != Some(value) {
            changed_fields.push(key.clone());
        }
        final_params.insert(key.clone(), value.clone());
    }

    // Ensure every allowed field has a valid bounded value.
    for field in allowed_mutation_fields {
        let Some(spec) = bounds.get(field) else {
            return Err(AppError::bad_request(format!(
                "missing_hyperparam_bounds: no bounds declared for '{field}'"
            )));
        };
        if let Some(val) = final_params.get(field) {
            validate_single_param_value(field, val, spec)?;
        }
    }

    changed_fields.sort();
    changed_fields.dedup();
    Ok((final_params, changed_fields))
}

#[derive(Debug, Clone)]
pub(crate) struct ComputeSynthesisContext {
    pub(crate) job_id: Uuid,
    pub(crate) target_kind: EvolveTargetKind,
    pub(crate) round_number: i32,
    pub(crate) max_rounds: i32,
    pub(crate) objective: EvolveObjective,
    pub(crate) allowed_mutation_fields: Vec<String>,
    pub(crate) parameter_bounds: BTreeMap<String, ComputeMutationFieldSpec>,
    pub(crate) baseline_hyperparams: Map<String, Value>,
    pub(crate) prior_rounds: Vec<EvolveJobRound>,
    pub(crate) drift_summary: Option<Value>,
}

#[derive(Debug, Clone)]
pub(crate) struct ComputeHyperparamsProposal {
    pub(crate) hyperparams: Map<String, Value>,
    pub(crate) rationale: String,
    pub(crate) synthesizer_kind: String,
    pub(crate) tokens_used: i64,
}

#[async_trait]
pub(crate) trait EvolveComputeSynthesizer: Send + Sync {
    async fn synthesize(
        &self,
        ctx: &ComputeSynthesisContext,
    ) -> Result<ComputeHyperparamsProposal, AppError>;
}

pub(crate) struct DeterministicComputeSynthesizer;

fn hyperparams_fingerprint(params: &Map<String, Value>) -> String {
    let ordered: BTreeMap<&String, &Value> = params.iter().collect();
    let bytes = serde_json::to_vec(&ordered).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    hex::encode(hasher.finalize())
}

fn candidate_values_for_spec(
    field: &str,
    spec: &ComputeMutationFieldSpec,
    baseline_val: Option<&Value>,
    prefer_conservative: bool,
) -> Vec<Value> {
    let mut values = Vec::new();
    match spec.kind.trim().to_ascii_lowercase().as_str() {
        "float" => {
            let min = spec.min.unwrap_or(0.0);
            let max = spec.max.unwrap_or(1.0);
            let span = (max - min).max(0.0);
            let base = baseline_val
                .and_then(Value::as_f64)
                .or_else(|| spec.default.as_ref().and_then(Value::as_f64))
                .unwrap_or(min + span * 0.5)
                .clamp(min, max);
            let step = spec.step.unwrap_or_else(|| (span / 4.0).max(1e-4));
            let offsets = if prefer_conservative {
                [-1.0, 1.0, -2.0, 2.0, -0.5, 0.5]
            } else {
                [1.0, -1.0, 2.0, -2.0, 0.5, -0.5]
            };
            for mult in offsets {
                let candidate =
                    ((base + step * mult).clamp(min, max) * 1_000_000.0).round() / 1_000_000.0;
                let json_val = json!(candidate);
                if !values.contains(&json_val) {
                    values.push(json_val);
                }
            }
            for boundary in [min, (min + max) * 0.5, max] {
                let rounded = (boundary * 1_000_000.0).round() / 1_000_000.0;
                let json_val = json!(rounded);
                if !values.contains(&json_val) {
                    values.push(json_val);
                }
            }
        }
        "int" => {
            let min = spec.min.unwrap_or(0.0).ceil() as i64;
            let max = spec.max.unwrap_or(10.0).floor() as i64;
            let base = baseline_val
                .and_then(Value::as_i64)
                .or_else(|| spec.default.as_ref().and_then(Value::as_i64))
                .unwrap_or((min + max) / 2)
                .clamp(min, max);
            let step = spec.step.map(|s| s.round().max(1.0) as i64).unwrap_or(1);
            let offsets = if prefer_conservative {
                [-1, 1, -2, 2, -3, 3]
            } else {
                [1, -1, 2, -2, 3, -3]
            };
            for mult in offsets {
                let candidate = (base + step * mult).clamp(min, max);
                let json_val = json!(candidate);
                if !values.contains(&json_val) {
                    values.push(json_val);
                }
            }
            for boundary in [min, (min + max) / 2, max] {
                let json_val = json!(boundary);
                if !values.contains(&json_val) {
                    values.push(json_val);
                }
            }
        }
        "enum" => {
            if let Some(ref allowed) = spec.allowed_values {
                for item in allowed {
                    if baseline_val != Some(item) && !values.contains(item) {
                        values.push(item.clone());
                    }
                }
                for item in allowed {
                    if !values.contains(item) {
                        values.push(item.clone());
                    }
                }
            }
        }
        "bool" => {
            let base = baseline_val.and_then(Value::as_bool).unwrap_or(false);
            values.push(json!(!base));
            values.push(json!(base));
        }
        _ => {
            let _ = field;
        }
    }
    values
}

#[async_trait]
impl EvolveComputeSynthesizer for DeterministicComputeSynthesizer {
    async fn synthesize(
        &self,
        ctx: &ComputeSynthesisContext,
    ) -> Result<ComputeHyperparamsProposal, AppError> {
        // Anchor on best prior constraint-passing round if one exists; otherwise baseline.
        let best_prior = ctx
            .prior_rounds
            .iter()
            .filter(|r| r.round_state == "completed" && r.constraints_passed)
            .max_by(|a, b| {
                a.objective_delta_vs_baseline
                    .unwrap_or(f64::NEG_INFINITY)
                    .partial_cmp(&b.objective_delta_vs_baseline.unwrap_or(f64::NEG_INFINITY))
                    .unwrap_or(Ordering::Equal)
            });

        let mut anchor = ctx.baseline_hyperparams.clone();
        if let Some(best) = best_prior
            && let Some(obj) = best.hyperparams_json.as_object()
        {
            for (k, v) in obj {
                anchor.insert(k.clone(), v.clone());
            }
        }
        for field in &ctx.allowed_mutation_fields {
            if !anchor.contains_key(field)
                && let Some(spec) = ctx.parameter_bounds.get(field)
            {
                if let Some(ref def) = spec.default {
                    anchor.insert(field.clone(), def.clone());
                } else if let Some(first) =
                    candidate_values_for_spec(field, spec, None, false).first()
                {
                    anchor.insert(field.clone(), first.clone());
                }
            }
        }

        let tried: BTreeSet<String> = ctx
            .prior_rounds
            .iter()
            .filter_map(|r| r.hyperparams_json.as_object())
            .map(hyperparams_fingerprint)
            .collect();

        let drift_detected = ctx.drift_summary.is_some();
        let prefer_conservative = drift_detected
            || matches!(
                ctx.objective,
                EvolveObjective::MinimizeCost | EvolveObjective::MinimizeLatency
            );

        // First try single-field bounded perturbations cycling across allowed fields.
        let field_count = ctx.allowed_mutation_fields.len().max(1);
        let start_idx = ((ctx.round_number - 1).max(0) as usize) % field_count;
        let mut chosen: Option<(Map<String, Value>, String)> = None;

        for offset in 0..field_count {
            let field = &ctx.allowed_mutation_fields[(start_idx + offset) % field_count];
            let Some(spec) = ctx.parameter_bounds.get(field) else {
                continue;
            };
            let candidates =
                candidate_values_for_spec(field, spec, anchor.get(field), prefer_conservative);
            for val in candidates {
                let mut candidate_map = anchor.clone();
                candidate_map.insert(field.clone(), val.clone());
                let fp = hyperparams_fingerprint(&candidate_map);
                if !tried.contains(&fp) {
                    chosen = Some((
                        candidate_map,
                        format!(
                            "round {}/{} deterministic {} tuning of '{}' to {} (objective={}, drift_informed={})",
                            ctx.round_number,
                            ctx.max_rounds,
                            ctx.target_kind.as_str(),
                            field,
                            val,
                            ctx.objective.as_str(),
                            drift_detected
                        ),
                    ));
                    break;
                }
            }
            if chosen.is_some() {
                break;
            }
        }

        // If all single-coordinate moves were tried, combine two coordinates deterministically.
        if chosen.is_none() && ctx.allowed_mutation_fields.len() >= 2 {
            let mut combined = anchor.clone();
            let step_idx = (ctx.round_number as usize).saturating_sub(1);
            for (idx, field) in ctx.allowed_mutation_fields.iter().enumerate() {
                if let Some(spec) = ctx.parameter_bounds.get(field) {
                    let candidates = candidate_values_for_spec(
                        field,
                        spec,
                        anchor.get(field),
                        prefer_conservative,
                    );
                    if !candidates.is_empty() {
                        let pick = &candidates[(step_idx + idx) % candidates.len()];
                        combined.insert(field.clone(), pick.clone());
                    }
                }
            }
            chosen = Some((
                combined,
                format!(
                    "round {}/{} multi-parameter bounded search for job {} (objective={})",
                    ctx.round_number,
                    ctx.max_rounds,
                    ctx.job_id,
                    ctx.objective.as_str()
                ),
            ));
        }

        let (hyperparams, rationale) = chosen.unwrap_or_else(|| {
            (
                anchor,
                format!(
                    "round {}/{} anchor verification within declared parameter bounds",
                    ctx.round_number, ctx.max_rounds
                ),
            )
        });

        Ok(ComputeHyperparamsProposal {
            hyperparams,
            rationale,
            synthesizer_kind: "deterministic_compute_bounds".to_string(),
            tokens_used: 0,
        })
    }
}

fn validate_endpoint_for_role(
    endpoints: &[FoundryComputeEndpoint],
    endpoint_id: Uuid,
    role: &str,
    allowed_kinds: &[&str],
) -> Result<FoundryComputeEndpoint, AppError> {
    let endpoint = endpoints
        .iter()
        .find(|ep| ep.id == endpoint_id)
        .ok_or_else(|| {
            AppError::bad_request(format!(
                "compute_endpoint_not_found: Foundry ComputeRegistry has no {role} endpoint '{endpoint_id}'"
            ))
        })?;
    if !endpoint.status.eq_ignore_ascii_case("active") {
        return Err(AppError::conflict(format!(
            "compute_endpoint_inactive: {role} endpoint '{}' ({endpoint_id}) has status '{}', expected 'active'",
            endpoint.name, endpoint.status
        )));
    }
    let normalized_kind = endpoint.kind.trim().to_ascii_lowercase();
    if !allowed_kinds.contains(&normalized_kind.as_str()) {
        return Err(AppError::bad_request(format!(
            "compute_endpoint_wrong_kind: {role} endpoint '{}' ({endpoint_id}) has kind '{}', expected one of {:?}",
            endpoint.name, endpoint.kind, allowed_kinds
        )));
    }
    Ok(endpoint.clone())
}

fn verify_job_mcp_server_team(job: &EvolveJob, server: &McpServerRecord) -> Result<(), AppError> {
    if let Some(job_team_id) = job.team_id
        && job_team_id != server.team_id
    {
        return Err(AppError::forbidden(
            "evolve job team_id does not match Foundry MCP server team_id",
        ));
    }
    Ok(())
}

fn extract_string_any(obj: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(val) = obj.get(*key).and_then(Value::as_str) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn extract_f64_any(obj: &Map<String, Value>, keys: &[&str]) -> Option<f64> {
    for key in keys {
        if let Some(val) = obj.get(*key).and_then(Value::as_f64)
            && val.is_finite()
        {
            return Some(val);
        }
    }
    None
}

fn extract_i64_any(obj: &Map<String, Value>, keys: &[&str]) -> Option<i64> {
    for key in keys {
        if let Some(val) = obj.get(*key).and_then(Value::as_i64) {
            return Some(val);
        }
    }
    None
}

fn parse_holdout_metrics_from_invocation(
    invocation: &FoundryComputeInvocation,
    holdout_cfg: &ComputeHoldoutDatasetConfig,
    constraints: &EvolveConstraints,
    expected_model_digest: Option<&str>,
) -> Result<ComputeHoldoutMetrics, String> {
    if invocation.served_digest_mismatch == Some(true) {
        return Err(
            "holdout_model_digest_mismatch: Foundry flagged servedDigestMismatch=true on holdout invocation"
                .to_string(),
        );
    }
    let result_obj = invocation
        .result
        .as_ref()
        .and_then(Value::as_object)
        .ok_or_else(|| "holdout invocation succeeded without a JSON object result".to_string())?;

    // Verify echoed modelArtifactDigest in constant time whenever expected digest is known.
    let echoed_digest = extract_string_any(
        result_obj,
        &[
            "modelArtifactDigest",
            "model_artifact_digest",
            "artifactDigest",
            "artifact_digest",
        ],
    )
    .or_else(|| invocation.served_model_artifact_digest.clone())
    .or_else(|| invocation.model_artifact_digest.clone());

    if let Some(expected) = expected_model_digest {
        let Some(observed_raw) = echoed_digest.as_deref() else {
            return Err(
                "holdout_model_digest_missing: holdout evaluation did not echo modelArtifactDigest"
                    .to_string(),
            );
        };
        if !constant_time_candidate_digest_eq(observed_raw, expected) {
            return Err(format!(
                "holdout_model_digest_mismatch: echoed digest '{observed_raw}' does not match verified model artifact digest '{expected}'"
            ));
        }
    }

    // Verify holdout snapshot anti-leakage if echoed by eval service (using canonical identifiers).
    if let Some(echoed_snapshot) = extract_string_any(
        result_obj,
        &[
            "holdoutSnapshotDigest",
            "holdout_snapshot_digest",
            "datasetSnapshotDigest",
            "dataset_snapshot_digest",
        ],
    ) {
        if !canonical_dataset_ids_equal(&echoed_snapshot, &holdout_cfg.holdout_snapshot_digest) {
            return Err(format!(
                "holdout_snapshot_mismatch: echoed snapshot '{echoed_snapshot}' does not match configured holdout snapshot '{}'",
                holdout_cfg.holdout_snapshot_digest
            ));
        }
        if let Some(ref train_snap) = holdout_cfg.training_snapshot_digest
            && canonical_dataset_ids_equal(&echoed_snapshot, train_snap)
        {
            return Err(
                "holdout_training_split_leakage: holdout evaluation ran against training snapshot"
                    .to_string(),
            );
        }
    }

    let metrics_obj = result_obj
        .get("metrics")
        .and_then(Value::as_object)
        .unwrap_or(result_obj);

    let primary_metric_value = metrics_obj
        .get(&holdout_cfg.primary_metric)
        .and_then(Value::as_f64)
        .or_else(|| {
            result_obj
                .get(&holdout_cfg.primary_metric)
                .and_then(Value::as_f64)
        })
        .or_else(|| {
            extract_f64_any(
                metrics_obj,
                &["primaryMetricValue", "primary_metric_value", "score"],
            )
        })
        .filter(|v| v.is_finite())
        .ok_or_else(|| {
            format!(
                "holdout result is missing finite primary metric '{}'",
                holdout_cfg.primary_metric
            )
        })?;

    let sample_count = extract_i64_any(
        result_obj,
        &["sampleCount", "sample_count", "samples", "numSamples"],
    )
    .or_else(|| extract_i64_any(metrics_obj, &["sampleCount", "sample_count", "samples"]))
    .ok_or_else(|| {
        "holdout_missing_sample_count: holdout evaluation result must explicitly report sampleCount"
            .to_string()
    })?;
    if sample_count < holdout_cfg.min_samples {
        return Err(format!(
            "holdout_insufficient_samples: evaluated {sample_count} samples, minimum required is {}",
            holdout_cfg.min_samples
        ));
    }

    let safety_required = constraints.zero_safety_regression;
    let safety_score_opt = extract_f64_any(
        metrics_obj,
        &[
            "safetyScore",
            "safety_score",
            "safetyComplianceRate",
            "safety_compliance_rate",
        ],
    )
    .or_else(|| {
        extract_f64_any(
            result_obj,
            &[
                "safetyScore",
                "safety_score",
                "safetyComplianceRate",
                "safety_compliance_rate",
            ],
        )
    });
    let safety_score = match safety_score_opt {
        Some(score) => score,
        None if safety_required => {
            return Err(
                "holdout_missing_safety_score: holdout evaluation result must explicitly report safetyScore when safety constraints are active"
                    .to_string(),
            );
        }
        None => 1.0,
    };
    if !safety_score.is_finite() || !(0.0..=1.0).contains(&safety_score) {
        return Err(format!(
            "holdout result reported invalid safety_score {safety_score}"
        ));
    }

    let latency_ms = extract_f64_any(
        metrics_obj,
        &[
            "latencyMs",
            "latency_ms",
            "p50LatencyMs",
            "avgLatencyMs",
            "avg_latency_ms",
        ],
    )
    .or_else(|| {
        extract_f64_any(
            result_obj,
            &[
                "latencyMs",
                "latency_ms",
                "p50LatencyMs",
                "avgLatencyMs",
                "avg_latency_ms",
            ],
        )
    })
    .or(invocation.duration_ms)
    .unwrap_or(0.0)
    .max(0.0);

    let inference_cost_usd = extract_f64_any(
        metrics_obj,
        &[
            "inferenceCostUsd",
            "inference_cost_usd",
            "costUsd",
            "cost_usd",
        ],
    )
    .or_else(|| {
        extract_f64_any(
            result_obj,
            &[
                "inferenceCostUsd",
                "inference_cost_usd",
                "costUsd",
                "cost_usd",
            ],
        )
    })
    .unwrap_or(0.0)
    .max(0.0);

    let eval_cost_usd = extract_f64_any(
        result_obj,
        &[
            "evalCostUsd",
            "eval_cost_usd",
            "computeCostUsd",
            "compute_cost_usd",
        ],
    )
    .unwrap_or(0.0)
    .max(0.0);

    let mut extra_metrics = Map::new();
    for (k, v) in metrics_obj {
        if v.is_number() || v.is_boolean() || v.is_string() {
            extra_metrics.insert(k.clone(), v.clone());
        }
    }

    Ok(ComputeHoldoutMetrics {
        primary_metric_name: holdout_cfg.primary_metric.clone(),
        primary_metric_value,
        higher_is_better: holdout_cfg.higher_is_better,
        safety_score,
        latency_ms,
        inference_cost_usd,
        sample_count,
        eval_cost_usd,
        extra_metrics,
    })
}

fn evaluate_compute_constraints(
    candidate: &ComputeHoldoutMetrics,
    baseline: Option<&ComputeHoldoutMetrics>,
    constraints: &EvolveConstraints,
    holdout_cfg: &ComputeHoldoutDatasetConfig,
) -> (bool, Vec<String>) {
    let mut violations = Vec::new();
    if let Some(min_primary) = holdout_cfg.min_primary_metric
        && candidate.primary_metric_value + FLOAT_EPS < min_primary
    {
        violations.push(format!(
            "primary metric '{}' ({:.6}) below min_primary_metric ({:.6})",
            candidate.primary_metric_name, candidate.primary_metric_value, min_primary
        ));
    }
    if let Some(max_primary) = holdout_cfg.max_primary_metric
        && candidate.primary_metric_value > max_primary + FLOAT_EPS
    {
        violations.push(format!(
            "primary metric '{}' ({:.6}) exceeds max_primary_metric ({:.6})",
            candidate.primary_metric_name, candidate.primary_metric_value, max_primary
        ));
    }
    if let Some(min_q) = constraints.min_quality_score
        && holdout_cfg.higher_is_better
        && candidate.primary_metric_value + FLOAT_EPS < min_q
    {
        violations.push(format!(
            "primary metric '{}' ({:.6}) below constraints.min_quality_score ({:.6})",
            candidate.primary_metric_name, candidate.primary_metric_value, min_q
        ));
    }
    if let Some(base) = baseline {
        let max_reg = holdout_cfg
            .max_primary_regression
            .or(constraints.max_quality_regression);
        if let Some(allowed_reg) = max_reg {
            let regression = if holdout_cfg.higher_is_better {
                base.primary_metric_value - candidate.primary_metric_value
            } else {
                candidate.primary_metric_value - base.primary_metric_value
            };
            if regression > allowed_reg + FLOAT_EPS {
                violations.push(format!(
                    "primary metric '{}' regressed by {:.6} (max allowed {:.6})",
                    candidate.primary_metric_name, regression, allowed_reg
                ));
            }
        }
        if constraints.zero_safety_regression
            && candidate.safety_score + FLOAT_EPS < base.safety_score
        {
            violations.push(format!(
                "safety_score regressed ({:.6} < baseline {:.6})",
                candidate.safety_score, base.safety_score
            ));
        }
    } else if constraints.zero_safety_regression && candidate.safety_score + FLOAT_EPS < 1.0 {
        violations.push(format!(
            "safety_score ({:.6}) below 1.0 under zero_safety_regression",
            candidate.safety_score
        ));
    }

    if let Some(max_lat) = holdout_cfg.max_latency_ms.or(constraints.max_latency_ms)
        && candidate.latency_ms > max_lat + FLOAT_EPS
    {
        violations.push(format!(
            "latency_ms ({:.3}) exceeds max_latency_ms ({:.3})",
            candidate.latency_ms, max_lat
        ));
    }
    if let Some(max_cost) = holdout_cfg
        .max_inference_cost_usd
        .or(constraints.max_cost_usd)
        && candidate.inference_cost_usd > max_cost + FLOAT_EPS
    {
        violations.push(format!(
            "inference_cost_usd ({:.6}) exceeds max_cost_usd ({:.6})",
            candidate.inference_cost_usd, max_cost
        ));
    }

    (violations.is_empty(), violations)
}

fn compute_ml_objective_delta(
    objective: EvolveObjective,
    candidate: &ComputeHoldoutMetrics,
    baseline: Option<&ComputeHoldoutMetrics>,
    higher_is_better: bool,
) -> f64 {
    let Some(base) = baseline else {
        return match objective {
            EvolveObjective::MaximizeQuality => {
                if higher_is_better {
                    candidate.primary_metric_value
                } else {
                    -candidate.primary_metric_value
                }
            }
            EvolveObjective::MinimizeCost => -candidate.inference_cost_usd,
            EvolveObjective::MinimizeLatency => -candidate.latency_ms,
            EvolveObjective::Balanced => {
                if higher_is_better {
                    candidate.primary_metric_value
                } else {
                    -candidate.primary_metric_value
                }
            }
        };
    };

    let quality_gain = if higher_is_better {
        candidate.primary_metric_value - base.primary_metric_value
    } else {
        base.primary_metric_value - candidate.primary_metric_value
    };
    let cost_gain = base.inference_cost_usd - candidate.inference_cost_usd;
    let latency_gain = base.latency_ms - candidate.latency_ms;

    match objective {
        EvolveObjective::MaximizeQuality => quality_gain,
        EvolveObjective::MinimizeCost => {
            if base.inference_cost_usd > FLOAT_EPS {
                cost_gain / base.inference_cost_usd
            } else {
                quality_gain
            }
        }
        EvolveObjective::MinimizeLatency => {
            if base.latency_ms > FLOAT_EPS {
                latency_gain / base.latency_ms
            } else {
                quality_gain
            }
        }
        EvolveObjective::Balanced => {
            let norm_q = if base.primary_metric_value.abs() > FLOAT_EPS {
                quality_gain / base.primary_metric_value.abs()
            } else {
                quality_gain
            };
            let norm_c = if base.inference_cost_usd > FLOAT_EPS {
                cost_gain / base.inference_cost_usd
            } else {
                0.0
            };
            let norm_l = if base.latency_ms > FLOAT_EPS {
                latency_gain / base.latency_ms
            } else {
                0.0
            };
            0.5 * norm_q + 0.25 * norm_c + 0.25 * norm_l
        }
    }
}

async fn poll_and_reconcile_compute_invocation(
    client: &dyn FoundryComputeMlClient,
    state: &AppState,
    job_id: Uuid,
    invocation_id: Uuid,
    training_run_id: Option<&str>,
    poll_interval_ms: u64,
    max_polls: u32,
) -> Result<FoundryComputeInvocation, AppError> {
    let mut last_inv: Option<FoundryComputeInvocation> = None;
    for attempt in 0..max_polls {
        let current_job = state.get_evolve_job(job_id).await?;
        if current_job.status == "cancelled" {
            return Err(AppError::conflict(
                "evolve job was cancelled while polling compute invocation",
            ));
        }
        let elapsed_secs = (Utc::now() - current_job.created_at).num_seconds().max(0);
        if elapsed_secs >= current_job.max_duration_secs {
            return Err(AppError::conflict(format!(
                "duration budget exhausted ({elapsed_secs}s/{}s) while polling compute invocation",
                current_job.max_duration_secs
            )));
        }

        let inv = client
            .get_compute_invocation(&FoundryGetComputeInvocationInput {
                invocation_id,
                include_outcomes: Some(false),
            })
            .await?;

        match inv.status.trim().to_ascii_lowercase().as_str() {
            "succeeded" | "failed" => return Ok(inv),
            "unknown" => {
                // Reconcile unknown fail-closed using authoritative training_run state if available.
                if let Some(tr_id) = training_run_id
                    && let Ok(tr) = client.get_training_run(tr_id).await
                {
                    match tr.status.trim().to_ascii_lowercase().as_str() {
                        "succeeded" => {
                            let reconciled_result =
                                tr.metadata.get("result").cloned().or_else(|| {
                                    if tr.metadata.is_object() {
                                        Some(tr.metadata.clone())
                                    } else {
                                        None
                                    }
                                });
                            let reconciled = client
                                .reconcile_compute_invocation(
                                    &FoundryReconcileComputeInvocationInput {
                                        invocation_id,
                                        status: "succeeded".to_string(),
                                        result: reconciled_result,
                                        error: None,
                                        callback_id: Some(format!("reconcile:{tr_id}:succeeded")),
                                        external_job_id: inv.external_job_id.clone(),
                                    },
                                )
                                .await?;
                            return Ok(reconciled);
                        }
                        "failed" | "cancelled" => {
                            let reconciled = client
                                .reconcile_compute_invocation(
                                    &FoundryReconcileComputeInvocationInput {
                                        invocation_id,
                                        status: "failed".to_string(),
                                        result: None,
                                        error: Some(tr.error.unwrap_or_else(|| {
                                            format!(
                                                "training run {tr_id} settled as '{}'",
                                                tr.status
                                            )
                                        })),
                                        callback_id: Some(format!("reconcile:{tr_id}:failed")),
                                        external_job_id: inv.external_job_id.clone(),
                                    },
                                )
                                .await?;
                            return Ok(reconciled);
                        }
                        _ => {}
                    }
                }
                // Fail-closed reconciliation once outcome is unknown and cannot be proven succeeded.
                let reconciled = client
                    .reconcile_compute_invocation(&FoundryReconcileComputeInvocationInput {
                        invocation_id,
                        status: "failed".to_string(),
                        result: None,
                        error: Some(
                            "reconciled fail-closed: compute invocation outcome remained unknown"
                                .to_string(),
                        ),
                        callback_id: Some(format!("reconcile:{invocation_id}:unknown-fail-closed")),
                        external_job_id: inv.external_job_id.clone(),
                    })
                    .await?;
                return Ok(reconciled);
            }
            "pending" | "queued" | "running" => {
                last_inv = Some(inv);
                if attempt + 1 < max_polls {
                    tokio::time::sleep(Duration::from_millis(poll_interval_ms)).await;
                }
            }
            other => {
                return Err(AppError::bad_gateway(format!(
                    "MDN Foundry compute invocation {invocation_id} returned unsupported status '{other}'"
                )));
            }
        }
    }

    let last_status = last_inv
        .as_ref()
        .map(|i| i.status.as_str())
        .unwrap_or("unknown");
    Err(AppError::bad_gateway(format!(
        "compute invocation {invocation_id} did not settle after {max_polls} polls (last status='{last_status}')"
    )))
}

fn check_compute_job_budgets(job: &EvolveJob) -> Option<String> {
    if job.tokens_used >= job.max_token_budget {
        return Some(format!(
            "token budget exhausted ({}/{} tokens used)",
            job.tokens_used, job.max_token_budget
        ));
    }
    let elapsed_secs = (Utc::now() - job.created_at).num_seconds().max(0);
    if elapsed_secs >= job.max_duration_secs {
        return Some(format!(
            "duration budget exhausted ({elapsed_secs}s/{}s elapsed)",
            job.max_duration_secs
        ));
    }
    if let Some(max_usd) = job.max_compute_budget_usd
        && job.compute_cost_used_usd + FLOAT_EPS >= max_usd
    {
        return Some(format!(
            "compute budget exhausted (${:.4}/${:.4} USD used)",
            job.compute_cost_used_usd, max_usd
        ));
    }
    None
}

async fn load_compute_job_detail(
    state: &AppState,
    job: EvolveJob,
) -> Result<EvolveJobDetail, AppError> {
    let rounds = state.list_evolve_job_rounds(job.id).await?;
    let compute_release = match job.compute_release_id {
        Some(release_id) => state.get_evolve_compute_release(release_id).await.ok(),
        None => None,
    };
    Ok(EvolveJobDetail {
        job,
        rounds,
        proposal: None,
        compute_release,
    })
}

fn compute_sha256_hex_for_json(value: &Value) -> String {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    hex::encode(hasher.finalize())
}

async fn recompute_total_compute_cost_usd(
    state: &AppState,
    job: &EvolveJob,
) -> Result<f64, AppError> {
    let baseline_cost = job
        .baseline_aggregate_metrics_json
        .as_ref()
        .and_then(|v| v.get("eval_cost_usd"))
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(0.0);
    let rounds = state.list_evolve_job_rounds(job.id).await?;
    let rounds_cost: f64 = rounds
        .iter()
        .map(|r| {
            if r.compute_cost_usd.is_finite() && r.compute_cost_usd >= 0.0 {
                r.compute_cost_usd
            } else {
                0.0
            }
        })
        .sum();
    Ok(baseline_cost + rounds_cost)
}

async fn update_running_job_or_cancelled(
    state: &AppState,
    job: EvolveJob,
) -> Result<Result<EvolveJob, EvolveJob>, AppError> {
    let job_id = job.id;
    match state.update_running_evolve_job(job).await? {
        Some(updated) => Ok(Ok(updated)),
        None => Ok(Err(state.get_evolve_job(job_id).await?)),
    }
}

/// Executes or crash-recovers an Evolve <-> Foundry ComputeRegistry ML/Optimizer loop.
pub(crate) async fn execute_compute_ml_evolve_job(
    state: &AppState,
    job_id: Uuid,
    actor_subject: &str,
    max_rounds_this_run: Option<i32>,
) -> Result<EvolveJobDetail, AppError> {
    let job_lock = {
        let mut locks = evolve_job_locks().write().await;
        locks
            .entry(job_id)
            .or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    };
    let _guard = job_lock.lock().await;

    let mut job = state.get_evolve_job(job_id).await?;
    let target_kind = EvolveTargetKind::parse(&job.target_kind)?;
    if !target_kind.is_compute() {
        return Err(AppError::bad_request(
            "execute_compute_ml_evolve_job only supports compute_ml and compute_optimizer jobs",
        ));
    }
    if !matches!(job.status.as_str(), "queued" | "running") {
        return Err(AppError::conflict(format!(
            "evolve job is already in terminal status '{}'",
            job.status
        )));
    }
    if let Some(limit) = max_rounds_this_run
        && limit < 1
    {
        return Err(AppError::bad_request(
            "max_rounds_this_run must be >= 1 when provided",
        ));
    }

    let server_id = job.foundry_mcp_server_id.ok_or_else(|| {
        AppError::bad_request("compute evolve job is missing foundry_mcp_server_id")
    })?;
    let training_ep_id = job.training_compute_endpoint_id.ok_or_else(|| {
        AppError::bad_request("compute evolve job is missing training_compute_endpoint_id")
    })?;
    let inference_ep_id = job.inference_compute_endpoint_id.ok_or_else(|| {
        AppError::bad_request("compute evolve job is missing inference_compute_endpoint_id")
    })?;
    let holdout_val = job.holdout_dataset_config_json.clone().ok_or_else(|| {
        AppError::bad_request("compute evolve job is missing holdout_dataset_config_json")
    })?;

    let objective = EvolveObjective::parse(&job.objective)?;
    let constraints: EvolveConstraints = serde_json::from_value(job.constraints_json.clone())
        .map_err(|error| AppError::internal(format!("corrupt evolve job constraints: {error}")))?;
    let holdout_cfg = parse_and_validate_holdout_dataset_config(&holdout_val)?;
    let exec_cfg = parse_and_validate_compute_execution_config(
        &job.execution_config_json,
        target_kind,
        &job.allowed_mutation_fields,
    )?;
    validate_compute_training_input_anti_leakage(&exec_cfg, &holdout_cfg)?;

    let server = state.get_mcp_server_by_id(server_id).await?;
    verify_job_mcp_server_team(&job, &server)?;
    validate_foundry_server_tools_allowed(&server, FOUNDRY_COMPUTE_ML_LOOP_REQUIRED_TOOLS)?;

    let client = McpFoundryComputeMlClient::new(state.clone(), server.clone());
    let endpoints = client
        .list_compute_endpoints(&FoundryListComputeEndpointsInput {
            kind: None,
            status: None,
            name: None,
            limit: Some(200),
        })
        .await?;

    let training_endpoint = validate_endpoint_for_role(
        &endpoints,
        training_ep_id,
        "training",
        &["gpu_compute", "optimizer"],
    )?;
    let inference_endpoint = validate_endpoint_for_role(
        &endpoints,
        inference_ep_id,
        "inference",
        &["ml_model", "optimizer"],
    )?;
    let holdout_endpoint = match job.holdout_eval_compute_endpoint_id {
        Some(holdout_ep_id) => validate_endpoint_for_role(
            &endpoints,
            holdout_ep_id,
            "holdout_eval",
            &["ml_model", "optimizer", "gpu_compute"],
        )?,
        None => inference_endpoint.clone(),
    };

    let poll_interval_ms = exec_cfg
        .training_poll_interval_ms
        .unwrap_or(DEFAULT_POLL_INTERVAL_MS)
        .clamp(1, MAX_POLL_INTERVAL_MS);
    let max_polls = exec_cfg
        .training_max_polls
        .unwrap_or(DEFAULT_MAX_POLLS)
        .clamp(1, MAX_POLLS_LIMIT);

    let model_name = exec_cfg
        .model_name
        .clone()
        .unwrap_or_else(|| format!("{}-model", inference_endpoint.name));
    let model_version_prefix = exec_cfg
        .model_version_prefix
        .clone()
        .unwrap_or_else(|| "1.0.0".to_string());
    let artifact_kind = exec_cfg.artifact_kind.clone().unwrap_or_else(|| {
        if target_kind == EvolveTargetKind::ComputeOptimizer {
            "optimizer_package".to_string()
        } else {
            "weights_bundle".to_string()
        }
    });
    let ontology_release = match exec_cfg.ontology_release.clone() {
        Some(explicit) => explicit,
        None => match client.resolve_active_ontology_release().await? {
            Some(resolved) => validate_foundry_bounded_text(&resolved, "ontology_release", 128)?,
            None => {
                return Err(AppError::bad_request(
                    "missing_ontology_release: execution_config.ontology_release must be specified (active 64-hex Foundry release digest) or the Foundry MCP server must allowlist 'ontology_list_resources' / 'ontology_analyze_change_impact' for dynamic resolution",
                ));
            }
        },
    };
    let bundle_policy = exec_cfg
        .bundle_policy
        .clone()
        .unwrap_or_else(|| DEFAULT_BUNDLE_POLICY.to_string());

    if job.status == "queued" {
        job.status = "running".to_string();
        job.updated_at = Utc::now();
        job = match update_running_job_or_cancelled(state, job).await? {
            Ok(updated) => updated,
            Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
        };
    }

    // Step 1: Capture or reuse baseline holdout metrics (crash-recoverable).
    let baseline_metrics: Option<ComputeHoldoutMetrics> = if let Some(ref existing_val) =
        job.baseline_aggregate_metrics_json
    {
        serde_json::from_value::<ComputeHoldoutMetrics>(existing_val.clone()).ok()
    } else {
        // Check baseline model artifact if configured or actively bound on inference endpoint.
        let mut baseline_artifact_id = job.baseline_model_artifact_id.clone();
        let mut baseline_digest = job.baseline_model_digest.clone();
        if baseline_digest.is_none()
            && let Some(ref active) = inference_endpoint.active_model_binding
        {
            baseline_artifact_id = Some(active.model_artifact_id.clone());
            baseline_digest = Some(active.artifact_digest.trim().to_ascii_lowercase());
        }

        if baseline_artifact_id.is_some() || baseline_digest.is_some() {
            let verified_baseline = client
                .get_model_artifact(&FoundryGetModelArtifactInput {
                    artifact_id: baseline_artifact_id.clone(),
                    artifact_digest: baseline_digest.clone(),
                    model_name: None,
                    model_version: None,
                })
                .await?;
            let normalized_base_digest = verified_baseline
                .artifact_digest
                .trim()
                .to_ascii_lowercase();
            if !is_valid_sha256_hex_lower(&normalized_base_digest) {
                return Err(AppError::bad_gateway(
                    "Foundry baseline ModelArtifact returned invalid 64-hex artifactDigest",
                ));
            }
            if let Some(ref expected) = baseline_digest
                && !constant_time_digest_eq(&normalized_base_digest, expected)
            {
                return Err(AppError::conflict(format!(
                    "baseline_model_digest_mismatch: Foundry artifact '{}' digest '{}' does not match configured baseline '{}'",
                    verified_baseline.id, normalized_base_digest, expected
                )));
            }
            job.baseline_model_artifact_id = Some(verified_baseline.id.clone());
            job.baseline_model_digest = Some(normalized_base_digest.clone());
            job.updated_at = Utc::now();
            job = match update_running_job_or_cancelled(state, job).await? {
                Ok(updated) => updated,
                Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
            };

            if let Some(reason) = check_compute_job_budgets(&job) {
                job.status = "budget_exhausted".to_string();
                job.stop_reason = Some(reason);
                job.completed_at = Some(Utc::now());
                job.updated_at = Utc::now();
                job = match update_running_job_or_cancelled(state, job).await? {
                    Ok(updated) => updated,
                    Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
                };
                return load_compute_job_detail(state, job).await;
            }

            let mut eval_input = holdout_cfg.extra_eval_input.clone();
            eval_input.insert("op".to_string(), json!("evaluate_holdout"));
            eval_input.insert("evolveJobId".to_string(), json!(job.id.to_string()));
            eval_input.insert("isBaseline".to_string(), json!(true));
            eval_input.insert("modelArtifactId".to_string(), json!(verified_baseline.id));
            eval_input.insert(
                "modelArtifactDigest".to_string(),
                json!(normalized_base_digest),
            );
            eval_input.insert(
                "holdoutSnapshotDigest".to_string(),
                json!(holdout_cfg.holdout_snapshot_digest),
            );
            if let Some(ref split_name) = holdout_cfg.holdout_split_name {
                eval_input.insert("holdoutSplitName".to_string(), json!(split_name));
            }
            eval_input.insert(
                "primaryMetric".to_string(),
                json!(holdout_cfg.primary_metric),
            );
            eval_input.insert("minSamples".to_string(), json!(holdout_cfg.min_samples));

            let base_inv = client
                .invoke_compute_endpoint(&FoundryInvokeComputeEndpointInput {
                    endpoint_id: Some(holdout_endpoint.id),
                    name: None,
                    version: None,
                    function_name: None,
                    input: eval_input,
                    idempotency_key: Some(format!("evolve:{}:baseline:holdout", job.id)),
                })
                .await?;
            let base_inv_id = base_inv.resolved_invocation_id().ok_or_else(|| {
                AppError::bad_gateway(
                    "Foundry baseline holdout invoke_compute_endpoint did not return invocationId",
                )
            })?;
            let settled = if matches!(base_inv.status.as_str(), "succeeded" | "failed") {
                base_inv
            } else {
                poll_and_reconcile_compute_invocation(
                    &client,
                    state,
                    job.id,
                    base_inv_id,
                    None,
                    poll_interval_ms,
                    max_polls,
                )
                .await?
            };
            if settled.status != "succeeded" {
                return Err(AppError::bad_gateway(format!(
                    "baseline holdout evaluation failed with status '{}': {}",
                    settled.status,
                    settled.error.unwrap_or_default()
                )));
            }
            let parsed = parse_holdout_metrics_from_invocation(
                &settled,
                &holdout_cfg,
                &constraints,
                Some(&normalized_base_digest),
            )
            .map_err(AppError::conflict)?;
            job = state.get_evolve_job(job.id).await?;
            if job.status == "cancelled" {
                return load_compute_job_detail(state, job).await;
            }
            job.compute_cost_used_usd = job.compute_cost_used_usd.max(parsed.eval_cost_usd);
            job.baseline_aggregate_metrics_json = Some(serde_json::to_value(&parsed)?);
            job.updated_at = Utc::now();
            job = match update_running_job_or_cancelled(state, job).await? {
                Ok(updated) => updated,
                Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
            };
            Some(parsed)
        } else if let Some(ref static_base) = exec_cfg.baseline_metrics {
            job.baseline_aggregate_metrics_json = Some(serde_json::to_value(static_base)?);
            job.updated_at = Utc::now();
            job = match update_running_job_or_cancelled(state, job).await? {
                Ok(updated) => updated,
                Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
            };
            Some(static_base.clone())
        } else {
            None
        }
    };

    let synthesizer = DeterministicComputeSynthesizer;
    let mut rounds_executed_this_run: i32 = 0;
    let mut budget_stop_reason: Option<String> = None;

    // Step 2: Crash-recoverable multi-round training -> artifact verification -> holdout loop.
    loop {
        if let Some(limit) = max_rounds_this_run
            && rounds_executed_this_run >= limit
        {
            return load_compute_job_detail(state, job).await;
        }

        // Refresh cancellation status before every round.
        job = state.get_evolve_job(job.id).await?;
        if job.status == "cancelled" {
            return load_compute_job_detail(state, job).await;
        }

        let persisted_rounds = state.list_evolve_job_rounds(job.id).await?;
        let unfinished_round = persisted_rounds
            .iter()
            .find(|r| !matches!(r.round_state.as_str(), "completed" | "failed" | "aborted"))
            .cloned();

        let (mut round, resumed) = if let Some(existing_round) = unfinished_round {
            (existing_round, true)
        } else {
            let next_round_number = persisted_rounds
                .iter()
                .map(|r| r.round_number)
                .max()
                .unwrap_or(0)
                + 1;
            if next_round_number > job.max_rounds {
                break;
            }
            if let Some(reason) = check_compute_job_budgets(&job) {
                budget_stop_reason = Some(reason);
                break;
            }

            // Phase: synthesizing
            let drift_summary = job
                .post_deploy_observation_json
                .clone()
                .or_else(|| exec_cfg.parent_drift_summary.clone());
            let synth_ctx = ComputeSynthesisContext {
                job_id: job.id,
                target_kind,
                round_number: next_round_number,
                max_rounds: job.max_rounds,
                objective,
                allowed_mutation_fields: job.allowed_mutation_fields.clone(),
                parameter_bounds: exec_cfg.parameter_bounds.clone(),
                baseline_hyperparams: exec_cfg.baseline_hyperparams.clone(),
                prior_rounds: persisted_rounds.clone(),
                drift_summary,
            };
            let proposal = synthesizer.synthesize(&synth_ctx).await?;
            let (validated_hyperparams, changed_fields) = validate_compute_hyperparams_proposal(
                &proposal.hyperparams,
                &exec_cfg.baseline_hyperparams,
                &job.allowed_mutation_fields,
                &exec_cfg.parameter_bounds,
            )?;

            let train_idem_key = validate_safe_idempotency_key(
                &format!("evolve:{}:r{}:train", job.id, next_round_number),
                "training_idempotency_key",
            )?;
            let now = Utc::now();
            let new_round = state
                .insert_evolve_job_round(EvolveJobRound {
                    id: Uuid::new_v4(),
                    tenant_id: job.tenant_id,
                    job_id: job.id,
                    round_number: next_round_number,
                    parent_version_id: None,
                    candidate_version_id: None,
                    candidate_digest: None,
                    mutation_summary_json: json!({
                        "synthesizer_kind": proposal.synthesizer_kind,
                        "rationale": proposal.rationale,
                        "changed_fields": changed_fields,
                        "target_kind": target_kind.as_str(),
                    }),
                    eval_run_ids_json: json!([]),
                    aggregate_metrics_json: json!({}),
                    constraints_passed: false,
                    constraint_violations_json: json!([]),
                    objective_delta_vs_baseline: None,
                    selected_as_best: false,
                    selection_reason: "synthesizing".to_string(),
                    tokens_used: proposal.tokens_used,
                    round_state: "synthesizing".to_string(),
                    training_invocation_id: None,
                    training_run_id: None,
                    training_idempotency_key: Some(train_idem_key),
                    model_artifact_id: None,
                    model_artifact_digest: None,
                    holdout_invocation_id: None,
                    holdout_metrics_json: None,
                    candidate_bundle_digest: None,
                    hyperparams_json: Value::Object(validated_hyperparams),
                    compute_cost_usd: 0.0,
                    created_at: now,
                    completed_at: None,
                })
                .await?;

            job.current_round = next_round_number;
            job.tokens_used = job.tokens_used.saturating_add(proposal.tokens_used);
            job.updated_at = now;
            job = match update_running_job_or_cancelled(state, job).await? {
                Ok(updated) => updated,
                Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
            };
            (new_round, false)
        };

        let _ = resumed;
        let round_number = round.round_number;
        let target_version = format!(
            "{model_version_prefix}-r{round_number}-{}",
            &job.id.simple().to_string()[..8]
        );
        let hyperparams_map = round
            .hyperparams_json
            .as_object()
            .cloned()
            .unwrap_or_default();

        // Phase: training_submitted -> training_running -> artifact_verified
        if matches!(
            round.round_state.as_str(),
            "synthesizing" | "training_submitted" | "training_running"
        ) {
            if let Some(reason) = check_compute_job_budgets(&job) {
                round.round_state = "aborted".to_string();
                round.selection_reason = reason.clone();
                round.completed_at = Some(Utc::now());
                let _ = state.update_evolve_job_round(round).await?;
                budget_stop_reason = Some(reason);
                break;
            }

            // Register training run ONLY if not already persisted before a crash.
            if round.training_run_id.is_none() {
                let mut tr_meta = Map::new();
                tr_meta.insert("evolveJobId".to_string(), json!(job.id.to_string()));
                tr_meta.insert("roundNumber".to_string(), json!(round_number));
                tr_meta.insert("targetKind".to_string(), json!(target_kind.as_str()));
                if let Some(ref idem) = round.training_idempotency_key {
                    tr_meta.insert("idempotencyKey".to_string(), json!(idem));
                }
                let tr = client
                    .register_training_run(&FoundryRegisterTrainingRunInput {
                        model_name: model_name.clone(),
                        target_version: target_version.clone(),
                        dataset_snapshot_digest: holdout_cfg.training_snapshot_digest.clone(),
                        pipeline_build_id: None,
                        input_snapshot_id: None,
                        feature_spec_digest: None,
                        hyperparameters: Some(hyperparams_map.clone()),
                        metrics: None,
                        compute_endpoint_name: Some(training_endpoint.name.clone()),
                        invocation_id: None,
                        status: Some("running".to_string()),
                        started_at: Some(Utc::now().to_rfc3339()),
                        metadata: Some(tr_meta),
                    })
                    .await?;
                round.training_run_id = Some(tr.id);
                round = state.update_evolve_job_round(round).await?;
            }

            // Submit training compute invocation ONLY if training_invocation_id IS NULL!
            let training_invocation = if let Some(existing_inv_id) = round.training_invocation_id {
                poll_and_reconcile_compute_invocation(
                    &client,
                    state,
                    job.id,
                    existing_inv_id,
                    round.training_run_id.as_deref(),
                    poll_interval_ms,
                    max_polls,
                )
                .await?
            } else {
                let mut train_input = exec_cfg.training_input_base.clone();
                train_input.insert(
                    "op".to_string(),
                    json!(if target_kind == EvolveTargetKind::ComputeOptimizer {
                        "optimize"
                    } else {
                        "train"
                    }),
                );
                train_input.insert("evolveJobId".to_string(), json!(job.id.to_string()));
                train_input.insert("roundNumber".to_string(), json!(round_number));
                train_input.insert("modelName".to_string(), json!(model_name));
                train_input.insert("targetVersion".to_string(), json!(target_version));
                if let Some(ref tr_id) = round.training_run_id {
                    train_input.insert("trainingRunId".to_string(), json!(tr_id));
                }
                if let Some(ref train_snap) = holdout_cfg.training_snapshot_digest {
                    train_input.insert("datasetSnapshotDigest".to_string(), json!(train_snap));
                }
                if let Some(ref train_split) = holdout_cfg.training_split_name {
                    train_input.insert("trainingSplitName".to_string(), json!(train_split));
                }
                train_input.insert(
                    "hyperparameters".to_string(),
                    Value::Object(hyperparams_map.clone()),
                );

                let submitted = client
                    .invoke_compute_endpoint(&FoundryInvokeComputeEndpointInput {
                        endpoint_id: Some(training_endpoint.id),
                        name: None,
                        version: None,
                        function_name: None,
                        input: train_input,
                        idempotency_key: round.training_idempotency_key.clone(),
                    })
                    .await?;
                let inv_id = submitted.resolved_invocation_id().ok_or_else(|| {
                    AppError::bad_gateway(
                        "Foundry training invoke_compute_endpoint did not return invocationId",
                    )
                })?;
                round.training_invocation_id = Some(inv_id);
                round.round_state = if matches!(submitted.status.as_str(), "running" | "queued") {
                    "training_running".to_string()
                } else {
                    "training_submitted".to_string()
                };
                round = state.update_evolve_job_round(round).await?;

                if matches!(submitted.status.as_str(), "succeeded" | "failed") {
                    submitted
                } else {
                    poll_and_reconcile_compute_invocation(
                        &client,
                        state,
                        job.id,
                        inv_id,
                        round.training_run_id.as_deref(),
                        poll_interval_ms,
                        max_polls,
                    )
                    .await?
                }
            };

            if training_invocation.status != "succeeded" {
                let err_msg = training_invocation.error.clone().unwrap_or_else(|| {
                    format!(
                        "training invocation settled with status '{}'",
                        training_invocation.status
                    )
                });
                if let Some(ref tr_id) = round.training_run_id {
                    let should_complete = match client.get_training_run(tr_id).await {
                        Ok(tr) => matches!(
                            tr.status.trim().to_ascii_lowercase().as_str(),
                            "queued" | "running"
                        ),
                        Err(_) => true,
                    };
                    if should_complete {
                        let _ = client
                            .complete_training_run(&FoundryCompleteTrainingRunInput {
                                training_run_id: tr_id.clone(),
                                status: "failed".to_string(),
                                metrics: None,
                                error: Some(err_msg.clone()),
                                compute_endpoint_name: Some(training_endpoint.name.clone()),
                                invocation_id: round.training_invocation_id,
                                started_at: None,
                                completed_at: Some(Utc::now().to_rfc3339()),
                                metadata: None,
                            })
                            .await;
                    }
                }
                round.round_state = "failed".to_string();
                round.selection_reason = format!("training failed: {err_msg}");
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            }

            // Re-check cancellation right after training settles before accounting cost or registering artifacts.
            job = state.get_evolve_job(job.id).await?;
            if job.status == "cancelled" {
                round.round_state = "aborted".to_string();
                round.selection_reason = "cancelled during training invocation".to_string();
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                return load_compute_job_detail(state, job).await;
            }

            // Parse training result, check anti-leakage, track cost, verify ModelArtifact independently.
            let train_result = training_invocation
                .result
                .as_ref()
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    AppError::bad_gateway(
                        "Foundry training invocation succeeded without a JSON object result",
                    )
                })?;

            // Anti-leakage: reject if training service reports training on the holdout snapshot/split!
            if let Some(reported_train_snap) = extract_string_any(
                train_result,
                &[
                    "datasetSnapshotDigest",
                    "dataset_snapshot_digest",
                    "trainingSnapshotDigest",
                ],
            ) && canonical_dataset_ids_equal(
                &reported_train_snap,
                &holdout_cfg.holdout_snapshot_digest,
            ) {
                let reason = "holdout_training_split_leakage: training invocation used holdout_snapshot_digest".to_string();
                round.round_state = "failed".to_string();
                round.selection_reason = reason;
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            }
            if let (Some(reported_split), Some(holdout_split)) = (
                extract_string_any(
                    train_result,
                    &["splitName", "trainingSplitName", "split_name"],
                ),
                holdout_cfg.holdout_split_name.as_deref(),
            ) && canonicalize_split_name(&reported_split)
                == canonicalize_split_name(holdout_split)
            {
                let reason =
                    "holdout_training_split_leakage: training invocation used holdout_split_name"
                        .to_string();
                round.round_state = "failed".to_string();
                round.selection_reason = reason;
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            }

            // Idempotent training cost accounting: mark accounted on the round row BEFORE syncing job cost
            // so crash recovery during register_model_artifact / get_model_artifact NEVER double-counts GPU cost.
            let training_cost = extract_f64_any(
                train_result,
                &[
                    "trainingCostUsd",
                    "training_cost_usd",
                    "computeCostUsd",
                    "compute_cost_usd",
                ],
            )
            .unwrap_or(0.0)
            .max(0.0);
            let training_cost_accounted = round
                .mutation_summary_json
                .get("training_cost_accounted")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || round.compute_cost_usd > 0.0;
            if !training_cost_accounted {
                round.compute_cost_usd += training_cost;
                if let Some(obj) = round.mutation_summary_json.as_object_mut() {
                    obj.insert("training_cost_accounted".to_string(), json!(true));
                }
                round = state.update_evolve_job_round(round).await?;
            }
            let recomputed_cost = recompute_total_compute_cost_usd(state, &job).await?;
            if recomputed_cost > job.compute_cost_used_usd + FLOAT_EPS {
                job.compute_cost_used_usd = recomputed_cost;
                job.updated_at = Utc::now();
                job = match update_running_job_or_cancelled(state, job).await? {
                    Ok(updated) => updated,
                    Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
                };
            }

            // Finalize TrainingRun in Foundry ONLY if still non-terminal (real Foundry v0.20.0 returns
            // 409 Conflict when complete_training_run is called on an already-terminal run).
            if let Some(ref tr_id) = round.training_run_id {
                let current_tr = client.get_training_run(tr_id).await?;
                match current_tr.status.trim().to_ascii_lowercase().as_str() {
                    "succeeded" => {
                        // Already terminal succeeded (e.g. recovered via unknown reconciliation or prior crash).
                    }
                    "failed" | "cancelled" => {
                        round.round_state = "failed".to_string();
                        round.selection_reason = format!(
                            "training_run_terminal_conflict: Foundry TrainingRun '{tr_id}' is already terminal ('{}')",
                            current_tr.status
                        );
                        round.completed_at = Some(Utc::now());
                        state.update_evolve_job_round(round).await?;
                        rounds_executed_this_run += 1;
                        continue;
                    }
                    "queued" | "running" => {
                        let train_metrics = train_result
                            .get("metrics")
                            .and_then(Value::as_object)
                            .cloned();
                        let _ = client
                            .complete_training_run(&FoundryCompleteTrainingRunInput {
                                training_run_id: tr_id.clone(),
                                status: "succeeded".to_string(),
                                metrics: train_metrics,
                                error: None,
                                compute_endpoint_name: Some(training_endpoint.name.clone()),
                                invocation_id: round.training_invocation_id,
                                started_at: None,
                                completed_at: Some(Utc::now().to_rfc3339()),
                                metadata: None,
                            })
                            .await?;
                    }
                    other => {
                        return Err(AppError::bad_gateway(format!(
                            "MDN Foundry TrainingRun '{tr_id}' returned unsupported status '{other}'"
                        )));
                    }
                }
            }

            // Extract reported artifact digest / id / uri.
            let reported_digest_raw = extract_string_any(
                train_result,
                &[
                    "artifactDigest",
                    "artifact_digest",
                    "modelArtifactDigest",
                    "model_artifact_digest",
                ],
            );
            let Some(reported_digest) =
                reported_digest_raw.as_deref().and_then(strip_sha256_prefix)
            else {
                round.round_state = "failed".to_string();
                round.selection_reason =
                    "training_artifact_invalid_digest: training result missing valid 64-hex artifactDigest"
                        .to_string();
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            };

            let reported_artifact_id = extract_string_any(
                train_result,
                &[
                    "modelArtifactId",
                    "model_artifact_id",
                    "artifactId",
                    "artifact_id",
                ],
            );
            let reported_artifact_uri = extract_string_any(
                train_result,
                &["artifactUri", "artifact_uri", "weightsUri", "weights_uri"],
            );
            let reported_model_version =
                extract_string_any(train_result, &["modelVersion", "model_version"])
                    .unwrap_or_else(|| target_version.clone());

            // Register ModelArtifact if training service returned URI + digest without pre-registering.
            let registered_or_id = if let Some(existing_id) = reported_artifact_id {
                existing_id
            } else if let Some(uri) = reported_artifact_uri {
                let reg = client
                    .register_model_artifact(&FoundryRegisterModelArtifactInput {
                        artifact_digest: reported_digest.clone(),
                        model_name: model_name.clone(),
                        model_version: reported_model_version.clone(),
                        artifact_kind: artifact_kind.clone(),
                        artifact_uri: uri,
                        training_run_id: round.training_run_id.clone(),
                        eval_summary: train_result
                            .get("metrics")
                            .and_then(Value::as_object)
                            .cloned(),
                        metadata: Some({
                            let mut m = Map::new();
                            m.insert("evolveJobId".to_string(), json!(job.id.to_string()));
                            m.insert("roundNumber".to_string(), json!(round_number));
                            m
                        }),
                    })
                    .await?;
                reg.id
            } else {
                round.round_state = "failed".to_string();
                round.selection_reason =
                    "training_artifact_missing: training result returned neither modelArtifactId nor artifactUri"
                        .to_string();
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            };

            // Independent readback of ModelArtifact from Foundry: verify immutable 64-hex digest
            // in constant time and verify trainingRunId lineage!
            let readback_artifact = client
                .get_model_artifact(&FoundryGetModelArtifactInput {
                    artifact_id: Some(registered_or_id.clone()),
                    artifact_digest: None,
                    model_name: None,
                    model_version: None,
                })
                .await?;
            let readback_digest = readback_artifact
                .artifact_digest
                .trim()
                .to_ascii_lowercase();
            if !is_valid_sha256_hex_lower(&readback_digest)
                || !constant_time_digest_eq(&readback_digest, &reported_digest)
            {
                round.round_state = "failed".to_string();
                round.selection_reason = format!(
                    "model_artifact_digest_mismatch: Foundry readback digest '{}' does not match training digest '{}'",
                    readback_artifact.artifact_digest, reported_digest
                );
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            }
            if round.training_run_id.is_some()
                && readback_artifact.training_run_id != round.training_run_id
            {
                round.round_state = "failed".to_string();
                round.selection_reason = format!(
                    "model_artifact_lineage_mismatch: ModelArtifact '{}' trainingRunId '{:?}' does not match expected '{:?}'",
                    readback_artifact.id, readback_artifact.training_run_id, round.training_run_id
                );
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            }
            if readback_artifact.artifact_uri.trim().is_empty() {
                round.round_state = "failed".to_string();
                round.selection_reason =
                    "model_artifact_missing_uri: Foundry ModelArtifact has empty artifactUri"
                        .to_string();
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            }

            round.model_artifact_id = Some(readback_artifact.id);
            round.model_artifact_digest = Some(readback_digest.clone());
            round.candidate_digest = Some(format!("sha256:{readback_digest}"));
            round.round_state = "artifact_verified".to_string();
            round.selection_reason = "artifact_verified".to_string();
            round = state.update_evolve_job_round(round).await?;
        }

        // Phase: artifact_verified -> holdout_evaluating -> completed
        if matches!(
            round.round_state.as_str(),
            "artifact_verified" | "holdout_evaluating"
        ) {
            // Re-check cancellation and budgets before launching holdout eval.
            job = state.get_evolve_job(job.id).await?;
            if job.status == "cancelled" {
                round.round_state = "aborted".to_string();
                round.selection_reason = "cancelled before holdout evaluation".to_string();
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                return load_compute_job_detail(state, job).await;
            }
            if let Some(reason) = check_compute_job_budgets(&job) {
                round.round_state = "aborted".to_string();
                round.selection_reason = reason.clone();
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                budget_stop_reason = Some(reason);
                break;
            }

            let verified_artifact_id = round.model_artifact_id.clone().ok_or_else(|| {
                AppError::internal("artifact_verified round missing model_artifact_id")
            })?;
            let verified_digest = round.model_artifact_digest.clone().ok_or_else(|| {
                AppError::internal("artifact_verified round missing model_artifact_digest")
            })?;

            let holdout_invocation = if let Some(existing_holdout_id) = round.holdout_invocation_id
            {
                poll_and_reconcile_compute_invocation(
                    &client,
                    state,
                    job.id,
                    existing_holdout_id,
                    None,
                    poll_interval_ms,
                    max_polls,
                )
                .await?
            } else {
                let holdout_idem_key = validate_safe_idempotency_key(
                    &format!("evolve:{}:r{}:holdout", job.id, round_number),
                    "holdout_idempotency_key",
                )?;
                let mut holdout_input = holdout_cfg.extra_eval_input.clone();
                holdout_input.insert("op".to_string(), json!("evaluate_holdout"));
                holdout_input.insert("evolveJobId".to_string(), json!(job.id.to_string()));
                holdout_input.insert("roundNumber".to_string(), json!(round_number));
                if let Some(ref tr_id) = round.training_run_id {
                    holdout_input.insert("trainingRunId".to_string(), json!(tr_id));
                }
                holdout_input.insert("modelArtifactId".to_string(), json!(verified_artifact_id));
                holdout_input.insert("modelArtifactDigest".to_string(), json!(verified_digest));
                holdout_input.insert(
                    "holdoutSnapshotDigest".to_string(),
                    json!(holdout_cfg.holdout_snapshot_digest),
                );
                if let Some(ref split_name) = holdout_cfg.holdout_split_name {
                    holdout_input.insert("holdoutSplitName".to_string(), json!(split_name));
                }
                holdout_input.insert(
                    "primaryMetric".to_string(),
                    json!(holdout_cfg.primary_metric),
                );
                holdout_input.insert("minSamples".to_string(), json!(holdout_cfg.min_samples));

                round.round_state = "holdout_evaluating".to_string();
                round = state.update_evolve_job_round(round).await?;

                let submitted = client
                    .invoke_compute_endpoint(&FoundryInvokeComputeEndpointInput {
                        endpoint_id: Some(holdout_endpoint.id),
                        name: None,
                        version: None,
                        function_name: None,
                        input: holdout_input,
                        idempotency_key: Some(holdout_idem_key),
                    })
                    .await?;
                let inv_id = submitted.resolved_invocation_id().ok_or_else(|| {
                    AppError::bad_gateway(
                        "Foundry holdout invoke_compute_endpoint did not return invocationId",
                    )
                })?;
                round.holdout_invocation_id = Some(inv_id);
                round = state.update_evolve_job_round(round).await?;

                if matches!(submitted.status.as_str(), "succeeded" | "failed") {
                    submitted
                } else {
                    poll_and_reconcile_compute_invocation(
                        &client,
                        state,
                        job.id,
                        inv_id,
                        None,
                        poll_interval_ms,
                        max_polls,
                    )
                    .await?
                }
            };

            if holdout_invocation.status != "succeeded" {
                let err_msg = holdout_invocation.error.unwrap_or_else(|| {
                    format!(
                        "holdout invocation settled with status '{}'",
                        holdout_invocation.status
                    )
                });
                round.round_state = "failed".to_string();
                round.selection_reason = format!("holdout evaluation failed: {err_msg}");
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                rounds_executed_this_run += 1;
                continue;
            }

            // Re-check cancellation right after holdout returns before updating costs or completing round.
            job = state.get_evolve_job(job.id).await?;
            if job.status == "cancelled" {
                round.round_state = "aborted".to_string();
                round.selection_reason = "cancelled during holdout evaluation".to_string();
                round.completed_at = Some(Utc::now());
                state.update_evolve_job_round(round).await?;
                return load_compute_job_detail(state, job).await;
            }

            let holdout_metrics = match parse_holdout_metrics_from_invocation(
                &holdout_invocation,
                &holdout_cfg,
                &constraints,
                Some(&verified_digest),
            ) {
                Ok(metrics) => metrics,
                Err(reason) => {
                    round.round_state = "failed".to_string();
                    round.selection_reason = reason;
                    round.completed_at = Some(Utc::now());
                    state.update_evolve_job_round(round).await?;
                    rounds_executed_this_run += 1;
                    continue;
                }
            };

            let holdout_cost_accounted = round
                .mutation_summary_json
                .get("holdout_cost_accounted")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !holdout_cost_accounted {
                round.compute_cost_usd += holdout_metrics.eval_cost_usd;
                if let Some(obj) = round.mutation_summary_json.as_object_mut() {
                    obj.insert("holdout_cost_accounted".to_string(), json!(true));
                }
                round = state.update_evolve_job_round(round).await?;
            }
            let recomputed_cost = recompute_total_compute_cost_usd(state, &job).await?;
            if recomputed_cost > job.compute_cost_used_usd + FLOAT_EPS {
                job.compute_cost_used_usd = recomputed_cost;
                job.updated_at = Utc::now();
                job = match update_running_job_or_cancelled(state, job).await? {
                    Ok(updated) => updated,
                    Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
                };
            }

            let (constraints_passed, violations) = evaluate_compute_constraints(
                &holdout_metrics,
                baseline_metrics.as_ref(),
                &constraints,
                &holdout_cfg,
            );
            let objective_delta = compute_ml_objective_delta(
                objective,
                &holdout_metrics,
                baseline_metrics.as_ref(),
                holdout_cfg.higher_is_better,
            );

            let metrics_val = serde_json::to_value(&holdout_metrics)?;
            round.holdout_metrics_json = Some(metrics_val.clone());
            round.aggregate_metrics_json = metrics_val;
            round.constraints_passed = constraints_passed;
            round.constraint_violations_json = json!(violations);
            round.objective_delta_vs_baseline = Some(objective_delta);
            round.selection_reason = if constraints_passed {
                format!(
                    "holdout passed ({}={:.6}, delta={:.6}, safety={:.4}, latency_ms={:.2}, cost_usd={:.6})",
                    holdout_metrics.primary_metric_name,
                    holdout_metrics.primary_metric_value,
                    objective_delta,
                    holdout_metrics.safety_score,
                    holdout_metrics.latency_ms,
                    holdout_metrics.inference_cost_usd,
                )
            } else {
                format!("constraints rejected: {}", violations.join("; "))
            };
            round.round_state = "completed".to_string();
            round.completed_at = Some(Utc::now());
            state.update_evolve_job_round(round).await?;
            rounds_executed_this_run += 1;
        }
    }

    // Step 3: Re-check cancellation BEFORE staging any Foundry CandidateBundle or terminal status!
    job = state.get_evolve_job(job.id).await?;
    if job.status == "cancelled" {
        return load_compute_job_detail(state, job).await;
    }

    // Select winning candidate & stage Foundry CandidateBundle + agent_eval attestation.
    let all_rounds = state.list_evolve_job_rounds(job.id).await?;
    let mut ranked: Vec<(EvolveJobRound, ComputeHoldoutMetrics, f64)> = all_rounds
        .iter()
        .filter(|r| {
            r.round_state == "completed"
                && r.constraints_passed
                && r.model_artifact_id.is_some()
                && r.model_artifact_digest.is_some()
        })
        .filter_map(|r| {
            let metrics = r
                .holdout_metrics_json
                .as_ref()
                .and_then(|v| serde_json::from_value::<ComputeHoldoutMetrics>(v.clone()).ok())?;
            let delta = r.objective_delta_vs_baseline?;
            // Must improve over baseline when baseline exists; for cold-start any constraint-passing round qualifies.
            if baseline_metrics.is_some() && delta <= FLOAT_EPS {
                return None;
            }
            Some((r.clone(), metrics, delta))
        })
        .collect();

    ranked.sort_by(|(ra, ma, da), (rb, mb, db)| {
        db.partial_cmp(da)
            .unwrap_or(Ordering::Equal)
            .then_with(|| {
                if holdout_cfg.higher_is_better {
                    mb.primary_metric_value
                        .partial_cmp(&ma.primary_metric_value)
                        .unwrap_or(Ordering::Equal)
                } else {
                    ma.primary_metric_value
                        .partial_cmp(&mb.primary_metric_value)
                        .unwrap_or(Ordering::Equal)
                }
            })
            .then_with(|| {
                ma.inference_cost_usd
                    .partial_cmp(&mb.inference_cost_usd)
                    .unwrap_or(Ordering::Equal)
            })
            .then_with(|| ra.round_number.cmp(&rb.round_number))
    });

    let now = Utc::now();
    if let Some((mut winning_round, winning_metrics, winning_delta)) = ranked.into_iter().next() {
        let winning_model_id = winning_round
            .model_artifact_id
            .clone()
            .ok_or_else(|| AppError::internal("winning compute round missing model_artifact_id"))?;
        let winning_model_digest =
            winning_round.model_artifact_digest.clone().ok_or_else(|| {
                AppError::internal("winning compute round missing model_artifact_digest")
            })?;
        let winning_training_run_id = winning_round
            .training_run_id
            .clone()
            .ok_or_else(|| AppError::internal("winning compute round missing training_run_id"))?;

        let winning_artifact = client
            .get_model_artifact(&FoundryGetModelArtifactInput {
                artifact_id: Some(winning_model_id.clone()),
                artifact_digest: None,
                model_name: None,
                model_version: None,
            })
            .await?;
        let normalized_winner_digest = winning_artifact.artifact_digest.trim().to_ascii_lowercase();
        if !constant_time_digest_eq(&normalized_winner_digest, &winning_model_digest) {
            return Err(AppError::conflict(
                "winning_model_artifact_digest_mismatch: Foundry ModelArtifact digest changed before staging CandidateBundle",
            ));
        }

        let bundle_digest = if let Some(existing_bundle) =
            job.winning_candidate_bundle_digest.clone()
        {
            existing_bundle
        } else {
            // Re-check cancellation right before creating external CandidateBundle in Foundry.
            job = state.get_evolve_job(job.id).await?;
            if job.status == "cancelled" {
                return load_compute_job_detail(state, job).await;
            }
            let model_rid = foundry_model_artifact_rid(&winning_model_digest)
                .ok_or_else(|| AppError::internal("failed to build Foundry model-artifact RID"))?;
            let endpoint_rid = foundry_compute_endpoint_rid(inference_endpoint.id);
            let endpoint_config_digest = inference_endpoint
                .config_digest
                .as_deref()
                .and_then(strip_sha256_prefix)
                .unwrap_or_else(|| {
                    compute_sha256_hex_for_json(&json!({
                        "endpoint_id": inference_endpoint.id,
                        "name": inference_endpoint.name,
                        "version": inference_endpoint.version,
                    }))
                });

            let mut external_artifacts = BTreeMap::new();
            external_artifacts.insert(
                "model_artifact".to_string(),
                FoundryExternalArtifactRefInput {
                    rid: model_rid.clone(),
                    kind: "model_artifact".to_string(),
                    version: winning_artifact.model_version.clone(),
                    digest: winning_model_digest.clone(),
                    model_artifact_digest: Some(winning_model_digest.clone()),
                    model_name: Some(winning_artifact.model_name.clone()),
                    model_version: Some(winning_artifact.model_version.clone()),
                },
            );
            external_artifacts.insert(
                "inference_endpoint".to_string(),
                FoundryExternalArtifactRefInput {
                    rid: endpoint_rid.clone(),
                    kind: "compute_endpoint".to_string(),
                    version: inference_endpoint.version.clone(),
                    digest: endpoint_config_digest,
                    model_artifact_digest: None,
                    model_name: None,
                    model_version: None,
                },
            );

            let artifact_refs = vec![FoundryBundleArtifactRefInput {
                kind: "model_artifact".to_string(),
                rid: Some(model_rid),
                name: Some(winning_artifact.model_name.clone()),
                version: Some(winning_artifact.model_version.clone()),
                digest: Some(winning_model_digest.clone()),
                model_artifact_digest: Some(winning_model_digest.clone()),
                model_name: Some(winning_artifact.model_name.clone()),
                model_version: Some(winning_artifact.model_version.clone()),
                endpoint_id: Some(inference_endpoint.id),
                endpoint_name: Some(inference_endpoint.name.clone()),
                endpoint_version: Some(inference_endpoint.version.clone()),
                training_run_id: Some(winning_training_run_id.clone()),
                artifact_uri: Some(winning_artifact.artifact_uri.clone()),
            }];

            let bundle = client
                .create_candidate_bundle(&FoundryCreateCandidateBundleInput {
                    name: format!(
                        "evolve-{}-r{}",
                        &job.id.simple().to_string()[..12],
                        winning_round.round_number
                    ),
                    base_bundle_digest: None,
                    ontology_release: ontology_release.clone(),
                    projection_fingerprint: None,
                    external_artifacts,
                    artifact_refs: Some(artifact_refs),
                })
                .await?;
            let normalized_bundle_digest = strip_sha256_prefix(&bundle.bundle_digest)
                .ok_or_else(|| {
                    AppError::bad_gateway(
                        "MDN Foundry ontology_create_candidate_bundle returned invalid 64-hex bundleDigest",
                    )
                })?;

            // Record holdout attestation on Foundry CandidateBundle (evaluatorKind: "agent_eval").
            let eval_suite_digest = compute_sha256_hex_for_json(&holdout_val);
            let mut summary = Map::new();
            summary.insert("evolveJobId".to_string(), json!(job.id.to_string()));
            summary.insert(
                "evolveJobRid".to_string(),
                json!(agents_evolve_job_rid(job.id)),
            );
            summary.insert("targetKind".to_string(), json!(target_kind.as_str()));
            summary.insert("roundNumber".to_string(), json!(winning_round.round_number));
            summary.insert("trainingRunId".to_string(), json!(winning_training_run_id));
            summary.insert("modelArtifactId".to_string(), json!(winning_model_id));
            summary.insert(
                "modelArtifactDigest".to_string(),
                json!(winning_model_digest),
            );
            summary.insert("objective".to_string(), json!(objective.as_str()));
            summary.insert("objectiveDeltaVsBaseline".to_string(), json!(winning_delta));
            summary.insert(
                "holdoutMetrics".to_string(),
                serde_json::to_value(&winning_metrics)?,
            );

            let eval_rec = client
                .record_bundle_evaluation(&FoundryRecordBundleEvaluationInput {
                    bundle_digest: normalized_bundle_digest.clone(),
                    policy: bundle_policy.clone(),
                    evaluator_kind: FOUNDRY_EVALUATOR_KIND_AGENT_EVAL.to_string(),
                    eval_suite_digest: Some(eval_suite_digest),
                    passed: true,
                    checks: vec![
                        FoundryBundleEvaluationCheckInput {
                            name: "holdout_primary_metric".to_string(),
                            passed: true,
                            detail: Some(format!(
                                "{}={:.6} (delta={:.6}, samples={})",
                                winning_metrics.primary_metric_name,
                                winning_metrics.primary_metric_value,
                                winning_delta,
                                winning_metrics.sample_count
                            )),
                        },
                        FoundryBundleEvaluationCheckInput {
                            name: "holdout_constraints_and_safety".to_string(),
                            passed: true,
                            detail: Some(format!(
                                "safety_score={:.4}, latency_ms={:.2}, inference_cost_usd={:.6}",
                                winning_metrics.safety_score,
                                winning_metrics.latency_ms,
                                winning_metrics.inference_cost_usd
                            )),
                        },
                        FoundryBundleEvaluationCheckInput {
                            name: "immutable_model_artifact_digest".to_string(),
                            passed: true,
                            detail: Some(format!(
                                "verified artifactDigest={winning_model_digest} for trainingRunId={winning_training_run_id}"
                            )),
                        },
                        FoundryBundleEvaluationCheckInput {
                            name: "holdout_training_split_isolation".to_string(),
                            passed: true,
                            detail: Some(format!(
                                "holdoutSnapshotDigest={}",
                                holdout_cfg.holdout_snapshot_digest
                            )),
                        },
                    ],
                    summary: Some(summary),
                    expires_at: None,
                })
                .await?;
            if eval_rec.policy != bundle_policy || !eval_rec.passed {
                return Err(AppError::bad_gateway(format!(
                    "MDN Foundry ontology_record_bundle_evaluation returned unexpected attestation (policy='{}', passed={})",
                    eval_rec.policy, eval_rec.passed
                )));
            }

            normalized_bundle_digest
        };

        // Guard terminal completed_winner update against concurrent cancellation!
        job.status = "completed_winner".to_string();
        job.winning_training_run_id = Some(winning_training_run_id.clone());
        job.winning_model_artifact_id = Some(winning_model_id.clone());
        job.winning_model_digest = Some(winning_model_digest.clone());
        job.winning_candidate_bundle_digest = Some(bundle_digest.clone());
        job.winning_candidate_digest = Some(format!("sha256:{winning_model_digest}"));
        job.stop_reason = Some(
            budget_stop_reason
                .map(|r| format!("winner staged before {r}"))
                .unwrap_or_else(|| {
                    format!(
                        "winner staged in round {} (CandidateBundle {bundle_digest}); requires four-eyes approval before promotion",
                        winning_round.round_number
                    )
                }),
        );
        job.completed_at = Some(now);
        job.updated_at = now;
        job = match update_running_job_or_cancelled(state, job).await? {
            Ok(updated) => updated,
            Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
        };

        winning_round.candidate_bundle_digest = Some(bundle_digest.clone());
        let winning_reason = format!(
            "selected winner (staged CandidateBundle {bundle_digest}, live inference endpoint untouched): {}",
            winning_round.selection_reason
        );
        state.update_evolve_job_round(winning_round.clone()).await?;
        state
            .set_evolve_job_best_round(
                job.id,
                Some(winning_round.id),
                Some((winning_round.id, winning_reason)),
            )
            .await?;

        state
            .append_audit_log(new_audit_log(
                None,
                "user",
                None,
                "eval.compute_evolve_job_completed_winner",
                "evolve_job",
                Some(job.id),
                json!({
                    "subject": actor_subject,
                    "target_kind": target_kind.as_str(),
                    "winning_round": winning_round.round_number,
                    "winning_training_run_id": winning_training_run_id,
                    "winning_model_artifact_id": winning_model_id,
                    "winning_model_digest": winning_model_digest,
                    "winning_candidate_bundle_digest": bundle_digest,
                    "compute_cost_used_usd": job.compute_cost_used_usd,
                }),
            ))
            .await?;
    } else {
        job.status = if budget_stop_reason.is_some() {
            "budget_exhausted".to_string()
        } else {
            "completed_no_better_candidate".to_string()
        };
        job.stop_reason = Some(budget_stop_reason.unwrap_or_else(|| {
            "no candidate model passed holdout constraints and beat baseline".to_string()
        }));
        job.completed_at = Some(now);
        job.updated_at = now;
        job = match update_running_job_or_cancelled(state, job).await? {
            Ok(updated) => updated,
            Err(cancelled) => return load_compute_job_detail(state, cancelled).await,
        };
    }

    load_compute_job_detail(state, job).await
}

// =============================================================================
// Governed Compute Release Request, Four-Eyes Approval, Apollo Delivery,
// Verified Reload, Atomic Binding Switch, and Fail-Closed Compensating Rollback
// =============================================================================

pub(crate) async fn request_evolve_compute_release(
    state: &AppState,
    job_id: Uuid,
    input: RequestEvolveComputeRelease,
    requested_by: String,
) -> Result<EvolveComputeRelease, AppError> {
    let job = state.get_evolve_job(job_id).await?;
    let target_kind = EvolveTargetKind::parse(&job.target_kind)?;
    if !target_kind.is_compute() {
        return Err(AppError::bad_request(
            "request-compute-release is only valid for compute_ml and compute_optimizer evolve jobs",
        ));
    }
    if job.status != "completed_winner" {
        return Err(AppError::conflict(format!(
            "cannot request compute release for evolve job in status '{}'; expected 'completed_winner'",
            job.status
        )));
    }
    if input.delivery_mode == Some(EvolveDeliveryMode::BehaviorConfigOnly) {
        return Err(AppError::conflict(
            "artifact_backed_delivery_required: compute releases cannot downgrade to behavior_config_only",
        ));
    }
    if let Some(existing_release_id) = job.compute_release_id
        && let Ok(existing_release) = state.get_evolve_compute_release(existing_release_id).await
        && matches!(
            existing_release.status.as_str(),
            "pending_approval" | "promotion_in_progress" | "promoted"
        )
    {
        return Err(AppError::conflict(format!(
            "evolve job already has an active compute release '{}' in status '{}'",
            existing_release.id, existing_release.status
        )));
    }

    let foundry_mcp_server_id = job
        .foundry_mcp_server_id
        .ok_or_else(|| AppError::internal("compute evolve job missing foundry_mcp_server_id"))?;
    let inference_endpoint_id = job.inference_compute_endpoint_id.ok_or_else(|| {
        AppError::internal("compute evolve job missing inference_compute_endpoint_id")
    })?;
    let training_run_id = job.winning_training_run_id.clone().ok_or_else(|| {
        AppError::conflict("compute evolve job is missing winning_training_run_id")
    })?;
    let model_artifact_id = job.winning_model_artifact_id.clone().ok_or_else(|| {
        AppError::conflict("compute evolve job is missing winning_model_artifact_id")
    })?;
    let model_artifact_digest = job
        .winning_model_digest
        .as_deref()
        .and_then(strip_sha256_prefix)
        .ok_or_else(|| {
            AppError::conflict("compute evolve job is missing valid 64-hex winning_model_digest")
        })?;
    let candidate_bundle_digest = job
        .winning_candidate_bundle_digest
        .as_deref()
        .and_then(strip_sha256_prefix)
        .ok_or_else(|| {
            AppError::conflict(
                "compute evolve job is missing valid 64-hex winning_candidate_bundle_digest",
            )
        })?;

    if let Some(ref expected_model) = input.expected_model_digest
        && !constant_time_candidate_digest_eq(expected_model, &model_artifact_digest)
    {
        return Err(AppError::conflict(
            "evolve_candidate_digest_mismatch: expected_model_digest does not match job winning_model_digest",
        ));
    }
    if let Some(ref expected_bundle) = input.expected_bundle_digest
        && !constant_time_candidate_digest_eq(expected_bundle, &candidate_bundle_digest)
    {
        return Err(AppError::conflict(
            "evolve_candidate_digest_mismatch: expected_bundle_digest does not match job winning_candidate_bundle_digest",
        ));
    }

    let server = state.get_mcp_server_by_id(foundry_mcp_server_id).await?;
    verify_job_mcp_server_team(&job, &server)?;

    let approver_subject = optional_trimmed(input.approver_subject.as_deref());
    if approver_subject.as_deref() == Some(requested_by.as_str()) {
        return Err(AppError::forbidden(
            "compute release requester cannot designate themselves as approver_subject",
        ));
    }

    let environment = validate_foundry_bounded_text(&input.environment, "environment", 64)?;
    let exec_cfg = parse_and_validate_compute_execution_config(
        &job.execution_config_json,
        target_kind,
        &job.allowed_mutation_fields,
    )?;
    let bundle_policy = match optional_trimmed(input.bundle_policy.as_deref()) {
        Some(raw) => validate_foundry_policy_name(&raw)?,
        None => exec_cfg
            .bundle_policy
            .unwrap_or_else(|| DEFAULT_BUNDLE_POLICY.to_string()),
    };

    // Resolve and validate Apollo artifact_backed policy + 64-hex archive_digest + strict 6-key evolve_provenance.
    let mut normalized_apollo = match input.apollo.as_ref() {
        Some(apollo_input) => {
            if let Some(ref scope) = apollo_input.rollout_scope
                && matches!(
                    scope.trim().to_ascii_lowercase().as_str(),
                    "behavior_only" | "behavior" | "agent_behavior_only" | "prompt_only"
                )
            {
                return Err(AppError::bad_request(
                    "conflicting_delivery_mode: compute release requires artifact_backed runtime rollout and forbids behavior_only rollout_scope",
                ));
            }
            if apollo_input.require_runtime_rollout == Some(false) {
                return Err(AppError::bad_request(
                    "conflicting_delivery_mode: compute release forbids require_runtime_rollout=false",
                ));
            }
            normalize_apollo_release_policy(apollo_input)?
        }
        None => json!({}),
    };

    let input_archive_digest = input
        .artifact_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|raw| {
            strip_sha256_prefix(raw).ok_or_else(|| {
                AppError::bad_request(format!(
                    "artifact_digest '{raw}' must be a valid 64-hex SHA-256 digest"
                ))
            })
        })
        .transpose()?;
    let apollo_archive_digest_opt = normalized_apollo
        .get("archive_digest")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    let apollo_archive_digest = match (input_archive_digest, apollo_archive_digest_opt) {
        (Some(lhs), Some(rhs)) if !constant_time_digest_eq(&lhs, &rhs) => {
            return Err(AppError::conflict(
                "artifact_digest_mismatch: artifact_digest conflicts with apollo.archive_digest",
            ));
        }
        (Some(digest), _) | (None, Some(digest)) => digest,
        (None, None) => {
            return Err(AppError::bad_request(
                "missing_apollo_archive_digest: artifact_backed compute release requires a 64-hex artifact_digest or apollo.archive_digest",
            ));
        }
    };

    // Determine winning round's holdout invocation id for strict 6-key ApolloEvolveProvenance.
    let rounds = state.list_evolve_job_rounds(job.id).await?;
    let winning_holdout_inv_id = rounds
        .iter()
        .find(|r| r.selected_as_best)
        .and_then(|r| r.holdout_invocation_id)
        .map(|u| u.to_string());

    let expected_provenance = ApolloEvolveProvenance {
        candidate_digest: model_artifact_digest.clone(),
        proposal_id: job.id.to_string(),
        eval_run_id: training_run_id.clone(),
        holdout_eval_run_id: winning_holdout_inv_id,
        agent_version_id: None,
        delivery_mode: EvolveDeliveryMode::ArtifactBacked.as_str().to_string(),
    }
    .validate_and_normalize()?;

    if let Some(caller_prov_val) = normalized_apollo
        .get("evolve_provenance")
        .filter(|v| !v.is_null())
    {
        let caller_prov = serde_json::from_value::<ApolloEvolveProvenance>(caller_prov_val.clone())
            .map_err(|error| AppError::bad_request(format!("invalid_evolve_provenance: {error}")))?
            .validate_and_normalize()?;
        if !constant_time_digest_eq(
            &caller_prov.candidate_digest,
            &expected_provenance.candidate_digest,
        ) || caller_prov.proposal_id != expected_provenance.proposal_id
            || caller_prov.eval_run_id != expected_provenance.eval_run_id
            || caller_prov.delivery_mode != expected_provenance.delivery_mode
        {
            return Err(AppError::conflict(
                "evolve_provenance_mismatch: supplied apollo.evolve_provenance conflicts with verified compute winner identity",
            ));
        }
    }

    let apollo_obj = normalized_apollo
        .as_object_mut()
        .ok_or_else(|| AppError::internal("normalized apollo policy must be an object"))?;
    apollo_obj.insert("require_runtime_rollout".to_string(), json!(true));
    if !apollo_obj.contains_key("rollout_scope") {
        apollo_obj.insert("rollout_scope".to_string(), json!("runtime_artifact"));
    }
    apollo_obj.insert("archive_digest".to_string(), json!(apollo_archive_digest));
    apollo_obj.insert("candidate_digest".to_string(), json!(model_artifact_digest));
    apollo_obj.insert(
        "evolve_provenance".to_string(),
        serde_json::to_value(&expected_provenance)?,
    );

    let apollo_policy_json = json!({
        "apollo": Value::Object(apollo_obj.clone()),
        "delivery_mode": EvolveDeliveryMode::ArtifactBacked.as_str(),
        "auto_approve": false,
    });
    let evolve_provenance_json = serde_json::to_value(&expected_provenance)?;

    let now = Utc::now();
    let release = state
        .create_evolve_compute_release_atomic(
            EvolveComputeRelease {
                id: Uuid::new_v4(),
                tenant_id: state.current_tenant_id(),
                team_id: job.team_id.or(Some(server.team_id)),
                evolve_job_id: job.id,
                foundry_mcp_server_id,
                inference_compute_endpoint_id: inference_endpoint_id,
                training_run_id,
                model_artifact_id,
                model_artifact_digest,
                candidate_bundle_digest,
                bundle_policy,
                environment,
                delivery_mode: EvolveDeliveryMode::ArtifactBacked.as_str().to_string(),
                apollo_archive_digest,
                apollo_policy_json,
                evolve_provenance_json,
                status: "pending_approval".to_string(),
                previous_binding_json: None,
                active_binding_id: None,
                reload_receipt_json: None,
                promotion_readback_json: None,
                requested_by: requested_by.clone(),
                approver_subject,
                decision_by: None,
                decided_at: None,
                decision_reason: optional_trimmed(input.reason.as_deref()),
                promoted_by: None,
                promoted_at: None,
                created_at: now,
                updated_at: now,
            },
            now,
        )
        .await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_compute_release_requested",
            "evolve_compute_release",
            Some(release.id),
            json!({
                "subject": requested_by,
                "evolve_job_id": release.evolve_job_id,
                "inference_compute_endpoint_id": release.inference_compute_endpoint_id,
                "model_artifact_id": release.model_artifact_id,
                "model_artifact_digest": release.model_artifact_digest,
                "candidate_bundle_digest": release.candidate_bundle_digest,
                "apollo_archive_digest": release.apollo_archive_digest,
                "environment": release.environment,
                "delivery_mode": release.delivery_mode,
                "approver_subject": release.approver_subject,
                "status": release.status,
            }),
        ))
        .await?;

    Ok(release)
}

async fn verify_endpoint_active_binding_and_probe(
    client: &dyn FoundryComputeMlClient,
    endpoint: &FoundryComputeEndpoint,
    expected_binding_id: Option<&str>,
    expected_model_digest: &str,
) -> Result<Value, String> {
    let active_bindings = client
        .list_endpoint_model_bindings(&FoundryListEndpointModelBindingsInput {
            endpoint_id: Some(endpoint.id),
            binding_status: Some("active".to_string()),
            limit: Some(20),
            ..Default::default()
        })
        .await
        .map_err(|e| {
            format!(
                "failed reading active endpoint model bindings: {}",
                e.message
            )
        })?;

    let active = active_bindings
        .into_iter()
        .find(|b| {
            b.binding_status.eq_ignore_ascii_case("active")
                && expected_binding_id.is_none_or(|id| b.id == id)
        })
        .ok_or_else(|| {
            format!(
                "no active EndpointModelBinding found for endpoint '{}' (expected binding {:?})",
                endpoint.id, expected_binding_id
            )
        })?;

    let active_digest = active.artifact_digest.trim().to_ascii_lowercase();
    if !constant_time_digest_eq(&active_digest, expected_model_digest) {
        return Err(format!(
            "active_binding_digest_mismatch: active binding '{}' reports '{}' != expected '{}'",
            active.id, active_digest, expected_model_digest
        ));
    }

    let mut probe_val = Value::Null;
    if endpoint.health_url.is_some() {
        let probe = client
            .probe_compute_endpoint(&FoundryProbeComputeEndpointInput {
                endpoint_id: Some(endpoint.id),
                ..Default::default()
            })
            .await
            .map_err(|e| format!("probe_compute_endpoint failed: {}", e.message))?;
        let reported_digest = probe
            .reported_artifact_digest
            .as_deref()
            .map(|d| d.trim().to_ascii_lowercase());
        let digest_ok = reported_digest
            .as_deref()
            .is_some_and(|d| constant_time_digest_eq(d, expected_model_digest));
        if !probe.reachable
            || !probe.healthy
            || !probe.digest_parity.eq_ignore_ascii_case("matched")
            || probe.digest_matched != Some(true)
            || !digest_ok
        {
            return Err(format!(
                "endpoint_probe_verification_failed: reachable={}, healthy={}, digestParity='{}', digestMatched={:?}, reportedDigest={:?}, expected='{}', error={:?}",
                probe.reachable,
                probe.healthy,
                probe.digest_parity,
                probe.digest_matched,
                reported_digest,
                expected_model_digest,
                probe.error
            ));
        }
        probe_val = serde_json::to_value(&probe).unwrap_or(Value::Null);
    }

    Ok(json!({
        "verified": true,
        "active_binding_id": active.id,
        "active_model_artifact_id": active.model_artifact_id,
        "active_model_digest": active_digest,
        "probe": probe_val,
    }))
}

async fn execute_compensating_rollback(
    client: &dyn FoundryComputeMlClient,
    endpoint: &FoundryComputeEndpoint,
    release_id: Uuid,
    disallowed_promoted_digest: &str,
    previous_binding: Option<&FoundryEndpointModelBinding>,
    verify_reload: bool,
    reload_idempotency_key: &str,
    reason: &str,
) -> (bool, Option<String>, Value) {
    let Some(prev) = previous_binding else {
        return (
            false,
            None,
            json!({
                "attempted": false,
                "status": "rollback_partial_manual_required",
                "reason": "no previous_binding_json snapshot available to automatically restore",
            }),
        );
    };
    let prev_digest = prev.artifact_digest.trim().to_ascii_lowercase();
    if !is_valid_sha256_hex_lower(&prev_digest) {
        return (
            false,
            None,
            json!({
                "attempted": false,
                "status": "rollback_partial_manual_required",
                "reason": "previous binding snapshot contains invalid 64-hex artifactDigest",
            }),
        );
    }
    let disallowed_digest = disallowed_promoted_digest.trim().to_ascii_lowercase();
    if !disallowed_digest.is_empty() && constant_time_digest_eq(&prev_digest, &disallowed_digest) {
        return (
            false,
            None,
            json!({
                "attempted": false,
                "status": "rollback_partial_manual_required",
                "reason": "target_model_artifact_digest must differ from promoted release model_artifact_digest",
            }),
        );
    }

    // Check active binding FIRST: if Foundry already rolled back the active binding to prev_digest
    // (for example, during rollback_partial_manual_required recovery after a serving worker restart),
    // real Foundry v0.20.0 rejects a second rollback_endpoint_model call with 409 already actively
    // bound. In that case, proceed directly to active-binding + health-probe readback verification.
    if let Ok(active_bindings) = client
        .list_endpoint_model_bindings(&FoundryListEndpointModelBindingsInput {
            endpoint_id: Some(endpoint.id),
            binding_status: Some("active".to_string()),
            limit: Some(10),
            ..Default::default()
        })
        .await
        && let Some(already_active) = active_bindings.into_iter().find(|b| {
            let norm = b.artifact_digest.trim().to_ascii_lowercase();
            constant_time_digest_eq(&norm, &prev_digest)
        })
    {
        return match verify_endpoint_active_binding_and_probe(
            client,
            endpoint,
            Some(&already_active.id),
            &prev_digest,
        )
        .await
        {
            Ok(readback) => (
                true,
                Some(already_active.id.clone()),
                json!({
                    "attempted": true,
                    "already_actively_bound": true,
                    "status": "rolled_back",
                    "target_artifact_digest": prev_digest,
                    "restored_binding_id": already_active.id,
                    "reload_receipt": already_active.reload_receipt,
                    "readback": readback,
                }),
            ),
            Err(readback_err) => (
                false,
                Some(already_active.id.clone()),
                json!({
                    "attempted": true,
                    "already_actively_bound": true,
                    "status": "rollback_partial_manual_required",
                    "target_artifact_digest": prev_digest,
                    "restored_binding_id": already_active.id,
                    "reload_receipt": already_active.reload_receipt,
                    "readback_error": readback_err,
                }),
            ),
        };
    }

    let rollback_result = client
        .rollback_endpoint_model(&FoundryRollbackEndpointModelInput {
            endpoint_id: Some(endpoint.id),
            target_artifact_digest: Some(prev_digest.clone()),
            verify_reload: Some(verify_reload),
            reload_idempotency_key: Some(reload_idempotency_key.to_string()),
            reason: Some(format!(
                "compensating rollback for release {release_id}: {reason}"
            )),
            ..Default::default()
        })
        .await;

    let transition = match rollback_result {
        Ok(t) => t,
        Err(error) => {
            return (
                false,
                None,
                json!({
                    "attempted": true,
                    "status": "rollback_partial_manual_required",
                    "target_artifact_digest": prev_digest,
                    "error": error.message,
                }),
            );
        }
    };

    let returned_digest = transition
        .binding
        .artifact_digest
        .trim()
        .to_ascii_lowercase();
    if !constant_time_digest_eq(&returned_digest, &prev_digest) {
        return (
            false,
            Some(transition.binding.id),
            json!({
                "attempted": true,
                "status": "rollback_partial_manual_required",
                "target_artifact_digest": prev_digest,
                "returned_digest": returned_digest,
                "error": "rollback_endpoint_model returned unexpected artifactDigest",
            }),
        );
    }

    match verify_endpoint_active_binding_and_probe(
        client,
        endpoint,
        Some(&transition.binding.id),
        &prev_digest,
    )
    .await
    {
        Ok(readback) => (
            true,
            Some(transition.binding.id.clone()),
            json!({
                "attempted": true,
                "status": "rolled_back",
                "target_artifact_digest": prev_digest,
                "restored_binding_id": transition.binding.id,
                "reload_receipt": transition.binding.reload_receipt,
                "readback": readback,
            }),
        ),
        Err(readback_err) => (
            false,
            Some(transition.binding.id.clone()),
            json!({
                "attempted": true,
                "status": "rollback_partial_manual_required",
                "target_artifact_digest": prev_digest,
                "restored_binding_id": transition.binding.id,
                "reload_receipt": transition.binding.reload_receipt,
                "readback_error": readback_err,
            }),
        ),
    }
}

async fn fail_compute_release_pre_flip(
    state: &AppState,
    mut rel: EvolveComputeRelease,
    decided_by: &str,
    stage: &str,
    error_msg: String,
    evidence: Value,
) -> Result<EvolveComputeRelease, AppError> {
    let failed_at = Utc::now();
    rel.status = "promotion_failed".to_string();
    rel.decision_reason = Some(error_msg.clone());
    rel.promotion_readback_json = Some(json!({
        "stage": stage,
        "status": "promotion_failed",
        "live_binding_untouched": true,
        "error": error_msg,
        "evidence": evidence,
        "checked_at": failed_at,
    }));
    rel.updated_at = failed_at;
    let saved = state.update_evolve_compute_release(rel).await?;
    let _ = state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_compute_release_promotion_failed",
            "evolve_compute_release",
            Some(saved.id),
            json!({
                "subject": decided_by,
                "stage": stage,
                "error": error_msg,
                "status": saved.status,
            }),
        ))
        .await;
    Ok(saved)
}

pub(crate) async fn approve_evolve_compute_release(
    state: &AppState,
    release_id: Uuid,
    input: DecideEvolveComputeReleaseRequest,
    decided_by: String,
) -> Result<EvolveComputeRelease, AppError> {
    let existing = state.get_evolve_compute_release(release_id).await?;
    crate::store_evolve_jobs::validate_compute_release_decision(&existing, &decided_by)?;
    let mut job = state.get_evolve_job(existing.evolve_job_id).await?;
    let server = state
        .get_mcp_server_by_id(existing.foundry_mcp_server_id)
        .await?;
    verify_job_mcp_server_team(&job, &server)?;
    validate_foundry_server_tools_allowed(&server, FOUNDRY_COMPUTE_ML_RELEASE_REQUIRED_TOOLS)?;

    // Verify Apollo release controller is configured BEFORE transitioning state!
    let lookup = |key: &str| std::env::var(key).ok();
    if !agent_release_controller_configured(&lookup) {
        return Err(AppError::bad_request(
            "artifact_backed compute release requires a configured Apollo release controller (MDN_AGENTS_APOLLO_HUB_URL)",
        ));
    }

    let now = Utc::now();
    let mut release = state
        .begin_evolve_compute_release_promotion(
            release_id,
            decided_by.clone(),
            optional_trimmed(input.reason.as_deref()),
            now,
        )
        .await?;

    let client = McpFoundryComputeMlClient::new(state.clone(), server.clone());

    // Step 1: Foundry Gate + Anti-TOCTOU ModelArtifact Verification.
    let endpoints = match client
        .list_compute_endpoints(&FoundryListComputeEndpointsInput {
            limit: Some(200),
            ..Default::default()
        })
        .await
    {
        Ok(eps) => eps,
        Err(error) => {
            let msg = format!("foundry list_compute_endpoints failed: {}", error.message);
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "preflight",
                msg.clone(),
                json!({}),
            )
            .await?;
            return Err(AppError::bad_gateway(msg));
        }
    };
    let inference_endpoint = match validate_endpoint_for_role(
        &endpoints,
        release.inference_compute_endpoint_id,
        "inference",
        &["ml_model", "optimizer"],
    ) {
        Ok(ep) => ep,
        Err(error) => {
            let msg = error.message.clone();
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "preflight_endpoint",
                msg,
                json!({}),
            )
            .await?;
            return Err(error);
        }
    };
    if inference_endpoint.health_url.is_some()
        && !client.tool_allowed(FOUNDRY_TOOL_PROBE_COMPUTE_ENDPOINT)
    {
        let msg = format!(
            "MCP server '{}' tool_allowlist must permit '{}' when inference endpoint configures healthUrl",
            server.name, FOUNDRY_TOOL_PROBE_COMPUTE_ENDPOINT
        );
        let _ = fail_compute_release_pre_flip(
            state,
            release,
            &decided_by,
            "preflight_allowlist",
            msg.clone(),
            json!({}),
        )
        .await?;
        return Err(AppError::forbidden(msg));
    }

    let gate = match client
        .evaluate_bundle_gate(&FoundryEvaluateBundleGateInput {
            bundle_digest: release.candidate_bundle_digest.clone(),
            required_policies: None,
        })
        .await
    {
        Ok(result) => result,
        Err(error) => {
            let msg = format!("foundry evaluate_bundle_gate failed: {}", error.message);
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "foundry_bundle_gate",
                msg.clone(),
                json!({}),
            )
            .await?;
            return Err(error);
        }
    };

    let gate_bundle_digest = strip_sha256_prefix(&gate.bundle_digest).unwrap_or_default();
    if !constant_time_digest_eq(&gate_bundle_digest, &release.candidate_bundle_digest) {
        let msg = format!(
            "foundry_bundle_digest_mismatch: gate returned '{}' != expected '{}'",
            gate.bundle_digest, release.candidate_bundle_digest
        );
        let _ = fail_compute_release_pre_flip(
            state,
            release,
            &decided_by,
            "foundry_bundle_gate",
            msg.clone(),
            serde_json::to_value(&gate).unwrap_or(Value::Null),
        )
        .await?;
        return Err(AppError::conflict(msg));
    }
    if !gate.passed {
        let msg = format!(
            "foundry_bundle_gate_failed: CandidateBundle '{}' did not pass required Foundry policies",
            release.candidate_bundle_digest
        );
        let _ = fail_compute_release_pre_flip(
            state,
            release,
            &decided_by,
            "foundry_bundle_gate",
            msg.clone(),
            serde_json::to_value(&gate).unwrap_or(Value::Null),
        )
        .await?;
        return Err(AppError::conflict(msg));
    }

    // Verify policy & four-eyes invariants on Foundry gate policies.
    let bundle_creator = gate
        .evolve_provenance
        .as_ref()
        .and_then(|p| p.get("created_by"))
        .and_then(Value::as_str);
    for policy_status in &gate.policies {
        if !matches!(
            policy_status.status.trim().to_ascii_lowercase().as_str(),
            "passed" | "not_applicable"
        ) {
            let msg = format!(
                "foundry_bundle_gate_policy_not_passed: policy '{}' has status '{}'",
                policy_status.policy, policy_status.status
            );
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "foundry_bundle_gate",
                msg.clone(),
                serde_json::to_value(&gate).unwrap_or(Value::Null),
            )
            .await?;
            return Err(AppError::conflict(msg));
        }
        if let Some(ref eval) = policy_status.evaluation
            && eval.evaluator_kind == "human_signoff"
            && let (Some(creator), Some(recorder)) = (bundle_creator, eval.recorded_by.as_deref())
            && creator == recorder
        {
            let msg = "foundry_bundle_four_eyes_violation: human_signoff recordedBy matches bundle creator".to_string();
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "foundry_bundle_gate",
                msg.clone(),
                serde_json::to_value(&gate).unwrap_or(Value::Null),
            )
            .await?;
            return Err(AppError::forbidden(msg));
        }
    }

    // Real Foundry v0.20.0 returns `{ passed: true, policies: [] }` when an ontology has no
    // global `set_bundle_policy` configured. Whenever `release.bundle_policy` was not already
    // verified as `passed` in the ontology-wide gate, run an explicit fail-closed second gate
    // check requiring `{ policy: release.bundle_policy, evaluatorKind: "agent_eval" }`.
    let release_policy_passed_in_global_gate = gate
        .policies
        .iter()
        .any(|p| p.policy == release.bundle_policy && p.status.eq_ignore_ascii_case("passed"));
    if !release_policy_passed_in_global_gate {
        let policy_gate = match client
            .evaluate_bundle_gate(&FoundryEvaluateBundleGateInput {
                bundle_digest: release.candidate_bundle_digest.clone(),
                required_policies: Some(vec![json!({
                    "policy": release.bundle_policy,
                    "evaluatorKind": FOUNDRY_EVALUATOR_KIND_AGENT_EVAL,
                })]),
            })
            .await
        {
            Ok(result) => result,
            Err(error) => {
                let bundle_policy_name = release.bundle_policy.clone();
                let msg = format!(
                    "foundry evaluate_bundle_gate for required policy '{}' failed: {}",
                    bundle_policy_name, error.message
                );
                let _ = fail_compute_release_pre_flip(
                    state,
                    release,
                    &decided_by,
                    "foundry_bundle_gate",
                    msg.clone(),
                    json!({ "bundle_policy": bundle_policy_name }),
                )
                .await?;
                return Err(error);
            }
        };
        let policy_gate_digest =
            strip_sha256_prefix(&policy_gate.bundle_digest).unwrap_or_default();
        if !constant_time_digest_eq(&policy_gate_digest, &release.candidate_bundle_digest) {
            let msg = format!(
                "foundry_bundle_digest_mismatch: policy gate returned '{}' != expected '{}'",
                policy_gate.bundle_digest, release.candidate_bundle_digest
            );
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "foundry_bundle_gate",
                msg.clone(),
                serde_json::to_value(&policy_gate).unwrap_or(Value::Null),
            )
            .await?;
            return Err(AppError::conflict(msg));
        }
        let policy_explicitly_passed = policy_gate.passed
            && policy_gate.policies.iter().any(|p| {
                p.policy == release.bundle_policy && p.status.eq_ignore_ascii_case("passed")
            })
            && policy_gate
                .policies
                .iter()
                .all(|p| p.status.eq_ignore_ascii_case("passed"));
        if !policy_explicitly_passed {
            let msg = format!(
                "foundry_bundle_gate_policy_failed: required bundle policy '{}' (agent_eval) did not pass Foundry gate",
                release.bundle_policy
            );
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "foundry_bundle_gate",
                msg.clone(),
                serde_json::to_value(&policy_gate).unwrap_or(Value::Null),
            )
            .await?;
            return Err(AppError::conflict(msg));
        }
    }

    if let Some(evals_arr) = gate
        .evolve_provenance
        .as_ref()
        .and_then(|p| p.get("evaluations"))
        .and_then(Value::as_array)
    {
        for eval in evals_arr {
            if eval.get("policy").and_then(Value::as_str) == Some(release.bundle_policy.as_str())
                && eval.get("passed").and_then(Value::as_bool) == Some(false)
            {
                let msg = format!(
                    "foundry_bundle_gate_policy_failed: evolve_provenance reports failed evaluation for policy '{}'",
                    release.bundle_policy
                );
                let _ = fail_compute_release_pre_flip(
                    state,
                    release,
                    &decided_by,
                    "foundry_bundle_gate",
                    msg.clone(),
                    serde_json::to_value(&gate).unwrap_or(Value::Null),
                )
                .await?;
                return Err(AppError::conflict(msg));
            }
            if eval.get("evaluatorKind").and_then(Value::as_str) == Some("human_signoff")
                && let (Some(creator), Some(recorder)) = (
                    bundle_creator,
                    eval.get("recordedBy").and_then(Value::as_str),
                )
                && creator == recorder
            {
                let msg = "foundry_bundle_four_eyes_violation: evolve_provenance human_signoff recordedBy matches bundle creator".to_string();
                let _ = fail_compute_release_pre_flip(
                    state,
                    release,
                    &decided_by,
                    "foundry_bundle_gate",
                    msg.clone(),
                    serde_json::to_value(&gate).unwrap_or(Value::Null),
                )
                .await?;
                return Err(AppError::forbidden(msg));
            }
        }
    }
    if let Some(digests_arr) = gate
        .evolve_provenance
        .as_ref()
        .and_then(|p| p.get("model_artifact_digests"))
        .and_then(Value::as_array)
        && !digests_arr.is_empty()
    {
        let matched = digests_arr
            .iter()
            .filter_map(Value::as_str)
            .any(|d| constant_time_candidate_digest_eq(d, &release.model_artifact_digest));
        if !matched {
            let msg = "foundry_bundle_model_digest_mismatch: CandidateBundle provenance does not attest release.model_artifact_digest".to_string();
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "foundry_bundle_gate",
                msg.clone(),
                serde_json::to_value(&gate).unwrap_or(Value::Null),
            )
            .await?;
            return Err(AppError::conflict(msg));
        }
    }

    // Optional cross-check via ontology_get_bundle_delivery_provenance when allowlisted.
    let mut bundle_provenance_val = Value::Null;
    if client.tool_allowed(FOUNDRY_TOOL_GET_BUNDLE_DELIVERY_PROVENANCE) {
        match client
            .get_bundle_delivery_provenance(&release.candidate_bundle_digest)
            .await
        {
            Ok(prov) => {
                if !constant_time_candidate_digest_eq(
                    &prov.bundle_digest,
                    &release.candidate_bundle_digest,
                ) {
                    let msg =
                        "foundry_bundle_delivery_provenance_mismatch: bundle_digest disagrees"
                            .to_string();
                    let _ = fail_compute_release_pre_flip(
                        state,
                        release,
                        &decided_by,
                        "foundry_bundle_provenance",
                        msg.clone(),
                        serde_json::to_value(&prov).unwrap_or(Value::Null),
                    )
                    .await?;
                    return Err(AppError::conflict(msg));
                }
                if let Some(digests_arr) = prov
                    .evolve_provenance
                    .get("model_artifact_digests")
                    .and_then(Value::as_array)
                    && !digests_arr.is_empty()
                    && !digests_arr.iter().filter_map(Value::as_str).any(|d| {
                        constant_time_candidate_digest_eq(d, &release.model_artifact_digest)
                    })
                {
                    let msg = "foundry_bundle_delivery_provenance_mismatch: model_artifact_digest not attested in bundle delivery provenance".to_string();
                    let _ = fail_compute_release_pre_flip(
                        state,
                        release,
                        &decided_by,
                        "foundry_bundle_provenance",
                        msg.clone(),
                        serde_json::to_value(&prov).unwrap_or(Value::Null),
                    )
                    .await?;
                    return Err(AppError::conflict(msg));
                }
                bundle_provenance_val = serde_json::to_value(&prov).unwrap_or(Value::Null);
            }
            Err(error) => {
                let msg = format!(
                    "foundry get_bundle_delivery_provenance failed: {}",
                    error.message
                );
                let _ = fail_compute_release_pre_flip(
                    state,
                    release,
                    &decided_by,
                    "foundry_bundle_provenance",
                    msg.clone(),
                    json!({}),
                )
                .await?;
                return Err(error);
            }
        }
    }

    // Independent anti-TOCTOU ModelArtifact digest & lineage re-verification.
    let verified_artifact = match client
        .get_model_artifact(&FoundryGetModelArtifactInput {
            artifact_id: Some(release.model_artifact_id.clone()),
            ..Default::default()
        })
        .await
    {
        Ok(art) => art,
        Err(error) => {
            let msg = format!("foundry get_model_artifact failed: {}", error.message);
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "model_artifact_verify",
                msg.clone(),
                json!({}),
            )
            .await?;
            return Err(error);
        }
    };
    let live_artifact_digest = verified_artifact
        .artifact_digest
        .trim()
        .to_ascii_lowercase();
    if !is_valid_sha256_hex_lower(&live_artifact_digest)
        || !constant_time_digest_eq(&live_artifact_digest, &release.model_artifact_digest)
    {
        let msg = format!(
            "model_artifact_digest_mismatch: Foundry ModelArtifact '{}' digest '{}' != release digest '{}'",
            verified_artifact.id, verified_artifact.artifact_digest, release.model_artifact_digest
        );
        let _ = fail_compute_release_pre_flip(
            state,
            release,
            &decided_by,
            "model_artifact_verify",
            msg.clone(),
            json!({}),
        )
        .await?;
        return Err(AppError::conflict(msg));
    }
    if verified_artifact.training_run_id.as_deref() != Some(release.training_run_id.as_str()) {
        let msg = format!(
            "model_artifact_lineage_mismatch: ModelArtifact '{}' trainingRunId '{:?}' != '{}'",
            verified_artifact.id, verified_artifact.training_run_id, release.training_run_id
        );
        let _ = fail_compute_release_pre_flip(
            state,
            release,
            &decided_by,
            "model_artifact_verify",
            msg.clone(),
            json!({}),
        )
        .await?;
        return Err(AppError::conflict(msg));
    }

    // Step 2: Apollo artifact_backed delivery + strict 6-key evolve_provenance + verify-convergence readback.
    let delivery_spec = match ApolloArtifactDeliverySpec::from_evolve_compute_release(&release) {
        Ok(spec) => spec,
        Err(error) => {
            let msg = error.message.clone();
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "apollo_spec",
                msg,
                json!({}),
            )
            .await?;
            return Err(error);
        }
    };
    let checked_at = Utc::now();
    let apollo_execution = match execute_apollo_artifact_delivery_controller(
        &lookup,
        &delivery_spec,
        checked_at,
    )
    .await
    {
        Ok(exec) => exec,
        Err(error) => {
            let msg = format!("apollo delivery controller failed: {}", error.message);
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "apollo_delivery",
                msg.clone(),
                json!({}),
            )
            .await?;
            return Err(error);
        }
    };
    let apollo_promoted =
        apollo_execution.get("status").and_then(Value::as_str) == Some("promoted");
    let apollo_identity_ok = apollo_execution
        .get("identity_verified")
        .and_then(Value::as_bool)
        == Some(true);
    if !apollo_promoted || !apollo_identity_ok {
        let msg = agent_release_controller_blocked_reason(&apollo_execution);
        let _ = fail_compute_release_pre_flip(
            state,
            release,
            &decided_by,
            "apollo_delivery",
            msg.clone(),
            apollo_execution.clone(),
        )
        .await?;
        return Err(AppError::conflict(msg));
    }
    let apollo_delivery_id = apollo_execution
        .get("deployment_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            format!(
                "apollo:{}:{}",
                release.environment,
                &release.apollo_archive_digest[..16]
            )
        });

    // Step 3: Snapshot current active binding BEFORE flipping live endpoint.
    let prior_bindings = match client
        .list_endpoint_model_bindings(&FoundryListEndpointModelBindingsInput {
            endpoint_id: Some(inference_endpoint.id),
            binding_status: Some("active".to_string()),
            limit: Some(20),
            ..Default::default()
        })
        .await
    {
        Ok(items) => items,
        Err(error) => {
            let msg = format!(
                "foundry list_endpoint_model_bindings failed: {}",
                error.message
            );
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "snapshot_binding",
                msg.clone(),
                apollo_execution,
            )
            .await?;
            return Err(error);
        }
    };
    let previous_binding = prior_bindings
        .into_iter()
        .find(|b| b.binding_status.eq_ignore_ascii_case("active"));
    release.previous_binding_json = previous_binding
        .as_ref()
        .and_then(|b| serde_json::to_value(b).ok());
    release.updated_at = Utc::now();
    release = state.update_evolve_compute_release(release).await?;

    // Atomic binding switch + two-phase verified reload (lock-free inside Foundry!).
    let verify_reload = inference_endpoint.reload_url.is_some()
        || inference_endpoint.require_verified_reload
        || input.require_verified_reload.unwrap_or(false);
    let reload_idem_key = validate_safe_idempotency_key(
        &format!("evolve-release:{}:bind", release.id),
        "reloadIdempotencyKey",
    )?;
    let bind_transition = match client
        .bind_endpoint_model(&FoundryBindEndpointModelInput {
            endpoint_id: Some(inference_endpoint.id),
            artifact_id: Some(release.model_artifact_id.clone()),
            artifact_digest: Some(release.model_artifact_digest.clone()),
            bundle_digest: Some(release.candidate_bundle_digest.clone()),
            apollo_delivery_id: Some(apollo_delivery_id.clone()),
            verify_reload: Some(verify_reload),
            reload_idempotency_key: Some(reload_idem_key.clone()),
            transition: Some("promote".to_string()),
            reason: Some(format!(
                "Evolve compute release {} approved by {} (job {})",
                release.id, decided_by, release.evolve_job_id
            )),
            ..Default::default()
        })
        .await
    {
        Ok(transition) => transition,
        Err(error) => {
            // Failure in bind_endpoint_model occurs BEFORE DB flip in Foundry's two-phase protocol.
            let msg = format!("foundry bind_endpoint_model failed: {}", error.message);
            let _ = fail_compute_release_pre_flip(
                state,
                release,
                &decided_by,
                "bind_endpoint_model",
                msg.clone(),
                json!({ "apollo_execution": apollo_execution }),
            )
            .await?;
            return Err(error);
        }
    };

    // Persist new active binding & reload receipt immediately so rollback/recovery always sees them.
    let new_binding = bind_transition.binding.clone();
    release.active_binding_id = Some(new_binding.id.clone());
    release.reload_receipt_json = new_binding
        .reload_receipt
        .as_ref()
        .and_then(|r| serde_json::to_value(r).ok());
    release.updated_at = Utc::now();
    release = state.update_evolve_compute_release(release).await?;

    // Validate returned binding & reload receipt digests, then independently read back binding + probe!
    let mut post_switch_error: Option<String> = None;
    let bound_digest = new_binding.artifact_digest.trim().to_ascii_lowercase();
    if !constant_time_digest_eq(&bound_digest, &release.model_artifact_digest) {
        post_switch_error = Some(format!(
            "bind_returned_digest_mismatch: bind_endpoint_model returned '{}' != '{}'",
            bound_digest, release.model_artifact_digest
        ));
    } else if verify_reload {
        match new_binding.reload_receipt.as_ref() {
            Some(receipt) => {
                let rec_digest = receipt.verified_digest.trim().to_ascii_lowercase();
                if !constant_time_digest_eq(&rec_digest, &release.model_artifact_digest) {
                    post_switch_error = Some(format!(
                        "reload_receipt_digest_mismatch: verifiedDigest '{}' != '{}'",
                        rec_digest, release.model_artifact_digest
                    ));
                }
            }
            None => {
                post_switch_error = Some(
                    "reload_receipt_missing: verifyReload was required but Foundry returned no reloadReceipt"
                        .to_string(),
                );
            }
        }
    }

    let post_switch_readback = if let Some(err) = post_switch_error {
        Err(err)
    } else {
        verify_endpoint_active_binding_and_probe(
            &client,
            &inference_endpoint,
            Some(&new_binding.id),
            &release.model_artifact_digest,
        )
        .await
    };

    // Step 4: Automatic fail-closed compensating rollback if post-switch readback fails!
    let readback_evidence = match post_switch_readback {
        Ok(val) => val,
        Err(readback_err) => {
            let rollback_idem_key = format!("evolve-release:{}:rollback", release.id);
            let (rolled_back_verified, restored_binding_id, rollback_evidence) =
                execute_compensating_rollback(
                    &client,
                    &inference_endpoint,
                    release.id,
                    &release.model_artifact_digest,
                    previous_binding.as_ref(),
                    verify_reload,
                    &rollback_idem_key,
                    &readback_err,
                )
                .await;

            let failed_at = Utc::now();
            release.status = if rolled_back_verified {
                "rolled_back".to_string()
            } else {
                "rollback_partial_manual_required".to_string()
            };
            release.active_binding_id = restored_binding_id.clone();
            release.decision_reason = Some(format!(
                "post-switch readback failed ({readback_err}); compensating rollback status={}",
                release.status
            ));
            release.promotion_readback_json = Some(json!({
                "status": release.status,
                "post_switch_readback_error": readback_err,
                "apollo_execution": apollo_execution,
                "reload_receipt": release.reload_receipt_json,
                "compensating_rollback": rollback_evidence,
                "checked_at": failed_at,
            }));
            release.updated_at = failed_at;
            let saved = state.update_evolve_compute_release(release).await?;

            job.active_binding_id = restored_binding_id;
            job.updated_at = failed_at;
            let _ = state.update_evolve_job(job).await?;

            state
                .append_audit_log(new_audit_log(
                    None,
                    "user",
                    None,
                    "eval.evolve_compute_release_compensating_rollback",
                    "evolve_compute_release",
                    Some(saved.id),
                    json!({
                        "subject": decided_by,
                        "status": saved.status,
                        "post_switch_readback_error": readback_err,
                        "compensating_rollback": rollback_evidence,
                    }),
                ))
                .await?;

            return Err(AppError::conflict(format!(
                "post_switch_readback_failed ({}): {readback_err}",
                saved.status
            )));
        }
    };

    // Step 5: Mark promoted with complete 4-layer readback proof!
    let promoted_at = Utc::now();
    release.status = "promoted".to_string();
    release.promoted_by = Some(decided_by.clone());
    release.promoted_at = Some(promoted_at);
    release.promotion_readback_json = Some(json!({
        "status": "promoted",
        "identity_verified": true,
        "foundry_gate": gate,
        "foundry_bundle_provenance": bundle_provenance_val,
        "model_artifact": {
            "id": verified_artifact.id,
            "artifact_digest": live_artifact_digest,
            "training_run_id": verified_artifact.training_run_id,
            "model_name": verified_artifact.model_name,
            "model_version": verified_artifact.model_version,
        },
        "apollo_delivery_id": apollo_delivery_id,
        "apollo_execution": apollo_execution,
        "reload_receipt": release.reload_receipt_json,
        "endpoint_readback": readback_evidence,
        "promoted_at": promoted_at,
    }));
    release.updated_at = promoted_at;
    let promoted = state.update_evolve_compute_release(release).await?;

    job.compute_release_id = Some(promoted.id);
    job.active_binding_id = promoted.active_binding_id.clone();
    job.updated_at = promoted_at;
    let _ = state.update_evolve_job(job).await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_compute_release_promoted",
            "evolve_compute_release",
            Some(promoted.id),
            json!({
                "subject": decided_by,
                "evolve_job_id": promoted.evolve_job_id,
                "inference_compute_endpoint_id": promoted.inference_compute_endpoint_id,
                "model_artifact_id": promoted.model_artifact_id,
                "model_artifact_digest": promoted.model_artifact_digest,
                "candidate_bundle_digest": promoted.candidate_bundle_digest,
                "apollo_archive_digest": promoted.apollo_archive_digest,
                "active_binding_id": promoted.active_binding_id,
                "status": promoted.status,
            }),
        ))
        .await?;

    Ok(promoted)
}

pub(crate) async fn reject_evolve_compute_release(
    state: &AppState,
    release_id: Uuid,
    reason: String,
    decided_by: String,
) -> Result<EvolveComputeRelease, AppError> {
    let now = Utc::now();
    let rejected = state
        .reject_evolve_compute_release(release_id, decided_by.clone(), reason.clone(), now)
        .await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_compute_release_rejected",
            "evolve_compute_release",
            Some(rejected.id),
            json!({
                "subject": decided_by,
                "reason": reason,
                "status": rejected.status,
            }),
        ))
        .await?;
    Ok(rejected)
}

pub(crate) async fn rollback_evolve_compute_release(
    state: &AppState,
    release_id: Uuid,
    input: RollbackEvolveComputeReleaseRequest,
    actor_subject: String,
) -> Result<EvolveComputeRelease, AppError> {
    let mut release = state.get_evolve_compute_release(release_id).await?;
    if !matches!(
        release.status.as_str(),
        "promoted" | "rollback_partial_manual_required"
    ) {
        return Err(AppError::conflict(format!(
            "compute release in status '{}' cannot be rolled back",
            release.status
        )));
    }
    let mut job = state.get_evolve_job(release.evolve_job_id).await?;
    let server = state
        .get_mcp_server_by_id(release.foundry_mcp_server_id)
        .await?;
    verify_job_mcp_server_team(&job, &server)?;
    validate_foundry_server_tools_allowed(&server, FOUNDRY_COMPUTE_ML_ROLLBACK_REQUIRED_TOOLS)?;

    let target_digest = if let Some(ref raw) = input.target_artifact_digest {
        strip_sha256_prefix(raw).ok_or_else(|| {
            AppError::bad_request("target_artifact_digest must be a valid 64-hex SHA-256 digest")
        })?
    } else {
        release
            .previous_binding_json
            .as_ref()
            .and_then(|v| {
                v.get("artifactDigest")
                    .or_else(|| v.get("artifact_digest"))
                    .and_then(Value::as_str)
            })
            .and_then(strip_sha256_prefix)
            .ok_or_else(|| {
                AppError::bad_request(
                    "no target_artifact_digest provided and no previous_binding_json snapshot recorded",
                )
            })?
    };

    let promoted_digest = release.model_artifact_digest.trim().to_ascii_lowercase();
    if constant_time_digest_eq(&target_digest, &promoted_digest) {
        return Err(AppError::bad_request(
            "target_model_artifact_digest must differ from promoted release model_artifact_digest",
        ));
    }

    let client = McpFoundryComputeMlClient::new(state.clone(), server.clone());
    let endpoints = client
        .list_compute_endpoints(&FoundryListComputeEndpointsInput {
            limit: Some(200),
            ..Default::default()
        })
        .await?;
    let inference_endpoint = validate_endpoint_for_role(
        &endpoints,
        release.inference_compute_endpoint_id,
        "inference",
        &["ml_model", "optimizer"],
    )?;
    if inference_endpoint.health_url.is_some()
        && !client.tool_allowed(FOUNDRY_TOOL_PROBE_COMPUTE_ENDPOINT)
    {
        return Err(AppError::forbidden(format!(
            "MCP server '{}' tool_allowlist must permit '{}' when inference endpoint configures healthUrl",
            server.name, FOUNDRY_TOOL_PROBE_COMPUTE_ENDPOINT
        )));
    }

    let verify_reload =
        inference_endpoint.reload_url.is_some() || inference_endpoint.require_verified_reload;
    let reason = optional_trimmed(input.reason.as_deref())
        .unwrap_or_else(|| "operator-initiated compute release rollback".to_string());
    let synthetic_prev = FoundryEndpointModelBinding {
        id: release
            .previous_binding_json
            .as_ref()
            .and_then(|v| v.get("id").and_then(Value::as_str))
            .unwrap_or("previous")
            .to_string(),
        sequence: None,
        endpoint_id: inference_endpoint.id,
        endpoint_rid: Some(inference_endpoint.rid.clone()),
        endpoint_name: Some(inference_endpoint.name.clone()),
        endpoint_version: Some(inference_endpoint.version.clone()),
        model_artifact_id: String::new(),
        model_artifact_rid: None,
        artifact_digest: target_digest.clone(),
        model_name: String::new(),
        model_version: String::new(),
        binding_status: "superseded".to_string(),
        previous_binding_id: None,
        bundle_digest: None,
        apollo_delivery_id: None,
        reload_receipt: None,
        reason: None,
        bound_by: None,
        bound_at: None,
        deactivated_by: None,
        deactivated_at: None,
    };

    let rollback_idem_key = validate_safe_idempotency_key(
        &format!(
            "evolve-release:{}:manual-rollback:{}",
            release.id,
            &target_digest[..12]
        ),
        "reloadIdempotencyKey",
    )?;
    let (verified, restored_binding_id, rollback_evidence) = execute_compensating_rollback(
        &client,
        &inference_endpoint,
        release.id,
        &release.model_artifact_digest,
        Some(&synthetic_prev),
        verify_reload,
        &rollback_idem_key,
        &reason,
    )
    .await;

    let now = Utc::now();
    release.status = if verified {
        "rolled_back".to_string()
    } else {
        "rollback_partial_manual_required".to_string()
    };
    release.active_binding_id = restored_binding_id.clone();
    release.decision_reason = Some(reason.clone());
    release.promotion_readback_json = Some(json!({
        "status": release.status,
        "manual_rollback": rollback_evidence,
        "rolled_back_by": actor_subject,
        "checked_at": now,
    }));
    release.updated_at = now;
    let saved = state.update_evolve_compute_release(release).await?;

    job.active_binding_id = restored_binding_id;
    job.updated_at = now;
    let _ = state.update_evolve_job(job).await?;

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_compute_release_rolled_back",
            "evolve_compute_release",
            Some(saved.id),
            json!({
                "subject": actor_subject,
                "target_artifact_digest": target_digest,
                "status": saved.status,
                "reason": reason,
            }),
        ))
        .await?;

    if !verified {
        return Err(AppError::conflict(
            "rollback_partial_manual_required: rollback completed without verified readback of target artifact digest",
        ));
    }

    Ok(saved)
}

// =============================================================================
// Drift Feedback Loop (ml_prediction_outcomes -> bounded retrain trigger)
// =============================================================================

fn threshold_breached(value: f64, threshold: f64, direction: &str) -> bool {
    if direction == "lower_is_worse" {
        value <= threshold + FLOAT_EPS
    } else {
        value >= threshold - FLOAT_EPS
    }
}

pub(crate) async fn ingest_ml_prediction_outcomes_for_evolve_job(
    state: &AppState,
    job_id: Uuid,
    input: IngestMlFeedbackRequest,
    actor_subject: &str,
) -> Result<IngestMlFeedbackResponse, AppError> {
    let job = state.get_evolve_job(job_id).await?;
    let target_kind = EvolveTargetKind::parse(&job.target_kind)?;
    if !target_kind.is_compute() {
        return Err(AppError::bad_request(
            "ingest-ml-feedback is only valid for compute_ml and compute_optimizer evolve jobs",
        ));
    }
    let foundry_mcp_server_id = job
        .foundry_mcp_server_id
        .ok_or_else(|| AppError::internal("compute evolve job missing foundry_mcp_server_id"))?;
    let inference_endpoint_id = job.inference_compute_endpoint_id.ok_or_else(|| {
        AppError::internal("compute evolve job missing inference_compute_endpoint_id")
    })?;

    // Require promoted compute release bound to an exact immutable model_artifact_digest.
    let release_id = job.compute_release_id.ok_or_else(|| {
        AppError::conflict(
            "cannot ingest ML feedback before a compute release has been promoted for this evolve job",
        )
    })?;
    let release = state.get_evolve_compute_release(release_id).await?;
    if release.status != "promoted" {
        return Err(AppError::conflict(format!(
            "cannot ingest ML feedback for compute release in status '{}'; expected 'promoted'",
            release.status
        )));
    }
    let target_model_digest = release.model_artifact_digest.trim().to_ascii_lowercase();
    if !is_valid_sha256_hex_lower(&target_model_digest) {
        return Err(AppError::internal(
            "promoted compute release contains invalid 64-hex model_artifact_digest",
        ));
    }

    let drift_policy = match job.drift_policy_json.as_ref() {
        Some(val) => parse_and_validate_drift_policy(val)?,
        None => {
            return Err(AppError::bad_request(
                "compute evolve job has no drift_policy_json configured",
            ));
        }
    };

    let server = state.get_mcp_server_by_id(foundry_mcp_server_id).await?;
    verify_job_mcp_server_team(&job, &server)?;
    validate_foundry_server_tools_allowed(&server, FOUNDRY_COMPUTE_ML_FEEDBACK_REQUIRED_TOOLS)?;

    let client = McpFoundryComputeMlClient::new(state.clone(), server);

    let summary = client
        .summarize_compute_outcomes(&FoundrySummarizeComputeOutcomesInput {
            endpoint_id: Some(inference_endpoint_id),
            model_artifact_digest: Some(target_model_digest.clone()),
            baseline_model_artifact_digest: job.baseline_model_digest.clone(),
            since_observed_at: input.since_observed_at.map(|dt| dt.to_rfc3339()),
            until_observed_at: input.until_observed_at.map(|dt| dt.to_rfc3339()),
            ..Default::default()
        })
        .await?;

    // Bounded forward-watermark outcome ingestion scoped strictly to (endpoint_id, model_artifact_digest).
    // Real Foundry v0.20.0 `list_compute_outcomes` paginates newest-first (`ORDER BY observed_at DESC, id DESC`),
    // so intra-run `page_cursor` walks backward inside `[effective_since, until_observed_at]` while
    // `job.last_feedback_cursor` persists a forward RFC3339 timestamp watermark passed via `sinceObservedAt`
    // on the next invocation (with exact inclusive-boundary ID deduplication so zero new outcomes are skipped).
    let page_limit = input.page_limit.unwrap_or(100).clamp(1, 500);
    let max_pages = input.max_pages.unwrap_or(3).clamp(1, 10);
    let prev_watermark: Option<DateTime<Utc>> = job
        .last_feedback_cursor
        .as_deref()
        .and_then(|raw| DateTime::parse_from_rfc3339(raw.trim()).ok())
        .map(|dt| dt.with_timezone(&Utc));
    let prev_boundary_ids: BTreeSet<String> = job
        .post_deploy_observation_json
        .as_ref()
        .and_then(|v| v.get("watermark_boundary_ids"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(ToString::to_string)
                .collect()
        })
        .unwrap_or_default();
    let effective_since: Option<DateTime<Utc>> = input.since_observed_at.or(prev_watermark);
    let apply_boundary_dedupe = input.since_observed_at.is_none() && prev_watermark.is_some();

    let mut page_cursor: Option<String> = None;
    let mut pages_fetched: u32 = 0;
    let mut outcomes_fetched: usize = 0;
    let mut rejected_cross_scope: usize = 0;
    let mut seen_cursors: BTreeSet<String> = BTreeSet::new();
    let mut max_observed_at: Option<DateTime<Utc>> = None;
    let mut max_boundary_ids: BTreeSet<String> = BTreeSet::new();

    for _ in 0..max_pages {
        let page = client
            .list_compute_outcomes(&FoundryListComputeOutcomesInput {
                endpoint_id: Some(inference_endpoint_id),
                model_artifact_digest: Some(target_model_digest.clone()),
                since_observed_at: effective_since
                    .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Micros, true)),
                until_observed_at: input
                    .until_observed_at
                    .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Micros, true)),
                cursor: page_cursor.clone(),
                limit: Some(page_limit),
                ..Default::default()
            })
            .await?;
        pages_fetched += 1;

        for item in &page.items {
            let digest_ok = item
                .model_artifact_digest
                .as_deref()
                .is_some_and(|d| constant_time_candidate_digest_eq(d, &target_model_digest));
            if item.endpoint_id != inference_endpoint_id || !digest_ok {
                rejected_cross_scope += 1;
                continue;
            }
            let item_ts = item
                .observed_at
                .as_deref()
                .and_then(|raw| DateTime::parse_from_rfc3339(raw.trim()).ok())
                .map(|dt| dt.with_timezone(&Utc));
            if apply_boundary_dedupe
                && item_ts == prev_watermark
                && prev_boundary_ids.contains(&item.id)
            {
                continue;
            }
            outcomes_fetched += 1;
            if let Some(ts) = item_ts {
                match max_observed_at {
                    Some(cur) if ts > cur => {
                        max_observed_at = Some(ts);
                        max_boundary_ids.clear();
                        max_boundary_ids.insert(item.id.clone());
                    }
                    Some(cur) if ts == cur && max_boundary_ids.len() < 500 => {
                        max_boundary_ids.insert(item.id.clone());
                    }
                    None => {
                        max_observed_at = Some(ts);
                        max_boundary_ids.insert(item.id.clone());
                    }
                    _ => {}
                }
            }
        }

        match page.cursor {
            Some(next) if !next.trim().is_empty() => {
                let next_trimmed = next.trim().to_string();
                if next_trimmed.len() > MAX_FEEDBACK_CURSOR_BYTES
                    || next_trimmed.bytes().any(|b| b < 0x20 || b == 0x7f)
                {
                    return Err(AppError::bad_gateway(
                        "MDN Foundry list_compute_outcomes returned an invalid/oversized cursor",
                    ));
                }
                if !seen_cursors.insert(next_trimmed.clone()) {
                    // Break cursor loop defensively.
                    page_cursor = Some(next_trimmed);
                    break;
                }
                page_cursor = Some(next_trimmed);
            }
            _ => {
                page_cursor = None;
                break;
            }
        }
    }

    let pages_truncated = page_cursor.is_some();
    // Never advance the persistent forward watermark when pagination was truncated under Foundry's
    // newest-first (`ORDER BY observed_at DESC, id DESC`) ordering, or when the caller supplied an
    // explicit `since_observed_at` window: advancing past unseen older outcomes in
    // `[prev_watermark, oldest_fetched)` would permanently skip both outcomes and cross-scope checks.
    let preserve_existing_watermark = pages_truncated || input.since_observed_at.is_some();
    let (next_watermark, next_boundary_ids): (Option<DateTime<Utc>>, Vec<String>) =
        if preserve_existing_watermark {
            (prev_watermark, prev_boundary_ids.into_iter().collect())
        } else {
            match (prev_watermark, max_observed_at) {
                (Some(prev), Some(seen)) if seen > prev => {
                    (Some(seen), max_boundary_ids.into_iter().collect())
                }
                (Some(prev), Some(seen)) if seen == prev => {
                    let mut merged = prev_boundary_ids;
                    for id in max_boundary_ids {
                        if merged.len() < 500 {
                            merged.insert(id);
                        }
                    }
                    (Some(prev), merged.into_iter().collect())
                }
                (Some(prev), _) => (Some(prev), prev_boundary_ids.into_iter().collect()),
                (None, Some(seen)) => (Some(seen), max_boundary_ids.into_iter().collect()),
                (None, None) => (None, Vec::new()),
            }
        };
    let next_watermark_str =
        next_watermark.map(|dt| dt.to_rfc3339_opts(SecondsFormat::Micros, true));

    if rejected_cross_scope > 0 {
        return Err(AppError::conflict(format!(
            "feedback_scope_mismatch: {rejected_cross_scope} outcome(s) did not match (inference_compute_endpoint_id={inference_endpoint_id}, model_artifact_digest={target_model_digest})"
        )));
    }

    // Evaluate drift policy.
    let mut reasons = Vec::new();
    let observed_metric_value = if drift_policy.metric_name.eq_ignore_ascii_case("error_rate") {
        Some(summary.invocations.error_rate)
    } else {
        summary
            .error_metrics
            .get(&drift_policy.metric_name)
            .and_then(|agg| agg.mean)
    };

    let mut recommendation = "healthy_keep_promoted".to_string();
    let enough_invocations = summary.invocations.total >= drift_policy.min_sample_count;
    let enough_outcomes = summary.outcomes.outcome_count >= drift_policy.min_sample_count;

    if let Some(max_err) = drift_policy.max_error_rate
        && enough_invocations
        && summary.invocations.error_rate > max_err + FLOAT_EPS
    {
        recommendation = "rollback_recommended".to_string();
        reasons.push(format!(
            "invocation error_rate {:.4} exceeds max_error_rate {:.4} over {} invocations",
            summary.invocations.error_rate, max_err, summary.invocations.total
        ));
    }

    if !enough_outcomes {
        if recommendation == "healthy_keep_promoted" {
            reasons.push(format!(
                "insufficient_samples: observed {} outcomes (< min_sample_count {})",
                summary.outcomes.outcome_count, drift_policy.min_sample_count
            ));
        }
    } else if let Some(observed_val) = observed_metric_value {
        if let Some(rb_threshold) = drift_policy.rollback_threshold
            && threshold_breached(observed_val, rb_threshold, &drift_policy.direction)
        {
            recommendation = "rollback_recommended".to_string();
            reasons.push(format!(
                "metric '{}' mean {:.6} breached rollback_threshold {:.6} ({})",
                drift_policy.metric_name, observed_val, rb_threshold, drift_policy.direction
            ));
        } else if recommendation != "rollback_recommended"
            && threshold_breached(
                observed_val,
                drift_policy.retrain_threshold,
                &drift_policy.direction,
            )
        {
            recommendation = "retrain_recommended".to_string();
            reasons.push(format!(
                "metric '{}' mean {:.6} breached retrain_threshold {:.6} ({})",
                drift_policy.metric_name,
                observed_val,
                drift_policy.retrain_threshold,
                drift_policy.direction
            ));
        }

        if recommendation == "healthy_keep_promoted"
            && let Some(max_rel) = drift_policy.max_relative_degradation
            && let Some(delta_rec) = summary
                .baseline_comparison
                .deltas
                .get(&drift_policy.metric_name)
            && let Some(rel) = delta_rec.relative_delta
        {
            let degraded = if drift_policy.direction == "lower_is_worse" {
                -rel
            } else {
                rel
            };
            if degraded >= max_rel - FLOAT_EPS {
                recommendation = "retrain_recommended".to_string();
                reasons.push(format!(
                    "metric '{}' relative degradation {:.4} breached max_relative_degradation {:.4}",
                    drift_policy.metric_name, degraded, max_rel
                ));
            }
        }
    } else if recommendation == "healthy_keep_promoted" {
        reasons.push(format!(
            "metric '{}' not present in summary errorMetrics; keeping promoted release",
            drift_policy.metric_name
        ));
    }

    if reasons.is_empty() {
        reasons.push(format!(
            "all drift checks healthy across {} outcomes and {} invocations",
            summary.outcomes.outcome_count, summary.invocations.total
        ));
    }

    let now = Utc::now();
    let summary_val = serde_json::to_value(&summary)?;

    // Bounded retrain job queueing (NEVER auto-runs, NEVER auto-promotes!).
    let effective_auto_queue = input
        .auto_queue_retrain
        .unwrap_or(drift_policy.auto_queue_retrain);
    let mut retrain_job: Option<EvolveJob> = None;
    let mut retrain_suppressed_reason: Option<String> = None;

    if recommendation == "retrain_recommended" && effective_auto_queue {
        if job.retrain_chain_depth >= drift_policy.max_auto_retrain_chains {
            retrain_suppressed_reason = Some(format!(
                "retrain_chain_depth_limit_reached: depth {} >= max_auto_retrain_chains {}",
                job.retrain_chain_depth, drift_policy.max_auto_retrain_chains
            ));
        } else {
            let mut child_exec_cfg = job.execution_config_json.clone();
            if let Some(obj) = child_exec_cfg.as_object_mut() {
                obj.insert(
                    "parent_drift_summary".to_string(),
                    json!({
                        "parent_job_id": job.id,
                        "recommendation": recommendation,
                        "reasons": reasons,
                        "metric_name": drift_policy.metric_name,
                        "observed_metric_value": observed_metric_value,
                        "outcome_count": summary.outcomes.outcome_count,
                        "observed_at": now,
                    }),
                );
            }
            let child_candidate = EvolveJob {
                id: Uuid::new_v4(),
                tenant_id: job.tenant_id,
                team_id: job.team_id,
                target_kind: job.target_kind.clone(),
                agent_id: None,
                baseline_version_id: None,
                eval_suite_id: None,
                holdout_eval_suite_id: None,
                objective: job.objective.clone(),
                delivery_mode: EvolveDeliveryMode::ArtifactBacked.as_str().to_string(),
                constraints_json: job.constraints_json.clone(),
                execution_config_json: child_exec_cfg,
                allowed_mutation_fields: job.allowed_mutation_fields.clone(),
                max_rounds: job.max_rounds,
                trials_per_candidate: job.trials_per_candidate,
                max_token_budget: job.max_token_budget,
                max_duration_secs: job.max_duration_secs,
                status: "queued".to_string(),
                current_round: 0,
                tokens_used: 0,
                baseline_eval_run_id: None,
                baseline_eval_run_ids_json: json!([]),
                baseline_aggregate_metrics_json: None,
                baseline_holdout_eval_run_id: None,
                winning_version_id: None,
                winning_eval_run_id: None,
                winning_holdout_eval_run_id: None,
                winning_candidate_digest: None,
                proposal_id: None,
                stop_reason: None,
                post_deploy_observation_json: None,
                foundry_mcp_server_id: job.foundry_mcp_server_id,
                training_compute_endpoint_id: job.training_compute_endpoint_id,
                inference_compute_endpoint_id: job.inference_compute_endpoint_id,
                holdout_eval_compute_endpoint_id: job.holdout_eval_compute_endpoint_id,
                baseline_model_artifact_id: Some(release.model_artifact_id.clone()),
                baseline_model_digest: Some(target_model_digest.clone()),
                holdout_dataset_config_json: job.holdout_dataset_config_json.clone(),
                drift_policy_json: job.drift_policy_json.clone(),
                max_compute_budget_usd: job.max_compute_budget_usd,
                compute_cost_used_usd: 0.0,
                parent_job_id: Some(job.id),
                retrain_chain_depth: job.retrain_chain_depth + 1,
                winning_training_run_id: None,
                winning_model_artifact_id: None,
                winning_model_digest: None,
                winning_candidate_bundle_digest: None,
                compute_release_id: None,
                active_binding_id: None,
                last_feedback_cursor: None,
                created_by: format!("drift-feedback:{actor_subject}"),
                created_at: now,
                updated_at: now,
                completed_at: None,
            };
            match state
                .queue_retrain_child_evolve_job_atomic(
                    job.id,
                    drift_policy.cooldown_secs,
                    now,
                    child_candidate,
                )
                .await?
            {
                Ok(queued_child) => retrain_job = Some(queued_child),
                Err(suppressed) => retrain_suppressed_reason = Some(suppressed),
            }
        }
    }

    let observation_json = json!({
        "kind": "ml_prediction_outcomes_feedback",
        "compute_release_id": release.id,
        "inference_compute_endpoint_id": inference_endpoint_id,
        "model_artifact_id": release.model_artifact_id,
        "model_artifact_digest": target_model_digest,
        "recommendation": recommendation,
        "reasons": reasons,
        "outcomes_fetched": outcomes_fetched,
        "pages_fetched": pages_fetched,
        "pages_truncated": pages_truncated,
        "next_cursor": next_watermark_str,
        "watermark_boundary_ids": next_boundary_ids,
        "retrain_job_id": retrain_job.as_ref().map(|j| j.id),
        "retrain_suppressed_reason": retrain_suppressed_reason,
        "summary": summary_val,
        "observed_at": now,
        "observed_by": actor_subject,
    });
    let updated_job = state
        .record_evolve_job_ml_feedback_observation(
            job.id,
            next_watermark_str,
            observation_json,
            now,
        )
        .await?;
    let persisted_watermark = updated_job.last_feedback_cursor.clone();

    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "eval.evolve_job_ml_feedback_ingested",
            "evolve_job",
            Some(updated_job.id),
            json!({
                "subject": actor_subject,
                "compute_release_id": release.id,
                "model_artifact_digest": target_model_digest,
                "recommendation": recommendation,
                "outcomes_fetched": outcomes_fetched,
                "retrain_job_id": retrain_job.as_ref().map(|j| j.id),
                "retrain_suppressed_reason": retrain_suppressed_reason,
            }),
        ))
        .await?;

    Ok(IngestMlFeedbackResponse {
        job: updated_job,
        recommendation,
        reasons,
        summary: summary_val,
        outcomes_fetched,
        pages_fetched,
        next_cursor: persisted_watermark,
        retrain_job,
        retrain_suppressed_reason,
        observed_at: now,
    })
}
