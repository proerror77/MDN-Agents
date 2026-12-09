use std::collections::HashSet;
use std::io::{Cursor, Read};
use std::time::Duration;

use chrono::{DateTime, Utc};
use flate2::read::MultiGzDecoder;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::*;

const MAX_APOLLO_ARCHIVE_COMPRESSED_BYTES: usize = 16 * 1024 * 1024;
const MAX_APOLLO_ARCHIVE_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;
const MAX_APOLLO_MANIFEST_BYTES: usize = 1024 * 1024;
const APOLLO_MANIFEST_CANDIDATE_NAMES: &[&str] = &[
    "release.json",
    "solution-package.json",
    "ontology-package.json",
    "release-descriptor.json",
    "overlay.json",
    "function.json",
    "bundle.json",
    "manifest.json",
    "evolve-provenance.json",
];

pub(crate) async fn execute_due_agent_release_promotions(
    state: &AppState,
) -> Result<AgentReleaseAutomationRun, AppError> {
    execute_due_agent_release_promotions_with_lookup(state, |key| std::env::var(key).ok()).await
}

pub(crate) async fn execute_due_agent_release_promotions_with_lookup<F>(
    state: &AppState,
    lookup: F,
) -> Result<AgentReleaseAutomationRun, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let checked_at = Utc::now();
    let releases = state.list_pending_agent_releases().await?;
    let pending_count = releases.len();
    let mut promoted_count = 0usize;
    let mut rejected_count = 0usize;
    let mut skipped_count = 0usize;
    let controller_required = agent_release_controller_required(&lookup);
    let controller_configured = agent_release_controller_configured(&lookup);
    let mut controller_execution_count = 0usize;
    let mut controller_failed_count = 0usize;
    let mut results = Vec::new();
    for release in releases {
        if release.status != "promotion_in_progress"
            && release_automation_is_expired(&release, checked_at)
        {
            let rejected = state
                .automate_agent_release_decision(
                    release.agent_id,
                    release.id,
                    "rejected",
                    "system".to_string(),
                    "release automation expired".to_string(),
                )
                .await?;
            rejected_count += 1;
            results.push(json!({
                "release_id": rejected.id,
                "agent_id": rejected.agent_id,
                "status": "rejected",
                "reason": "expired",
            }));
            state
                .append_audit_log(new_audit_log(
                    None,
                    "system",
                    None,
                    "agent.release_promotion_auto_rejected",
                    "agent_release",
                    Some(rejected.id),
                    json!({
                        "agent_id": rejected.agent_id,
                        "environment": rejected.environment,
                        "reason": "expired",
                    }),
                ))
                .await?;
            continue;
        }
        match release_automation_due_decision(&release, checked_at) {
            ReleaseAutomationDecision::Promote => {
                let mut controller_execution = json!({
                    "attempted": false,
                    "status": "skipped",
                    "reason": "controller_not_configured"
                });
                if controller_required && !controller_configured {
                    skipped_count += 1;
                    results.push(json!({
                        "release_id": release.id,
                        "agent_id": release.agent_id,
                        "status": "skipped",
                        "reason": "controller_required_not_configured",
                        "controller_execution": controller_execution,
                    }));
                    continue;
                }
                let stage2_identity =
                    match verify_evolve_release_approval_identity(state, &release).await {
                        Ok(identity) => identity,
                        Err(error) => {
                            skipped_count += 1;
                            results.push(json!({
                                "release_id": release.id,
                                "agent_id": release.agent_id,
                                "agent_version_id": release.agent_version_id,
                                "status": "skipped",
                                "reason": "evolve_identity_verification_failed",
                                "error": error.message,
                            }));
                            continue;
                        }
                    };
                if let Err(error) =
                    validate_apollo_release_promotion_gate(&release, &lookup, controller_configured)
                {
                    skipped_count += 1;
                    let reason_code = if error.message.contains("artifact_backed_delivery_required")
                    {
                        "artifact_backed_delivery_required"
                    } else if error.message.contains("conflicting_rollout_scope") {
                        "conflicting_rollout_scope"
                    } else if error.message.contains("missing_apollo_artifact_digest") {
                        "missing_apollo_artifact_digest"
                    } else {
                        "artifact_backed_controller_not_configured"
                    };
                    results.push(json!({
                        "release_id": release.id,
                        "agent_id": release.agent_id,
                        "status": "skipped",
                        "reason": reason_code,
                        "error": error.message,
                        "controller_execution": controller_execution,
                    }));
                    continue;
                }
                let in_progress = state
                    .begin_agent_release_promotion(
                        release.agent_id,
                        release.id,
                        "system".to_string(),
                        "release automation auto-approved".to_string(),
                    )
                    .await?;
                if controller_configured {
                    controller_execution_count += 1;
                    match execute_agent_release_controller(&lookup, &in_progress, checked_at).await
                    {
                        Ok(execution) => {
                            controller_execution = execution;
                            if controller_execution.get("status").and_then(Value::as_str)
                                != Some("promoted")
                            {
                                let failure_reason =
                                    agent_release_controller_blocked_reason(&controller_execution);
                                state
                                    .fail_agent_release_promotion(
                                        release.agent_id,
                                        release.id,
                                        "system".to_string(),
                                        failure_reason,
                                    )
                                    .await?;
                                skipped_count += 1;
                                controller_failed_count += 1;
                                results.push(json!({
                                    "release_id": release.id,
                                    "agent_id": release.agent_id,
                                    "agent_version_id": release.agent_version_id,
                                    "status": "skipped",
                                    "reason": "controller_not_promoted",
                                    "controller_execution": controller_execution,
                                }));
                                continue;
                            }
                        }
                        Err(error) => {
                            state
                                .fail_agent_release_promotion(
                                    release.agent_id,
                                    release.id,
                                    "system".to_string(),
                                    format!("release controller failed: {}", error.message),
                                )
                                .await?;
                            skipped_count += 1;
                            controller_failed_count += 1;
                            results.push(json!({
                                "release_id": release.id,
                                "agent_id": release.agent_id,
                                "agent_version_id": release.agent_version_id,
                                "status": "skipped",
                                "reason": "controller_failed",
                                "controller_execution": {
                                    "attempted": true,
                                    "status": "failed",
                                    "error": error.message
                                },
                            }));
                            continue;
                        }
                    }
                }
                let promotion_readback = build_promotion_readback_receipt(
                    &in_progress,
                    &stage2_identity,
                    controller_configured,
                    &controller_execution,
                    checked_at,
                );
                let promoted = state
                    .complete_agent_release_promotion(
                        release.agent_id,
                        release.id,
                        "system".to_string(),
                        Some(promotion_readback),
                    )
                    .await?;
                promoted_count += 1;
                results.push(json!({
                    "release_id": promoted.id,
                    "agent_id": promoted.agent_id,
                    "agent_version_id": promoted.agent_version_id,
                    "status": "promoted",
                    "reason": "auto_approved",
                    "controller_execution": controller_execution,
                }));
                state
                    .append_audit_log(new_audit_log(
                        None,
                        "system",
                        None,
                        "agent.release_promotion_auto_approved",
                        "agent_release",
                        Some(promoted.id),
                        json!({
                            "agent_id": promoted.agent_id,
                            "agent_version_id": promoted.agent_version_id,
                            "environment": promoted.environment,
                            "eval_score": promoted.eval_score,
                            "min_score": promoted.min_score,
                            "controller_configured": controller_configured,
                            "controller_execution": controller_execution,
                        }),
                    ))
                    .await?;
            }
            ReleaseAutomationDecision::Skip(reason) => {
                skipped_count += 1;
                results.push(json!({
                    "release_id": release.id,
                    "agent_id": release.agent_id,
                    "status": "skipped",
                    "reason": reason,
                }));
            }
        }
    }
    let run = AgentReleaseAutomationRun {
        checked_at,
        pending_count,
        promoted_count,
        rejected_count,
        skipped_count,
        controller_required,
        controller_configured,
        controller_execution_count,
        controller_failed_count,
        results,
    };
    state
        .append_audit_log(new_audit_log(
            None,
            "system",
            None,
            "agent.release_promotion_due_run",
            "agent_release",
            None,
            json!({
                "status": agent_release_automation_run_status(&run),
                "pending_count": run.pending_count,
                "promoted_count": run.promoted_count,
                "rejected_count": run.rejected_count,
                "skipped_count": run.skipped_count,
                "controller_required": run.controller_required,
                "controller_configured": run.controller_configured,
                "controller_execution_count": run.controller_execution_count,
                "controller_failed_count": run.controller_failed_count,
                "results": run.results.clone(),
            }),
        ))
        .await?;
    Ok(run)
}

pub(crate) fn agent_release_automation_run_status(run: &AgentReleaseAutomationRun) -> String {
    if run.promoted_count > 0 || run.rejected_count > 0 {
        "processed"
    } else if run.skipped_count > 0 {
        "skipped"
    } else {
        "no_pending"
    }
    .to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AgentReleaseControllerMode {
    GenericWebhook,
    Apollo,
}

fn non_empty_env<F>(lookup: &F, key: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn parse_env_bool<F>(lookup: &F, key: &str) -> Option<bool>
where
    F: Fn(&str) -> Option<String>,
{
    let raw = non_empty_env(lookup, key)?;
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Some(true),
        "0" | "false" | "no" => Some(false),
        _ => None,
    }
}

pub(crate) fn apollo_require_runtime_rollout_default<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    parse_env_bool(lookup, "MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT").unwrap_or(false)
}

fn generic_controller_url<F>(lookup: &F) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    non_empty_env(lookup, "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_URL")
}

fn apollo_hub_base_url<F>(lookup: &F, allow_generic_fallback: bool) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    non_empty_env(lookup, "MDN_AGENTS_APOLLO_HUB_URL")
        .or_else(|| {
            if allow_generic_fallback {
                generic_controller_url(lookup)
            } else {
                None
            }
        })
        .map(|value| value.trim_end_matches('/').to_string())
        .filter(|value| !value.is_empty())
}

fn resolve_agent_release_controller_mode<F>(
    lookup: &F,
    release: &AgentRelease,
) -> Result<AgentReleaseControllerMode, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(raw_mode) = non_empty_env(lookup, "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE") {
        return match raw_mode.to_ascii_lowercase().as_str() {
            "apollo" => Ok(AgentReleaseControllerMode::Apollo),
            "webhook" | "http" | "generic" => Ok(AgentReleaseControllerMode::GenericWebhook),
            _ => Err(AppError::bad_request(format!(
                "unsupported MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE: {raw_mode}"
            ))),
        };
    }
    let has_apollo_url = apollo_hub_base_url(lookup, false).is_some();
    let has_generic_url = generic_controller_url(lookup).is_some();
    if has_apollo_url && (release.automation_policy.get("apollo").is_some() || !has_generic_url) {
        return Ok(AgentReleaseControllerMode::Apollo);
    }
    Ok(AgentReleaseControllerMode::GenericWebhook)
}

pub(crate) fn agent_release_controller_configured<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    match non_empty_env(lookup, "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE")
        .map(|mode| mode.to_ascii_lowercase())
        .as_deref()
    {
        Some("apollo") => apollo_hub_base_url(lookup, true).is_some(),
        Some("webhook" | "http" | "generic") => generic_controller_url(lookup).is_some(),
        Some(_) => false,
        None => {
            generic_controller_url(lookup).is_some() || apollo_hub_base_url(lookup, false).is_some()
        }
    }
}

pub(crate) fn agent_release_controller_required<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    agent_release_controller_required_for(lookup, "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_REQUIRED")
}

fn agent_release_controller_required_for<F>(lookup: &F, key: &str) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    let production = lookup("MDN_AGENTS_PROVIDER_RUNTIME_ENV").is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "production" | "prod"
        )
    });
    production
        || lookup(key)
            .map(|value| {
                matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes"
                )
            })
            .unwrap_or(false)
}

pub(crate) async fn execute_agent_release_controller<F>(
    lookup: &F,
    release: &AgentRelease,
    requested_at: DateTime<Utc>,
) -> Result<Value, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    match resolve_agent_release_controller_mode(lookup, release)? {
        AgentReleaseControllerMode::GenericWebhook => {
            execute_generic_http_release_controller(lookup, release, requested_at).await
        }
        AgentReleaseControllerMode::Apollo => {
            execute_apollo_release_controller(lookup, release, requested_at).await
        }
    }
}

async fn execute_generic_http_release_controller<F>(
    lookup: &F,
    release: &AgentRelease,
    requested_at: DateTime<Utc>,
) -> Result<Value, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let endpoint = generic_controller_url(lookup).ok_or_else(|| {
        AppError::bad_request("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_URL is required")
    })?;
    let timeout_seconds = lookup("MDN_AGENTS_AGENT_RELEASE_TIMEOUT_SECONDS")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|seconds| (1..=120).contains(seconds))
        .unwrap_or(15);
    let token = non_empty_env(lookup, "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_TOKEN");
    let payload = json!({
        "type": "mdn-agents.agent_release_rollout",
        "idempotency_key": release.id,
        "release_id": release.id,
        "agent_id": release.agent_id,
        "agent_version_id": release.agent_version_id,
        "environment": release.environment,
        "eval_run_id": release.eval_run_id,
        "eval_score": release.eval_score,
        "min_score": release.min_score,
        "automation_policy": release.automation_policy,
        "requested_at": requested_at,
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_seconds))
        .build()?;
    let mut request = client.post(endpoint).json(&payload);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?;
    let (http_status, body) =
        controller_response_json(response, "agent release controller").await?;
    let controller_status = required_controller_status(&body)?;
    let promoted = matches!(controller_status, "promoted" | "applied" | "success" | "ok");
    Ok(json!({
        "attempted": true,
        "status": if promoted { "promoted" } else { "blocked" },
        "http_status": http_status.as_u16(),
        "provider_status": controller_status,
        "deployment_id": body.get("deployment_id").and_then(Value::as_str),
        "message": body.get("message").and_then(Value::as_str),
        "steps": body.get("steps").cloned().unwrap_or_else(|| json!([])),
    }))
}

#[derive(Debug, Default, Clone)]
pub(crate) struct ApolloPolicyBinding {
    pub(crate) rollout_scope: Option<String>,
    pub(crate) require_runtime_rollout: Option<bool>,
    pub(crate) solution: Option<String>,
    pub(crate) solution_version: Option<String>,
    pub(crate) archive_digest: Option<String>,
    pub(crate) kind: Option<String>,
    pub(crate) oci_image: Option<String>,
    pub(crate) channel: Option<String>,
    pub(crate) installation_id: Option<String>,
    pub(crate) has_environment_installations: bool,
    pub(crate) customer: Option<String>,
    pub(crate) plan_id: Option<String>,
    pub(crate) wave_id: Option<String>,
    pub(crate) wave_solution: Option<String>,
    pub(crate) require_signature: Option<bool>,
    pub(crate) verify_wave: Option<bool>,
    pub(crate) sync_desired: Option<bool>,
    pub(crate) create_wave: Option<bool>,
    pub(crate) candidate_digest: Option<String>,
    pub(crate) evolve_provenance: Option<ApolloEvolveProvenance>,
}

/// Reusable Apollo artifact delivery & provenance verification specification shared by
/// `AgentRelease` promotion (Item #91 Phase 2) and future `evolve_compute_releases` (PR-2).
#[derive(Debug, Clone)]
pub(crate) struct ApolloArtifactDeliverySpec {
    pub(crate) release_id: Uuid,
    pub(crate) subject_kind: String,
    pub(crate) agent_id: Option<Uuid>,
    pub(crate) agent_version_id: Option<Uuid>,
    pub(crate) environment: String,
    pub(crate) delivery_mode: String,
    pub(crate) candidate_digest: Option<String>,
    pub(crate) apollo_archive_digest: Option<String>,
    pub(crate) evolve_provenance: Option<ApolloEvolveProvenance>,
    pub(crate) binding: ApolloPolicyBinding,
}

impl ApolloArtifactDeliverySpec {
    pub(crate) fn from_agent_release(release: &AgentRelease) -> Result<Self, AppError> {
        let mut binding = parse_apollo_policy_binding(release);
        if let Some(raw_prov) = release
            .automation_policy
            .get("apollo")
            .and_then(|a| {
                a.get("evolve_provenance")
                    .or_else(|| a.get("evolveProvenance"))
            })
            .filter(|v| !v.is_null())
        {
            let validated = serde_json::from_value::<ApolloEvolveProvenance>(raw_prov.clone())
                .map_err(|error| {
                    AppError::bad_request(format!("invalid_evolve_provenance: {error}"))
                })?
                .validate_and_normalize()?;
            binding.evolve_provenance = Some(validated);
        }
        let delivery_mode = EvolveDeliveryMode::parse(&release.delivery_mode)?
            .as_str()
            .to_string();

        // Reconcile archive digest across `release.apollo_archive_digest` and `automation_policy.apollo.archive_digest`.
        let apollo_archive_digest = match (
            release
                .apollo_archive_digest
                .as_deref()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty()),
            binding
                .archive_digest
                .as_deref()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty()),
        ) {
            (Some(col), Some(pol)) if !constant_time_digest_eq(&col, &pol) => {
                return Err(AppError::conflict(
                    "artifact_digest_mismatch: agent_release.apollo_archive_digest conflicts with automation_policy.apollo.archive_digest",
                ));
            }
            (Some(col), _) => Some(col),
            (None, Some(pol)) => Some(pol),
            (None, None) => None,
        };
        if binding.archive_digest.is_none() {
            binding.archive_digest = apollo_archive_digest.clone();
        }

        // Reconcile canonical 6-key `evolve_provenance`.
        let column_provenance = match release.evolve_provenance_json.as_ref() {
            Some(val) if !val.is_null() => Some(
                serde_json::from_value::<ApolloEvolveProvenance>(val.clone())
                    .map_err(|error| {
                        AppError::bad_request(format!("invalid_evolve_provenance: {error}"))
                    })?
                    .validate_and_normalize()?,
            ),
            _ => None,
        };
        let evolve_provenance = match (column_provenance, binding.evolve_provenance.clone()) {
            (Some(col), Some(pol)) if col != pol => {
                return Err(AppError::conflict(
                    "evolve_provenance_mismatch: agent_release.evolve_provenance_json conflicts with automation_policy.apollo.evolve_provenance",
                ));
            }
            (Some(col), _) => Some(col),
            (None, Some(pol)) => Some(pol),
            (None, None) => None,
        };
        if binding.evolve_provenance.is_none() {
            binding.evolve_provenance = evolve_provenance.clone();
        }

        // Reconcile candidate digest across column, policy, and provenance.
        let candidate_digest = release
            .candidate_digest
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| binding.candidate_digest.clone())
            .or_else(|| {
                evolve_provenance
                    .as_ref()
                    .map(|p| format!("sha256:{}", p.candidate_digest))
            });
        if let (Some(cand), Some(prov)) = (candidate_digest.as_deref(), evolve_provenance.as_ref())
            && !constant_time_candidate_digest_eq(cand, &prov.candidate_digest)
        {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: release candidate_digest disagrees with evolve_provenance.candidate_digest",
            ));
        }
        if let (Some(cand), Some(pol_cand)) = (
            candidate_digest.as_deref(),
            binding.candidate_digest.as_deref(),
        ) && !constant_time_candidate_digest_eq(cand, pol_cand)
        {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: release candidate_digest disagrees with automation_policy.apollo.candidate_digest",
            ));
        }

        if delivery_mode == EvolveDeliveryMode::ArtifactBacked.as_str()
            && binding.require_runtime_rollout.is_none()
        {
            binding.require_runtime_rollout = Some(true);
        }

        Ok(Self {
            release_id: release.id,
            subject_kind: "agent_release".to_string(),
            agent_id: Some(release.agent_id),
            agent_version_id: Some(release.agent_version_id),
            environment: release.environment.clone(),
            delivery_mode,
            candidate_digest,
            apollo_archive_digest,
            evolve_provenance,
            binding,
        })
    }

    pub(crate) fn from_evolve_compute_release(
        release: &crate::EvolveComputeRelease,
    ) -> Result<Self, AppError> {
        let delivery_mode = EvolveDeliveryMode::parse(&release.delivery_mode)?;
        if delivery_mode != EvolveDeliveryMode::ArtifactBacked {
            return Err(AppError::conflict(
                "artifact_backed_delivery_required: evolve_compute_release requires artifact_backed delivery_mode",
            ));
        }

        let mut binding = parse_apollo_policy_binding_from_policy(
            &release.apollo_policy_json,
            &release.environment,
        );
        if let Some(raw_prov) = release
            .apollo_policy_json
            .get("apollo")
            .and_then(|a| {
                a.get("evolve_provenance")
                    .or_else(|| a.get("evolveProvenance"))
            })
            .filter(|v| !v.is_null())
        {
            let validated = serde_json::from_value::<ApolloEvolveProvenance>(raw_prov.clone())
                .map_err(|error| {
                    AppError::bad_request(format!("invalid_evolve_provenance: {error}"))
                })?
                .validate_and_normalize()?;
            binding.evolve_provenance = Some(validated);
        }

        let col_archive = release.apollo_archive_digest.trim().to_ascii_lowercase();
        if !is_valid_sha256_hex(&col_archive) {
            return Err(AppError::bad_request(
                "invalid_apollo_archive_digest: evolve_compute_release.apollo_archive_digest must be 64-hex",
            ));
        }
        if let Some(pol_archive) = binding
            .archive_digest
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            && !constant_time_digest_eq(&col_archive, &pol_archive)
        {
            return Err(AppError::conflict(
                "artifact_digest_mismatch: evolve_compute_release.apollo_archive_digest conflicts with apollo_policy_json",
            ));
        }
        binding.archive_digest = Some(col_archive.clone());

        let column_provenance = serde_json::from_value::<ApolloEvolveProvenance>(
            release.evolve_provenance_json.clone(),
        )
        .map_err(|error| AppError::bad_request(format!("invalid_evolve_provenance: {error}")))?
        .validate_and_normalize()?;
        if let Some(ref pol_prov) = binding.evolve_provenance
            && pol_prov != &column_provenance
        {
            return Err(AppError::conflict(
                "evolve_provenance_mismatch: evolve_compute_release.evolve_provenance_json conflicts with apollo_policy_json",
            ));
        }
        if !constant_time_candidate_digest_eq(
            &column_provenance.candidate_digest,
            &release.model_artifact_digest,
        ) {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: evolve_provenance.candidate_digest does not match model_artifact_digest",
            ));
        }
        binding.evolve_provenance = Some(column_provenance.clone());
        binding.candidate_digest = Some(column_provenance.candidate_digest.clone());
        binding.require_runtime_rollout = Some(true);

        Ok(Self {
            release_id: release.id,
            subject_kind: "evolve_compute_release".to_string(),
            agent_id: None,
            agent_version_id: None,
            environment: release.environment.clone(),
            delivery_mode: EvolveDeliveryMode::ArtifactBacked.as_str().to_string(),
            candidate_digest: Some(format!("sha256:{}", column_provenance.candidate_digest)),
            apollo_archive_digest: Some(col_archive),
            evolve_provenance: Some(column_provenance),
            binding,
        })
    }

    pub(crate) fn candidate_digest_hex(&self) -> Option<String> {
        self.evolve_provenance
            .as_ref()
            .map(|p| p.candidate_digest.clone())
            .or_else(|| {
                self.candidate_digest
                    .as_deref()
                    .and_then(strip_sha256_prefix)
            })
            .or_else(|| {
                self.binding
                    .candidate_digest
                    .as_deref()
                    .and_then(strip_sha256_prefix)
            })
    }

    pub(crate) fn has_evolve_identity(&self) -> bool {
        self.evolve_provenance.is_some() || self.candidate_digest_hex().is_some()
    }
}

pub(crate) fn agent_release_controller_blocked_reason(controller_execution: &Value) -> String {
    let blocked_code = controller_execution
        .get("apollo_blocked_reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let detail = controller_execution
        .get("reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    match (blocked_code, detail) {
        (Some(code), Some(detail)) if !detail.contains(code) => {
            format!("agent release controller did not confirm promotion ({code}): {detail}")
        }
        (_, Some(detail)) => {
            format!("agent release controller did not confirm promotion: {detail}")
        }
        (Some(code), None) => {
            format!("agent release controller did not confirm promotion ({code})")
        }
        (None, None) => "agent release controller did not confirm promotion".to_string(),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ApolloRolloutClassification {
    BehaviorOnly,
    RuntimeArtifact {
        rollout_scope: String,
    },
    Conflict {
        blocked_reason: &'static str,
        reason: String,
    },
}

#[derive(Debug, Clone)]
struct ApolloHubRelease {
    archive_digest: String,
    solution: String,
    solution_version: String,
    kind: String,
    oci_image: Option<String>,
    channel: Option<String>,
    signed: bool,
    recalled: bool,
    recall_reason: Option<String>,
    raw_top_evolve_provenance_present: bool,
    top_evolve_provenance: Option<ApolloEvolveProvenance>,
    raw_signature_evolve_provenance_present: bool,
    signature_evolve_provenance: Option<ApolloEvolveProvenance>,
    evolve_provenance: Option<ApolloEvolveProvenance>,
    has_signature_object: bool,
}

#[derive(Debug, Clone)]
struct ApolloHubInstallation {
    installation_id: String,
    customer: Option<String>,
    stage: Option<String>,
    channel: Option<String>,
    desired_solution: Option<String>,
    desired_solution_version: Option<String>,
    desired_archive_digest: Option<String>,
    desired_overlay_digest: Option<String>,
    desired_recalled: bool,
    actual: Option<Value>,
    components: Option<Value>,
    active_candidate_digest: Option<String>,
    active_proposal_id: Option<String>,
    active_eval_run_id: Option<String>,
    health_status: Option<String>,
    drift: Option<String>,
    blocked_reason: Option<String>,
    paused: bool,
    pause_reason: Option<String>,
    require_approval: bool,
    signature_verified: bool,
    last_reported_at: Option<String>,
    last_verified_at: Option<String>,
    stale_notified_at: Option<String>,
}

#[derive(Debug, Clone)]
struct ApolloActualArtifactReadback {
    digest: Option<String>,
    version: Option<String>,
    component_digest: Option<String>,
    component_version: Option<String>,
    inconsistent_top_digest: Option<String>,
}

struct ApolloExecutionContext<'a> {
    spec: &'a ApolloArtifactDeliverySpec,
    checked_at: DateTime<Utc>,
    hub_url: Option<String>,
    rollout_scope: String,
    solution: Option<String>,
    solution_version: Option<String>,
    product_kind: Option<String>,
    channel: Option<String>,
    oci_image: Option<String>,
    release_signed: Option<bool>,
    release_recalled: Option<bool>,
    release_digest: Option<String>,
    candidate_digest: Option<String>,
    provenance_verified: bool,
    active_candidate_digest: Option<String>,
    active_proposal_id: Option<String>,
    active_eval_run_id: Option<String>,
    convergence_verification: Option<Value>,
    plan_id: Option<String>,
    plan_digest: Option<String>,
    wave_id: Option<String>,
    wave_state: Option<String>,
    installation_id: Option<String>,
    actual_digest: Option<String>,
    health_status: Option<String>,
    readback: Option<Value>,
    steps: Vec<Value>,
}

impl<'a> ApolloExecutionContext<'a> {
    fn new(
        spec: &'a ApolloArtifactDeliverySpec,
        checked_at: DateTime<Utc>,
        hub_url: Option<String>,
        rollout_scope: String,
    ) -> Self {
        Self {
            spec,
            checked_at,
            hub_url,
            rollout_scope,
            solution: None,
            solution_version: None,
            product_kind: None,
            channel: None,
            oci_image: None,
            release_signed: None,
            release_recalled: None,
            release_digest: None,
            candidate_digest: spec.candidate_digest.clone(),
            provenance_verified: false,
            active_candidate_digest: None,
            active_proposal_id: None,
            active_eval_run_id: None,
            convergence_verification: None,
            plan_id: None,
            plan_digest: None,
            wave_id: None,
            wave_state: None,
            installation_id: None,
            actual_digest: None,
            health_status: None,
            readback: None,
            steps: Vec::new(),
        }
    }

    fn record_step(&mut self, step: &str, status: &str, detail: Value) {
        self.steps.push(json!({
            "step": step,
            "status": status,
            "detail": detail,
        }));
    }

    fn deployment_id(&self) -> Option<String> {
        let installation_id = self.installation_id.as_deref()?;
        let suffix = self
            .wave_id
            .as_deref()
            .or(self.plan_id.as_deref())
            .or(self.release_digest.as_deref())
            .map(|value| value.chars().take(16).collect::<String>())?;
        Some(format!("apollo:{installation_id}:{suffix}"))
    }

    fn into_promoted(self, message: impl Into<String>) -> Value {
        let deployment_id = self.deployment_id();
        let message = message.into();
        let identity_verified = !self.spec.has_evolve_identity() || self.provenance_verified;
        let mut obj = serde_json::Map::new();
        obj.insert("attempted".to_string(), json!(true));
        obj.insert("controller".to_string(), json!("apollo"));
        obj.insert("status".to_string(), json!("promoted"));
        obj.insert(
            "provider_status".to_string(),
            json!("apollo_readback_verified"),
        );
        obj.insert("rollout_scope".to_string(), json!(self.rollout_scope));
        obj.insert("delivery_mode".to_string(), json!(self.spec.delivery_mode));
        obj.insert("apollo_deployment_required".to_string(), json!(true));
        obj.insert("release_id".to_string(), json!(self.spec.release_id));
        obj.insert("subject_kind".to_string(), json!(self.spec.subject_kind));
        obj.insert("agent_id".to_string(), json!(self.spec.agent_id));
        obj.insert(
            "agent_version_id".to_string(),
            json!(self.spec.agent_version_id),
        );
        obj.insert("environment".to_string(), json!(self.spec.environment));
        obj.insert("apollo_hub_url".to_string(), json!(self.hub_url));
        obj.insert("apollo_solution".to_string(), json!(self.solution));
        obj.insert(
            "apollo_solution_version".to_string(),
            json!(self.solution_version),
        );
        obj.insert("apollo_product_kind".to_string(), json!(self.product_kind));
        obj.insert("apollo_channel".to_string(), json!(self.channel));
        obj.insert("apollo_oci_image".to_string(), json!(self.oci_image));
        obj.insert(
            "apollo_release_signed".to_string(),
            json!(self.release_signed),
        );
        obj.insert(
            "apollo_release_recalled".to_string(),
            json!(self.release_recalled),
        );
        obj.insert(
            "apollo_release_digest".to_string(),
            json!(self.release_digest),
        );
        obj.insert(
            "apollo_archive_digest".to_string(),
            json!(self.release_digest),
        );
        obj.insert("candidate_digest".to_string(), json!(self.candidate_digest));
        obj.insert(
            "evolve_provenance".to_string(),
            json!(self.spec.evolve_provenance),
        );
        obj.insert(
            "provenance_verified".to_string(),
            json!(self.provenance_verified),
        );
        obj.insert("identity_verified".to_string(), json!(identity_verified));
        obj.insert(
            "active_candidate_digest".to_string(),
            json!(self.active_candidate_digest),
        );
        obj.insert(
            "active_proposal_id".to_string(),
            json!(self.active_proposal_id),
        );
        obj.insert(
            "active_eval_run_id".to_string(),
            json!(self.active_eval_run_id),
        );
        obj.insert(
            "convergence_verification".to_string(),
            json!(self.convergence_verification),
        );
        obj.insert("apollo_plan_id".to_string(), json!(self.plan_id));
        obj.insert("apollo_plan_digest".to_string(), json!(self.plan_digest));
        obj.insert("apollo_wave_id".to_string(), json!(self.wave_id));
        obj.insert("apollo_wave_state".to_string(), json!(self.wave_state));
        obj.insert(
            "apollo_installation_id".to_string(),
            json!(self.installation_id),
        );
        obj.insert(
            "apollo_actual_digest".to_string(),
            json!(self.actual_digest),
        );
        obj.insert(
            "apollo_health_status".to_string(),
            json!(self.health_status),
        );
        obj.insert("apollo_blocked_reason".to_string(), Value::Null);
        obj.insert("reason".to_string(), json!("apollo_readback_confirmed"));
        obj.insert("apollo_readback".to_string(), json!(self.readback));
        obj.insert("deployment_id".to_string(), json!(deployment_id));
        obj.insert("message".to_string(), json!(message));
        obj.insert("steps".to_string(), json!(self.steps));
        obj.insert("checked_at".to_string(), json!(self.checked_at));
        Value::Object(obj)
    }

    fn into_blocked(self, blocked_reason: &str, reason: impl Into<String>) -> Value {
        let reason = reason.into();
        let deployment_id = self.deployment_id();
        let mut obj = serde_json::Map::new();
        obj.insert("attempted".to_string(), json!(true));
        obj.insert("controller".to_string(), json!("apollo"));
        obj.insert("status".to_string(), json!("blocked"));
        obj.insert("provider_status".to_string(), json!(blocked_reason));
        obj.insert("rollout_scope".to_string(), json!(self.rollout_scope));
        obj.insert("delivery_mode".to_string(), json!(self.spec.delivery_mode));
        obj.insert("apollo_deployment_required".to_string(), json!(true));
        obj.insert("release_id".to_string(), json!(self.spec.release_id));
        obj.insert("subject_kind".to_string(), json!(self.spec.subject_kind));
        obj.insert("agent_id".to_string(), json!(self.spec.agent_id));
        obj.insert(
            "agent_version_id".to_string(),
            json!(self.spec.agent_version_id),
        );
        obj.insert("environment".to_string(), json!(self.spec.environment));
        obj.insert("apollo_hub_url".to_string(), json!(self.hub_url));
        obj.insert("apollo_solution".to_string(), json!(self.solution));
        obj.insert(
            "apollo_solution_version".to_string(),
            json!(self.solution_version),
        );
        obj.insert("apollo_product_kind".to_string(), json!(self.product_kind));
        obj.insert("apollo_channel".to_string(), json!(self.channel));
        obj.insert("apollo_oci_image".to_string(), json!(self.oci_image));
        obj.insert(
            "apollo_release_signed".to_string(),
            json!(self.release_signed),
        );
        obj.insert(
            "apollo_release_recalled".to_string(),
            json!(self.release_recalled),
        );
        obj.insert(
            "apollo_release_digest".to_string(),
            json!(self.release_digest),
        );
        obj.insert(
            "apollo_archive_digest".to_string(),
            json!(self.release_digest),
        );
        obj.insert("candidate_digest".to_string(), json!(self.candidate_digest));
        obj.insert(
            "evolve_provenance".to_string(),
            json!(self.spec.evolve_provenance),
        );
        obj.insert(
            "provenance_verified".to_string(),
            json!(self.provenance_verified),
        );
        obj.insert("identity_verified".to_string(), json!(false));
        obj.insert(
            "active_candidate_digest".to_string(),
            json!(self.active_candidate_digest),
        );
        obj.insert(
            "active_proposal_id".to_string(),
            json!(self.active_proposal_id),
        );
        obj.insert(
            "active_eval_run_id".to_string(),
            json!(self.active_eval_run_id),
        );
        obj.insert(
            "convergence_verification".to_string(),
            json!(self.convergence_verification),
        );
        obj.insert("apollo_plan_id".to_string(), json!(self.plan_id));
        obj.insert("apollo_plan_digest".to_string(), json!(self.plan_digest));
        obj.insert("apollo_wave_id".to_string(), json!(self.wave_id));
        obj.insert("apollo_wave_state".to_string(), json!(self.wave_state));
        obj.insert(
            "apollo_installation_id".to_string(),
            json!(self.installation_id),
        );
        obj.insert(
            "apollo_actual_digest".to_string(),
            json!(self.actual_digest),
        );
        obj.insert(
            "apollo_health_status".to_string(),
            json!(self.health_status),
        );
        obj.insert("apollo_blocked_reason".to_string(), json!(blocked_reason));
        obj.insert("reason".to_string(), json!(reason));
        obj.insert("apollo_readback".to_string(), json!(self.readback));
        obj.insert("deployment_id".to_string(), json!(deployment_id));
        obj.insert("message".to_string(), json!(reason));
        obj.insert("steps".to_string(), json!(self.steps));
        obj.insert("checked_at".to_string(), json!(self.checked_at));
        Value::Object(obj)
    }
}

fn json_string_any(object: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        object
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    })
}

fn json_bool_any(object: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<bool> {
    keys.iter()
        .find_map(|key| object.get(*key).and_then(Value::as_bool))
}

fn parse_apollo_policy_binding(release: &AgentRelease) -> ApolloPolicyBinding {
    parse_apollo_policy_binding_from_policy(&release.automation_policy, &release.environment)
}

fn parse_apollo_policy_binding_from_policy(
    automation_policy: &Value,
    environment: &str,
) -> ApolloPolicyBinding {
    let Some(apollo) = automation_policy.get("apollo").and_then(Value::as_object) else {
        return ApolloPolicyBinding::default();
    };
    let env_installation_map = [
        "environment_installations",
        "installation_map",
        "environmentInstallations",
        "installationMap",
    ]
    .iter()
    .find_map(|key| apollo.get(*key).and_then(Value::as_object));
    let has_environment_installations = env_installation_map.is_some_and(|map| {
        map.iter().any(|(env_key, value)| {
            !env_key.trim().is_empty()
                && value
                    .as_str()
                    .map(str::trim)
                    .is_some_and(|id| !id.is_empty())
        })
    });
    let env_mapped_installation = env_installation_map.and_then(|map| {
        map.get(environment)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    });
    let evolve_provenance = apollo
        .get("evolve_provenance")
        .or_else(|| apollo.get("evolveProvenance"))
        .filter(|v| !v.is_null())
        .and_then(|val| serde_json::from_value::<ApolloEvolveProvenance>(val.clone()).ok())
        .and_then(|prov| prov.validate_and_normalize().ok());
    ApolloPolicyBinding {
        rollout_scope: json_string_any(apollo, &["rollout_scope", "rolloutScope"]),
        require_runtime_rollout: json_bool_any(
            apollo,
            &["require_runtime_rollout", "requireRuntimeRollout"],
        ),
        solution: json_string_any(apollo, &["solution"]),
        solution_version: json_string_any(apollo, &["solution_version", "solutionVersion"]),
        archive_digest: json_string_any(apollo, &["archive_digest", "archiveDigest"]),
        kind: json_string_any(apollo, &["kind", "product_kind", "productKind"]),
        oci_image: json_string_any(apollo, &["oci_image", "ociImage"]),
        channel: json_string_any(apollo, &["channel"]),
        installation_id: json_string_any(apollo, &["installation_id", "installationId"])
            .or(env_mapped_installation),
        has_environment_installations,
        customer: json_string_any(apollo, &["customer"]),
        plan_id: json_string_any(apollo, &["plan_id", "planId", "plan_digest", "planDigest"]),
        wave_id: json_string_any(apollo, &["wave_id", "waveId"]),
        wave_solution: json_string_any(apollo, &["wave_solution", "waveSolution"]),
        require_signature: json_bool_any(apollo, &["require_signature", "requireSignature"]),
        verify_wave: json_bool_any(apollo, &["verify_wave", "verifyWave"]),
        sync_desired: json_bool_any(
            apollo,
            &[
                "sync_desired",
                "syncDesired",
                "auto_set_desired",
                "autoSetDesired",
                "bind_desired",
                "bindDesired",
            ],
        ),
        create_wave: json_bool_any(apollo, &["create_wave", "createWave"]),
        candidate_digest: json_string_any(
            apollo,
            &[
                "candidate_digest",
                "candidateDigest",
                "expected_candidate_digest",
                "expectedCandidateDigest",
            ],
        ),
        evolve_provenance,
    }
}

fn resolve_apollo_env_installation_mapping<F>(lookup: &F, environment: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    let raw = non_empty_env(lookup, "MDN_AGENTS_APOLLO_ENVIRONMENT_INSTALLATIONS")
        .or_else(|| non_empty_env(lookup, "MDN_AGENTS_APOLLO_ENV_INSTALLATIONS"))?;
    if raw.starts_with('{')
        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&raw)
    {
        return map
            .get(environment)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
    }
    for entry in raw.split(',') {
        let Some((key, value)) = entry.split_once('=') else {
            continue;
        };
        if key.trim() == environment {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn classify_apollo_rollout(
    binding: &ApolloPolicyBinding,
    default_require_runtime_rollout: bool,
) -> ApolloRolloutClassification {
    if default_require_runtime_rollout && binding.require_runtime_rollout == Some(false) {
        return ApolloRolloutClassification::Conflict {
            blocked_reason: "conflicting_rollout_scope",
            reason: "MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true forbids apollo.require_runtime_rollout=false"
                .to_string(),
        };
    }
    let require_runtime_rollout =
        default_require_runtime_rollout || binding.require_runtime_rollout.unwrap_or(false);
    let has_artifact_binding = binding.archive_digest.is_some()
        || binding.solution.is_some()
        || binding.solution_version.is_some()
        || binding.kind.is_some()
        || binding.oci_image.is_some()
        || binding.channel.is_some()
        || binding.customer.is_some()
        || binding.plan_id.is_some()
        || binding.wave_id.is_some()
        || binding.wave_solution.is_some()
        || binding.installation_id.is_some()
        || binding.has_environment_installations
        || binding.require_signature.is_some()
        || binding.verify_wave == Some(true)
        || binding.sync_desired == Some(true)
        || binding.create_wave == Some(true)
        || binding.candidate_digest.is_some()
        || binding.evolve_provenance.is_some();

    if let Some(raw_scope) = binding.rollout_scope.as_deref() {
        return match raw_scope.to_ascii_lowercase().as_str() {
            "behavior_only" | "behavior" | "agent_behavior_only" | "prompt_only" => {
                if default_require_runtime_rollout {
                    ApolloRolloutClassification::Conflict {
                        blocked_reason: "conflicting_rollout_scope",
                        reason: "MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true forbids behavior_only rollout_scope"
                            .to_string(),
                    }
                } else if binding.require_runtime_rollout == Some(true) {
                    ApolloRolloutClassification::Conflict {
                        blocked_reason: "conflicting_rollout_scope",
                        reason: "apollo.rollout_scope is behavior_only but apollo.require_runtime_rollout is true".to_string(),
                    }
                } else if has_artifact_binding {
                    ApolloRolloutClassification::Conflict {
                        blocked_reason: "conflicting_rollout_scope",
                        reason: "apollo.rollout_scope is behavior_only but Apollo artifact or target fields are also bound".to_string(),
                    }
                } else {
                    ApolloRolloutClassification::BehaviorOnly
                }
            }
            "runtime" | "runtime_artifact" | "artifact" | "apollo" | "agent" => {
                if binding.require_runtime_rollout == Some(false) {
                    ApolloRolloutClassification::Conflict {
                        blocked_reason: "conflicting_rollout_scope",
                        reason: "apollo.rollout_scope is runtime_artifact but apollo.require_runtime_rollout is false".to_string(),
                    }
                } else {
                    ApolloRolloutClassification::RuntimeArtifact {
                        rollout_scope: "runtime_artifact".to_string(),
                    }
                }
            }
            "pack" | "pack_artifact" | "agent-pack" | "agent_pack" | "overlay" | "function" => {
                if binding.require_runtime_rollout == Some(false) {
                    ApolloRolloutClassification::Conflict {
                        blocked_reason: "conflicting_rollout_scope",
                        reason: "apollo.rollout_scope is pack_artifact but apollo.require_runtime_rollout is false".to_string(),
                    }
                } else {
                    ApolloRolloutClassification::RuntimeArtifact {
                        rollout_scope: "pack_artifact".to_string(),
                    }
                }
            }
            other => ApolloRolloutClassification::Conflict {
                blocked_reason: "invalid_rollout_scope",
                reason: format!("unsupported apollo.rollout_scope '{other}'"),
            },
        };
    }

    if !has_artifact_binding && !require_runtime_rollout {
        return ApolloRolloutClassification::BehaviorOnly;
    }

    let rollout_scope = if binding.kind.as_deref().is_some_and(is_apollo_addon_kind) {
        "pack_artifact"
    } else {
        "runtime_artifact"
    }
    .to_string();

    ApolloRolloutClassification::RuntimeArtifact { rollout_scope }
}

/// Validates and classifies a release request's Apollo policy at request-creation time,
/// returning the canonical `EvolveDeliveryMode` and failing closed if runtime rollout is
/// required without a valid 64-hex `archive_digest` or if rollout policy conflicts.
pub(crate) fn classify_and_validate_agent_release_request_mode<F>(
    automation_policy: &Value,
    lookup: &F,
) -> Result<EvolveDeliveryMode, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let binding = parse_apollo_policy_binding_from_policy(automation_policy, "");
    let default_require_runtime_rollout = apollo_require_runtime_rollout_default(lookup);
    match classify_apollo_rollout(&binding, default_require_runtime_rollout) {
        ApolloRolloutClassification::BehaviorOnly => Ok(EvolveDeliveryMode::BehaviorConfigOnly),
        ApolloRolloutClassification::Conflict {
            blocked_reason,
            reason,
        } => {
            if default_require_runtime_rollout {
                Err(AppError::conflict(format!("{blocked_reason}: {reason}")))
            } else {
                Err(AppError::bad_request(format!("{blocked_reason}: {reason}")))
            }
        }
        ApolloRolloutClassification::RuntimeArtifact { .. } => {
            let Some(archive_digest) = binding.archive_digest.as_deref() else {
                return Err(AppError::bad_request(
                    "missing_apollo_artifact_digest: runtime/artifact release request requires a 64-character lowercase hex apollo.archive_digest",
                ));
            };
            if !is_valid_sha256_hex(archive_digest) {
                return Err(AppError::bad_request(
                    "invalid_apollo_artifact_digest: apollo.archive_digest must be a 64-character lowercase hex SHA-256 digest",
                ));
            }
            Ok(EvolveDeliveryMode::ArtifactBacked)
        }
    }
}

/// Pre-promotion defense-in-depth gate enforced on BOTH manual `/approve` AND scheduled
/// `execute_due_agent_release_promotions_with_lookup` BEFORE `begin_agent_release_promotion`.
/// Prevents silent downgrade when `MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true`,
/// `apollo.require_runtime_rollout=true`, or `delivery_mode=artifact_backed` is active,
/// including when no Apollo controller URL is configured or for legacy pre-flag releases.
pub(crate) fn validate_apollo_release_promotion_gate<F>(
    release: &AgentRelease,
    lookup: &F,
    controller_configured: bool,
) -> Result<(), AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let binding = parse_apollo_policy_binding(release);
    let default_require_runtime_rollout = apollo_require_runtime_rollout_default(lookup);
    let classification = classify_apollo_rollout(&binding, default_require_runtime_rollout);
    match classification {
        ApolloRolloutClassification::Conflict {
            blocked_reason,
            reason,
        } => {
            if default_require_runtime_rollout {
                return Err(AppError::conflict(format!("{blocked_reason}: {reason}")));
            }
            return Err(AppError::bad_request(format!("{blocked_reason}: {reason}")));
        }
        ApolloRolloutClassification::RuntimeArtifact { .. } => {
            let effective_digest = release
                .apollo_archive_digest
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(binding.archive_digest.as_deref());
            match effective_digest {
                None => {
                    if release.delivery_mode != EvolveDeliveryMode::ArtifactBacked.as_str()
                        && default_require_runtime_rollout
                    {
                        return Err(AppError::conflict(
                            "artifact_backed_delivery_required: MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true forbids promoting a behavior_config_only release",
                        ));
                    }
                    return Err(AppError::bad_request(
                        "missing_apollo_artifact_digest: runtime/artifact release requires a 64-character lowercase hex apollo_archive_digest",
                    ));
                }
                Some(digest) if !is_valid_sha256_hex(digest) => {
                    return Err(AppError::bad_request(
                        "invalid_apollo_artifact_digest: apollo_archive_digest must be a 64-character lowercase hex SHA-256 digest",
                    ));
                }
                Some(_) => {}
            }
            if !controller_configured {
                return Err(AppError::bad_request(
                    "artifact_backed agent release requires a configured Apollo release controller",
                ));
            }
        }
        ApolloRolloutClassification::BehaviorOnly => {
            if default_require_runtime_rollout {
                return Err(AppError::conflict(
                    "artifact_backed_delivery_required: MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true forbids behavior_config_only promotion",
                ));
            }
            if release.delivery_mode == EvolveDeliveryMode::ArtifactBacked.as_str()
                && !controller_configured
            {
                return Err(AppError::bad_request(
                    "artifact_backed agent release requires a configured Apollo release controller",
                ));
            }
        }
    }
    Ok(())
}

fn is_apollo_addon_kind(kind: &str) -> bool {
    matches!(
        kind.trim().to_ascii_lowercase().as_str(),
        "pack" | "pack_artifact" | "agent-pack" | "agent_pack" | "overlay" | "function"
    )
}

fn is_valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn apollo_url_with_segments(base_url: &str, segments: &[&str]) -> Result<reqwest::Url, AppError> {
    let mut url = reqwest::Url::parse(base_url).map_err(|error| {
        AppError::bad_request(format!(
            "invalid MDN_AGENTS_APOLLO_HUB_URL '{base_url}': {error}"
        ))
    })?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(AppError::bad_request(
            "MDN_AGENTS_APOLLO_HUB_URL must use http:// or https://",
        ));
    }
    {
        let mut path_segments = url.path_segments_mut().map_err(|_| {
            AppError::bad_request("MDN_AGENTS_APOLLO_HUB_URL cannot be a relative base URL")
        })?;
        path_segments.pop_if_empty();
        for segment in segments {
            path_segments.push(segment);
        }
    }
    Ok(url)
}

fn apollo_auth_request(
    request: reqwest::RequestBuilder,
    token: Option<&str>,
) -> reqwest::RequestBuilder {
    let request = request.header(reqwest::header::ACCEPT, "application/json");
    match token {
        Some(token) => request.bearer_auth(token),
        None => request,
    }
}

async fn apollo_json_response(
    response: reqwest::Response,
    context: &str,
) -> Result<(reqwest::StatusCode, Value), AppError> {
    let status = response.status();
    let text = response.text().await?;
    if text.trim().is_empty() {
        return Ok((status, Value::Null));
    }
    let body = serde_json::from_str::<Value>(&text).map_err(|error| AppError {
        status: axum::http::StatusCode::BAD_GATEWAY,
        message: format!("{context} returned invalid JSON (HTTP {status}): {error}"),
        execution_outcome_known: false,
        execution_retry_safe: false,
    })?;
    Ok((status, body))
}

fn apollo_error_message(body: &Value, status: reqwest::StatusCode) -> String {
    body.get("error")
        .and_then(Value::as_str)
        .or_else(|| body.get("message").and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("HTTP {status}"))
}

fn parse_optional_apollo_evolve_provenance(
    value: Option<&Value>,
) -> (bool, Option<ApolloEvolveProvenance>) {
    let Some(val) = value.filter(|v| !v.is_null()) else {
        return (false, None);
    };
    let parsed = serde_json::from_value::<ApolloEvolveProvenance>(val.clone())
        .ok()
        .and_then(|prov| prov.validate_and_normalize().ok());
    (true, parsed)
}

fn parse_apollo_hub_release(value: &Value) -> Option<ApolloHubRelease> {
    let object = value.as_object()?;
    let archive_digest = object
        .get("archiveDigest")
        .and_then(Value::as_str)?
        .trim()
        .to_ascii_lowercase();
    let solution = object
        .get("solution")
        .and_then(Value::as_str)?
        .trim()
        .to_string();
    let solution_version = object
        .get("solutionVersion")
        .and_then(Value::as_str)?
        .trim()
        .to_string();
    let kind = object
        .get("kind")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("solution")
        .to_string();
    let oci_image = object
        .get("ociImage")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let channel = object
        .get("channel")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let signed_flag = object.get("signed").and_then(Value::as_bool);
    let signature_obj = object.get("signature").and_then(Value::as_object);
    let has_signature_object = signature_obj.is_some();
    let has_sig_value = signature_obj
        .and_then(|envelope| envelope.get("signature"))
        .and_then(|sig| sig.get("value"))
        .and_then(Value::as_str)
        .is_some_and(|value| !value.trim().is_empty());
    let signed = signed_flag.unwrap_or(has_sig_value);
    let recalled = object
        .get("recalled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let recall_reason = object
        .get("recallReason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let (raw_prov_top, prov_top) = parse_optional_apollo_evolve_provenance(
        object
            .get("evolve_provenance")
            .or_else(|| object.get("evolveProvenance")),
    );
    let (raw_prov_sig, prov_sig) =
        parse_optional_apollo_evolve_provenance(signature_obj.and_then(|sig| {
            sig.get("evolve_provenance")
                .or_else(|| sig.get("evolveProvenance"))
        }));
    Some(ApolloHubRelease {
        archive_digest,
        solution,
        solution_version,
        kind,
        oci_image,
        channel,
        signed,
        recalled,
        recall_reason,
        raw_top_evolve_provenance_present: raw_prov_top,
        top_evolve_provenance: prov_top.clone(),
        raw_signature_evolve_provenance_present: raw_prov_sig,
        signature_evolve_provenance: prov_sig.clone(),
        evolve_provenance: prov_top.or(prov_sig),
        has_signature_object,
    })
}

fn parse_apollo_hub_installation(value: &Value) -> Option<ApolloHubInstallation> {
    let object = value.as_object()?;
    let installation_id = object
        .get("installationId")
        .and_then(Value::as_str)?
        .trim()
        .to_string();
    let desired = object.get("desired").and_then(Value::as_object);
    let actual = object.get("actual").filter(|v| !v.is_null()).cloned();
    let actual_obj = actual.as_ref().and_then(Value::as_object);
    let actual_prov = actual_obj
        .and_then(|a| {
            a.get("evolve_provenance")
                .or_else(|| a.get("evolveProvenance"))
        })
        .and_then(Value::as_object);
    let active_candidate_digest = json_string_any(
        object,
        &["active_candidate_digest", "activeCandidateDigest"],
    )
    .or_else(|| {
        actual_obj
            .and_then(|a| json_string_any(a, &["active_candidate_digest", "activeCandidateDigest"]))
    })
    .or_else(|| {
        actual_prov.and_then(|p| json_string_any(p, &["candidate_digest", "candidateDigest"]))
    })
    .map(|value| value.to_ascii_lowercase());
    let active_proposal_id = json_string_any(object, &["active_proposal_id", "activeProposalId"])
        .or_else(|| {
            actual_obj.and_then(|a| json_string_any(a, &["active_proposal_id", "activeProposalId"]))
        })
        .or_else(|| actual_prov.and_then(|p| json_string_any(p, &["proposal_id", "proposalId"])));
    let active_eval_run_id = json_string_any(object, &["active_eval_run_id", "activeEvalRunId"])
        .or_else(|| {
            actual_obj.and_then(|a| json_string_any(a, &["active_eval_run_id", "activeEvalRunId"]))
        })
        .or_else(|| actual_prov.and_then(|p| json_string_any(p, &["eval_run_id", "evalRunId"])));
    Some(ApolloHubInstallation {
        installation_id,
        customer: json_string_any(object, &["customer"]),
        stage: json_string_any(object, &["stage"]),
        channel: json_string_any(object, &["channel"]),
        desired_solution: desired.and_then(|d| json_string_any(d, &["solution"])),
        desired_solution_version: desired.and_then(|d| json_string_any(d, &["solutionVersion"])),
        desired_archive_digest: desired
            .and_then(|d| json_string_any(d, &["archiveDigest"]))
            .map(|value| value.to_ascii_lowercase()),
        desired_overlay_digest: desired
            .and_then(|d| json_string_any(d, &["overlayDigest"]))
            .map(|value| value.to_ascii_lowercase()),
        desired_recalled: desired
            .and_then(|d| d.get("recalled"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        actual,
        components: object.get("components").filter(|v| !v.is_null()).cloned(),
        active_candidate_digest,
        active_proposal_id,
        active_eval_run_id,
        health_status: json_string_any(object, &["healthStatus", "health_status"]),
        drift: json_string_any(object, &["drift"]),
        blocked_reason: json_string_any(object, &["blockedReason", "blocked_reason"]),
        paused: object
            .get("paused")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        pause_reason: json_string_any(object, &["pauseReason", "pause_reason"]),
        require_approval: object
            .get("requireApproval")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        signature_verified: object
            .get("signatureVerified")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        last_reported_at: json_string_any(object, &["lastReportedAt", "lastHeartbeatAt"]),
        last_verified_at: json_string_any(object, &["lastVerifiedAt", "lastSuccessfulProbeAt"]),
        stale_notified_at: json_string_any(object, &["staleNotifiedAt"]),
    })
}

fn extract_component_entry<'a>(
    installation: &'a ApolloHubInstallation,
    solution: &str,
) -> Option<&'a serde_json::Map<String, Value>> {
    installation
        .actual
        .as_ref()
        .and_then(|actual| actual.get("components"))
        .and_then(|components| components.get(solution))
        .and_then(Value::as_object)
        .or_else(|| {
            installation
                .components
                .as_ref()
                .and_then(|components| components.get(solution))
                .and_then(Value::as_object)
        })
}

fn extract_actual_artifact_readback(
    installation: &ApolloHubInstallation,
    solution: &str,
    kind: &str,
) -> ApolloActualArtifactReadback {
    let actual_obj = installation.actual.as_ref().and_then(Value::as_object);
    let actual_solution = actual_obj.and_then(|actual| json_string_any(actual, &["solution"]));
    let top_digest = actual_obj
        .and_then(|actual| json_string_any(actual, &["archiveDigest"]))
        .map(|value| value.to_ascii_lowercase());
    let top_version = actual_obj.and_then(|actual| json_string_any(actual, &["solutionVersion"]));
    let overlay_digest = actual_obj
        .and_then(|actual| json_string_any(actual, &["overlayDigest"]))
        .map(|value| value.to_ascii_lowercase());
    let component = extract_component_entry(installation, solution);
    let component_digest = component
        .and_then(|comp| json_string_any(comp, &["archiveDigest", "archive_digest"]))
        .map(|value| value.to_ascii_lowercase());
    let component_version = component.and_then(|comp| json_string_any(comp, &["version"]));

    let kind_lc = kind.trim().to_ascii_lowercase();
    if kind_lc == "overlay" {
        let digest = overlay_digest
            .or_else(|| component_digest.clone())
            .or_else(|| {
                if actual_solution.as_deref() == Some(solution) {
                    top_digest.clone()
                } else {
                    None
                }
            });
        let version = component_version.clone().or_else(|| {
            if actual_solution.as_deref() == Some(solution) {
                top_version.clone()
            } else {
                None
            }
        });
        return ApolloActualArtifactReadback {
            digest,
            version,
            component_digest,
            component_version,
            inconsistent_top_digest: None,
        };
    }

    if is_apollo_addon_kind(&kind_lc) {
        let (digest, version) = if component_digest.is_some() {
            (component_digest.clone(), component_version.clone())
        } else if actual_solution.as_deref() == Some(solution) {
            (top_digest.clone(), top_version.clone())
        } else {
            (None, component_version.clone())
        };
        return ApolloActualArtifactReadback {
            digest,
            version,
            component_digest,
            component_version,
            inconsistent_top_digest: None,
        };
    }

    // Primary solution / agent / engine / bundle:
    // Prefer top-level `actual.archiveDigest` when `actual.solution == solution` (or absent),
    // and check `actual.components[solution]` for multi-component installations.
    let same_base_solution =
        actual_solution.is_none() || actual_solution.as_deref() == Some(solution);
    if same_base_solution {
        let inconsistent_top_digest = match (&top_digest, &component_digest) {
            (Some(top), Some(comp)) if top != comp => Some(top.clone()),
            _ => None,
        };
        let digest = top_digest.or_else(|| component_digest.clone());
        let version = top_version.or_else(|| component_version.clone());
        ApolloActualArtifactReadback {
            digest,
            version,
            component_digest,
            component_version,
            inconsistent_top_digest,
        }
    } else {
        ApolloActualArtifactReadback {
            digest: component_digest.clone(),
            version: component_version.clone(),
            component_digest,
            component_version,
            inconsistent_top_digest: None,
        }
    }
}

fn build_apollo_readback_snapshot(
    installation: &ApolloHubInstallation,
    artifact: &ApolloActualArtifactReadback,
    checked_at: DateTime<Utc>,
) -> Value {
    let actual_obj = installation.actual.as_ref().and_then(Value::as_object);
    json!({
        "installation_id": installation.installation_id,
        "customer": installation.customer,
        "stage": installation.stage,
        "channel": installation.channel,
        "desired_solution": installation.desired_solution,
        "desired_solution_version": installation.desired_solution_version,
        "desired_archive_digest": installation.desired_archive_digest,
        "desired_overlay_digest": installation.desired_overlay_digest,
        "desired_recalled": installation.desired_recalled,
        "actual_solution": actual_obj.and_then(|a| json_string_any(a, &["solution"])),
        "actual_solution_version": actual_obj.and_then(|a| json_string_any(a, &["solutionVersion"])),
        "actual_archive_digest": actual_obj.and_then(|a| json_string_any(a, &["archiveDigest"])),
        "actual_component_digest": artifact.component_digest,
        "actual_component_version": artifact.component_version,
        "resolved_actual_digest": artifact.digest,
        "resolved_actual_version": artifact.version,
        "active_candidate_digest": installation.active_candidate_digest,
        "active_proposal_id": installation.active_proposal_id,
        "active_eval_run_id": installation.active_eval_run_id,
        "health_status": installation.health_status,
        "drift": installation.drift,
        "blocked_reason": installation.blocked_reason,
        "paused": installation.paused,
        "pause_reason": installation.pause_reason,
        "require_approval": installation.require_approval,
        "signature_verified": installation.signature_verified,
        "last_reported_at": installation.last_reported_at,
        "last_verified_at": installation.last_verified_at,
        "stale_notified_at": installation.stale_notified_at,
        "checked_at": checked_at,
    })
}

fn stage_matches_environment(stage: Option<&str>, environment: &str, allow_alias: bool) -> bool {
    let Some(stage) = stage.map(str::trim).filter(|value| !value.is_empty()) else {
        return false;
    };
    if stage.eq_ignore_ascii_case(environment) {
        return true;
    }
    if !allow_alias {
        return false;
    }
    matches!(
        (
            stage.to_ascii_lowercase().as_str(),
            environment.to_ascii_lowercase().as_str()
        ),
        ("prod", "production") | ("production", "prod")
    )
}

fn is_partial_rollback_readback(installation: &ApolloHubInstallation) -> bool {
    installation
        .blocked_reason
        .as_deref()
        .is_some_and(|reason| reason.to_ascii_lowercase().contains("partial_rollback"))
        || installation
            .health_status
            .as_deref()
            .is_some_and(|status| status.eq_ignore_ascii_case("partial_rollback"))
        || installation
            .drift
            .as_deref()
            .is_some_and(|drift| drift.eq_ignore_ascii_case("partial_rollback"))
}

fn verify_evolve_provenance_matches(
    observed: &ApolloEvolveProvenance,
    expected: &ApolloEvolveProvenance,
    label: &str,
) -> Result<(), (&'static str, String)> {
    if !constant_time_digest_eq(&observed.candidate_digest, &expected.candidate_digest) {
        return Err((
            "evolve_provenance_mismatch",
            format!(
                "{label} candidate_digest '{}' does not match expected '{}'",
                observed.candidate_digest, expected.candidate_digest
            ),
        ));
    }
    if observed.proposal_id != expected.proposal_id {
        return Err((
            "evolve_provenance_mismatch",
            format!(
                "{label} proposal_id '{}' does not match expected '{}'",
                observed.proposal_id, expected.proposal_id
            ),
        ));
    }
    if observed.eval_run_id != expected.eval_run_id {
        return Err((
            "evolve_provenance_mismatch",
            format!(
                "{label} eval_run_id '{}' does not match expected '{}'",
                observed.eval_run_id, expected.eval_run_id
            ),
        ));
    }
    if observed.delivery_mode != expected.delivery_mode {
        return Err((
            "evolve_provenance_mismatch",
            format!(
                "{label} delivery_mode '{}' does not match expected '{}'",
                observed.delivery_mode, expected.delivery_mode
            ),
        ));
    }
    if observed.holdout_eval_run_id != expected.holdout_eval_run_id {
        return Err((
            "evolve_provenance_mismatch",
            format!(
                "{label} holdout_eval_run_id '{:?}' does not match expected '{:?}'",
                observed.holdout_eval_run_id, expected.holdout_eval_run_id
            ),
        ));
    }
    if observed.agent_version_id != expected.agent_version_id {
        return Err((
            "evolve_provenance_mismatch",
            format!(
                "{label} agent_version_id '{:?}' does not match expected '{:?}'",
                observed.agent_version_id, expected.agent_version_id
            ),
        ));
    }
    Ok(())
}

fn parse_tar_octal(field: &[u8]) -> Result<u64, (&'static str, String)> {
    let raw = match field.iter().position(|&b| b == 0) {
        Some(nul_idx) => {
            if field[nul_idx + 1..].iter().any(|&b| !matches!(b, 0 | b' ')) {
                return Err((
                    "invalid_archive",
                    "tar header numeric field contains trailing non-NUL/non-space bytes"
                        .to_string(),
                ));
            }
            &field[..nul_idx]
        }
        None => field,
    };
    // Trim ONLY ASCII spaces (b' ') — never `\n`, `\r`, `\t`, or signs (`+`/`-`).
    let mut start = 0usize;
    let mut end = raw.len();
    while start < end && raw[start] == b' ' {
        start += 1;
    }
    while end > start && raw[end - 1] == b' ' {
        end -= 1;
    }
    let digits = &raw[start..end];
    if digits.is_empty() || !digits.iter().all(|b| matches!(b, b'0'..=b'7')) {
        return Err((
            "invalid_archive",
            "tar header numeric field must contain non-empty ASCII octal digits (0-7) only"
                .to_string(),
        ));
    }
    let text = std::str::from_utf8(digits).map_err(|_| {
        (
            "invalid_archive",
            "tar header contains non-UTF-8 numeric field".to_string(),
        )
    })?;
    u64::from_str_radix(text, 8).map_err(|_| {
        (
            "invalid_archive",
            format!("tar header contains invalid octal field '{text}'"),
        )
    })
}

fn tar_header_checksum_valid(header: &[u8; 512]) -> bool {
    let Ok(expected) = parse_tar_octal(&header[148..156]) else {
        return false;
    };
    let mut unsigned_sum: u64 = 0;
    for (idx, &byte) in header.iter().enumerate() {
        let b = if (148..156).contains(&idx) {
            b' '
        } else {
            byte
        };
        unsigned_sum += b as u64;
    }
    unsigned_sum == expected
}

fn parse_tar_cstr(field: &[u8]) -> Result<String, (&'static str, String)> {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    std::str::from_utf8(&field[..end])
        .map(str::to_string)
        .map_err(|_| {
            (
                "invalid_archive",
                "tar header entry name is not valid UTF-8".to_string(),
            )
        })
}

/// Normalizes a USTAR entry path strictly and fail-closed.
/// Returns `(canonical_full_path, manifest_relative_path)` where:
/// - Leading `/`, backslashes, NUL/ASCII control chars, and `..` segments are rejected.
/// - Repeated `.` and empty slash segments (e.g. `././release.json`) are collapsed so
///   shadowed manifest paths can never bypass provenance inspection.
/// - An optional single leading `package/` prefix is stripped in `manifest_relative_path`.
fn validate_safe_tar_entry_path(
    raw: &str,
    is_dir: bool,
) -> Result<(String, String), (&'static str, String)> {
    if raw.is_empty()
        || raw.starts_with('/')
        || raw.contains('\\')
        || raw.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return Err((
            "archive_path_traversal",
            format!("refusing unsafe tar archive entry path '{raw}'"),
        ));
    }
    if !is_dir && raw.ends_with('/') {
        return Err((
            "archive_unsafe_entry_type",
            format!("refusing regular tar file entry '{raw}' with trailing '/'"),
        ));
    }
    let mut segments: Vec<&str> = Vec::new();
    for segment in raw.split('/') {
        if segment == ".." {
            return Err((
                "archive_path_traversal",
                format!("refusing tar archive path traversal entry '{raw}'"),
            ));
        }
        if segment.is_empty() || segment == "." {
            continue;
        }
        segments.push(segment);
    }
    if segments.is_empty() {
        if is_dir {
            return Ok((String::new(), String::new()));
        }
        return Err((
            "archive_path_traversal",
            format!("refusing empty/root regular tar entry path '{raw}'"),
        ));
    }
    let canonical_full = segments.join("/");
    let manifest_relative = if segments.first().copied() == Some("package") && segments.len() > 1 {
        segments[1..].join("/")
    } else {
        canonical_full.clone()
    };
    Ok((canonical_full, manifest_relative))
}

#[derive(Clone, Copy)]
enum ArchiveProvenanceExpectation<'a> {
    Full(&'a ApolloEvolveProvenance),
    CandidateDigestOnly(&'a str),
}

/// Verifies a `.tar.gz` archive's SHA-256 digest and safely extracts/validates its inner
/// Evolve provenance manifest (`release.json`, `release-descriptor.json`, `manifest.json`, etc.)
/// with strict compressed/decompressed size caps, multi-member gzip + trailing byte integrity,
/// strict typeflag allowlist (`b'0' | 0` files and `b'5'` directories only), linkname rejection,
/// canonical path normalization, and duplicate-entry rejection.
#[cfg(test)]
pub(crate) fn verify_archive_bytes_evolve_provenance(
    archive_bytes: &[u8],
    expected_archive_digest: &str,
    expected_prov: &ApolloEvolveProvenance,
) -> Result<Value, (&'static str, String)> {
    verify_archive_bytes_provenance_inner(
        archive_bytes,
        expected_archive_digest,
        ArchiveProvenanceExpectation::Full(expected_prov),
    )
}

fn verify_archive_bytes_provenance_inner(
    archive_bytes: &[u8],
    expected_archive_digest: &str,
    expectation: ArchiveProvenanceExpectation<'_>,
) -> Result<Value, (&'static str, String)> {
    if archive_bytes.len() > MAX_APOLLO_ARCHIVE_COMPRESSED_BYTES {
        return Err((
            "archive_too_large",
            format!(
                "Apollo archive compressed size ({} bytes) exceeds {} byte safety cap",
                archive_bytes.len(),
                MAX_APOLLO_ARCHIVE_COMPRESSED_BYTES
            ),
        ));
    }
    let actual_digest = hex::encode(Sha256::digest(archive_bytes));
    if !constant_time_digest_eq(&actual_digest, expected_archive_digest) {
        return Err((
            "archive_digest_mismatch",
            format!(
                "downloaded Apollo archive SHA-256 '{actual_digest}' does not match expected '{expected_archive_digest}'"
            ),
        ));
    }

    let mut decoder = MultiGzDecoder::new(Cursor::new(archive_bytes));
    let mut tar_bytes = Vec::new();
    decoder
        .by_ref()
        .take((MAX_APOLLO_ARCHIVE_DECOMPRESSED_BYTES + 1) as u64)
        .read_to_end(&mut tar_bytes)
        .map_err(|error| {
            (
                "invalid_archive",
                format!("failed to gunzip Apollo release archive: {error}"),
            )
        })?;
    if tar_bytes.len() > MAX_APOLLO_ARCHIVE_DECOMPRESSED_BYTES {
        return Err((
            "archive_decompressed_too_large",
            format!(
                "Apollo archive decompressed size exceeds {} byte safety cap",
                MAX_APOLLO_ARCHIVE_DECOMPRESSED_BYTES
            ),
        ));
    }
    let consumed = decoder.into_inner().position() as usize;
    if consumed != archive_bytes.len() {
        return Err((
            "invalid_archive",
            format!(
                "Apollo release archive contains {} trailing unconsumed bytes after gzip stream",
                archive_bytes.len().saturating_sub(consumed)
            ),
        ));
    }
    if tar_bytes.len() % 512 != 0 {
        return Err((
            "invalid_archive",
            "decompressed Apollo release tar stream length is not a multiple of 512 bytes"
                .to_string(),
        ));
    }

    let mut cursor = 0usize;
    let mut best_manifest: Option<(usize, String, Value)> = None;
    let mut all_manifests: Vec<(String, Value)> = Vec::new();
    let mut seen_file_paths: HashSet<String> = HashSet::new();
    let mut seen_manifest_paths: HashSet<String> = HashSet::new();

    while cursor + 512 <= tar_bytes.len() {
        let header: [u8; 512] = tar_bytes[cursor..cursor + 512].try_into().unwrap();
        cursor += 512;
        if header.iter().all(|&b| b == 0) {
            if tar_bytes[cursor..].iter().any(|&b| b != 0) {
                return Err((
                    "invalid_archive",
                    "tar archive contains unexpected non-zero trailing data after EOF marker"
                        .to_string(),
                ));
            }
            break;
        }
        if !tar_header_checksum_valid(&header) {
            return Err((
                "invalid_archive",
                "tar archive header checksum verification failed".to_string(),
            ));
        }
        if &header[257..263] != b"ustar\0" || &header[263..265] != b"00" {
            return Err((
                "invalid_archive",
                "tar archive header must use strict POSIX USTAR format (magic=\"ustar\\0\", version=\"00\")"
                    .to_string(),
            ));
        }
        let typeflag = header[156];
        let name = parse_tar_cstr(&header[0..100])?;
        let prefix = parse_tar_cstr(&header[345..500])?;
        if name.is_empty() || name.starts_with('/') || prefix.starts_with('/') {
            return Err((
                "archive_path_traversal",
                format!(
                    "refusing tar archive entry with empty name or leading '/' (prefix='{prefix}', name='{name}')"
                ),
            ));
        }
        let full_name = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let is_dir = match typeflag {
            b'0' | 0 => false,
            b'5' => true,
            other => {
                return Err((
                    "archive_unsafe_entry_type",
                    format!(
                        "refusing unsupported tar entry typeflag 0x{other:02x} for '{full_name}'"
                    ),
                ));
            }
        };
        if header[157..257].iter().any(|&b| b != 0) {
            return Err((
                "archive_unsafe_entry_type",
                format!("refusing tar entry '{full_name}' with non-empty linkname"),
            ));
        }
        let (canonical_path, normalized_name) = validate_safe_tar_entry_path(&full_name, is_dir)?;
        let size = usize::try_from(parse_tar_octal(&header[124..136])?)
            .map_err(|_| ("invalid_archive", "tar entry size overflow".to_string()))?;
        if is_dir && size != 0 {
            return Err((
                "invalid_archive",
                format!("tar directory entry '{full_name}' must have zero size (got {size})"),
            ));
        }
        let padded_size = size
            .checked_add(511)
            .map(|v| (v / 512) * 512)
            .ok_or_else(|| ("invalid_archive", "tar entry size overflow".to_string()))?;
        if cursor
            .checked_add(padded_size)
            .is_none_or(|end| end > tar_bytes.len())
        {
            return Err((
                "invalid_archive",
                format!("truncated tar entry '{full_name}'"),
            ));
        }
        let entry_bytes = &tar_bytes[cursor..cursor + size];
        cursor += padded_size;

        if is_dir {
            continue;
        }
        if !seen_file_paths.insert(canonical_path.clone()) {
            return Err((
                "archive_duplicate_entry",
                format!("tar archive contains duplicate regular file entry '{canonical_path}'"),
            ));
        }

        if let Some(priority) = APOLLO_MANIFEST_CANDIDATE_NAMES
            .iter()
            .position(|candidate| *candidate == normalized_name)
        {
            if !seen_manifest_paths.insert(normalized_name.clone()) {
                return Err((
                    "archive_duplicate_entry",
                    format!("tar archive contains duplicate manifest entry '{normalized_name}'"),
                ));
            }
            if size > MAX_APOLLO_MANIFEST_BYTES {
                return Err((
                    "archive_manifest_too_large",
                    format!(
                        "manifest entry '{full_name}' ({size} bytes) exceeds {} byte limit",
                        MAX_APOLLO_MANIFEST_BYTES
                    ),
                ));
            }
            let parsed: Value = serde_json::from_slice(entry_bytes).map_err(|error| {
                (
                    "invalid_archive",
                    format!("invalid JSON in release manifest '{full_name}': {error}"),
                )
            })?;
            all_manifests.push((normalized_name.clone(), parsed.clone()));
            if best_manifest
                .as_ref()
                .is_none_or(|(best_prio, _, _)| priority < *best_prio)
            {
                best_manifest = Some((priority, normalized_name, parsed));
            }
        }
    }

    let expected_cand_hex = match expectation {
        ArchiveProvenanceExpectation::Full(prov) => prov.candidate_digest.as_str(),
        ArchiveProvenanceExpectation::CandidateDigestOnly(cand_hex) => cand_hex,
    };

    let mut matched_manifest_file: Option<String> = None;
    let mut matched_provenance: Option<ApolloEvolveProvenance> = None;
    for (manifest_file, manifest_val) in &all_manifests {
        let raw_prov = if manifest_file == "evolve-provenance.json" {
            Some(manifest_val)
        } else {
            manifest_val
                .get("evolve_provenance")
                .or_else(|| manifest_val.get("evolveProvenance"))
                .filter(|v| !v.is_null())
        };
        if let Some(prov_val) = raw_prov {
            let parsed = serde_json::from_value::<ApolloEvolveProvenance>(prov_val.clone())
                .map_err(|error| {
                    (
                        "invalid_evolve_provenance",
                        format!(
                            "invalid evolve_provenance in archive manifest '{manifest_file}': {error}"
                        ),
                    )
                })?
                .validate_and_normalize()
                .map_err(|error| ("invalid_evolve_provenance", error.message))?;
            match expectation {
                ArchiveProvenanceExpectation::Full(expected_prov) => {
                    verify_evolve_provenance_matches(
                        &parsed,
                        expected_prov,
                        &format!("archive manifest '{manifest_file}'"),
                    )?;
                }
                ArchiveProvenanceExpectation::CandidateDigestOnly(cand_hex) => {
                    if !constant_time_digest_eq(&parsed.candidate_digest, cand_hex) {
                        return Err((
                            "evolve_provenance_mismatch",
                            format!(
                                "archive manifest '{manifest_file}' candidate_digest '{}' does not match expected '{cand_hex}'",
                                parsed.candidate_digest
                            ),
                        ));
                    }
                }
            }
            if matched_manifest_file.is_none()
                || best_manifest
                    .as_ref()
                    .is_some_and(|(_, best_name, _)| best_name == manifest_file)
            {
                matched_manifest_file = Some(manifest_file.clone());
                matched_provenance = Some(parsed);
            }
        } else if let Some(explicit_cand) = manifest_val
            .get("candidate_digest")
            .or_else(|| manifest_val.get("candidateDigest"))
            .and_then(Value::as_str)
        {
            if !constant_time_candidate_digest_eq(explicit_cand, expected_cand_hex) {
                return Err((
                    "evolve_provenance_mismatch",
                    format!(
                        "archive manifest '{manifest_file}' candidate_digest '{explicit_cand}' does not match expected '{expected_cand_hex}'"
                    ),
                ));
            }
            if matches!(
                expectation,
                ArchiveProvenanceExpectation::CandidateDigestOnly(_)
            ) && (matched_manifest_file.is_none()
                || best_manifest
                    .as_ref()
                    .is_some_and(|(_, best_name, _)| best_name == manifest_file))
            {
                matched_manifest_file = Some(manifest_file.clone());
            }
        }
    }

    let Some(manifest_file) = matched_manifest_file else {
        return Err((
            "evolve_provenance_missing",
            "Apollo release archive contains no attested evolve_provenance manifest entry"
                .to_string(),
        ));
    };

    Ok(json!({
        "archive_digest": actual_digest,
        "manifest_file": manifest_file,
        "compressed_bytes": archive_bytes.len(),
        "decompressed_bytes": tar_bytes.len(),
        "candidate_digest": expected_cand_hex,
        "evolve_provenance": matched_provenance,
    }))
}

async fn read_bounded_response_bytes(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, (&'static str, String)> {
    if let Some(content_len) = response.content_length()
        && content_len > max_bytes as u64
    {
        return Err((
            "archive_too_large",
            format!(
                "Apollo archive Content-Length ({content_len} bytes) exceeds {max_bytes} byte safety cap"
            ),
        ));
    }
    let mut buf = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| {
        (
            "archive_download_failed",
            format!("failed reading Apollo archive stream: {error}"),
        )
    })? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err((
                "archive_too_large",
                format!("Apollo archive stream exceeds {max_bytes} byte safety cap"),
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

async fn execute_apollo_release_controller<F>(
    lookup: &F,
    release: &AgentRelease,
    requested_at: DateTime<Utc>,
) -> Result<Value, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let spec = ApolloArtifactDeliverySpec::from_agent_release(release)?;
    execute_apollo_artifact_delivery_controller(lookup, &spec, requested_at).await
}

pub(crate) async fn execute_apollo_artifact_delivery_controller<F>(
    lookup: &F,
    spec: &ApolloArtifactDeliverySpec,
    requested_at: DateTime<Utc>,
) -> Result<Value, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let binding = &spec.binding;
    let default_require_runtime_rollout =
        parse_env_bool(lookup, "MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT").unwrap_or(false)
            || spec.delivery_mode == EvolveDeliveryMode::ArtifactBacked.as_str();

    let rollout_scope = match classify_apollo_rollout(binding, default_require_runtime_rollout) {
        ApolloRolloutClassification::BehaviorOnly => {
            if spec.delivery_mode == EvolveDeliveryMode::ArtifactBacked.as_str() {
                let mut ctx = ApolloExecutionContext::new(
                    spec,
                    requested_at,
                    apollo_hub_base_url(lookup, true),
                    "runtime_artifact".to_string(),
                );
                ctx.record_step(
                    "classify_rollout_scope",
                    "blocked",
                    json!({ "blocked_reason": "conflicting_delivery_mode" }),
                );
                return Ok(ctx.into_blocked(
                    "conflicting_delivery_mode",
                    "artifact_backed delivery cannot be classified as behavior_only",
                ));
            }
            return Ok(json!({
                "attempted": true,
                "controller": "apollo",
                "status": "promoted",
                "provider_status": "behavior_only_promoted",
                "rollout_scope": "behavior_only",
                "delivery_mode": spec.delivery_mode,
                "apollo_deployment_required": false,
                "release_id": spec.release_id,
                "subject_kind": spec.subject_kind,
                "agent_id": spec.agent_id,
                "agent_version_id": spec.agent_version_id,
                "environment": spec.environment,
                "candidate_digest": spec.candidate_digest,
                "evolve_provenance": spec.evolve_provenance,
                "provenance_verified": true,
                "identity_verified": true,
                "apollo_release_digest": Value::Null,
                "apollo_archive_digest": Value::Null,
                "apollo_plan_id": Value::Null,
                "apollo_plan_digest": Value::Null,
                "apollo_wave_id": Value::Null,
                "apollo_installation_id": Value::Null,
                "apollo_actual_digest": Value::Null,
                "apollo_health_status": Value::Null,
                "apollo_blocked_reason": Value::Null,
                "reason": "behavior_only_no_apollo_runtime_rollout",
                "apollo_readback": Value::Null,
                "deployment_id": Value::Null,
                "message": "Behavior-only AgentVersion promotion requires no Apollo runtime rollout",
                "steps": [
                    {
                        "step": "classify_rollout_scope",
                        "status": "ok",
                        "detail": {
                            "rollout_scope": "behavior_only",
                            "apollo_deployment_required": false
                        }
                    }
                ],
                "checked_at": requested_at,
            }));
        }
        ApolloRolloutClassification::Conflict {
            blocked_reason,
            reason,
        } => {
            let mut ctx = ApolloExecutionContext::new(
                spec,
                requested_at,
                apollo_hub_base_url(lookup, true),
                "runtime_artifact".to_string(),
            );
            ctx.solution = binding.solution.clone();
            ctx.solution_version = binding.solution_version.clone();
            ctx.release_digest = binding.archive_digest.clone();
            ctx.installation_id = binding.installation_id.clone();
            ctx.plan_id = binding.plan_id.clone();
            ctx.wave_id = binding.wave_id.clone();
            ctx.record_step(
                "classify_rollout_scope",
                "blocked",
                json!({ "blocked_reason": blocked_reason }),
            );
            return Ok(ctx.into_blocked(blocked_reason, reason));
        }
        ApolloRolloutClassification::RuntimeArtifact { rollout_scope } => rollout_scope,
    };

    let hub_base = apollo_hub_base_url(lookup, true).ok_or_else(|| {
        AppError::bad_request(
            "MDN_AGENTS_APOLLO_HUB_URL is required when Apollo release controller mode is enabled",
        )
    })?;
    let mut ctx =
        ApolloExecutionContext::new(spec, requested_at, Some(hub_base.clone()), rollout_scope);
    let expected_solution = binding
        .solution
        .clone()
        .or_else(|| non_empty_env(lookup, "MDN_AGENTS_APOLLO_SOLUTION"));
    let expected_solution_version = binding.solution_version.clone();
    let expected_kind = binding.kind.clone();
    let expected_oci_image = binding.oci_image.clone();
    let expected_channel = binding.channel.clone();
    let configured_installation_id = binding
        .installation_id
        .clone()
        .or_else(|| resolve_apollo_env_installation_mapping(lookup, &spec.environment))
        .or_else(|| non_empty_env(lookup, "MDN_AGENTS_APOLLO_INSTALLATION_ID"));
    let requested_plan_id = binding.plan_id.clone();
    let requested_wave_id = binding.wave_id.clone();
    let server_require_signature =
        parse_env_bool(lookup, "MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE").unwrap_or(true);
    let sync_desired = binding
        .sync_desired
        .or_else(|| parse_env_bool(lookup, "MDN_AGENTS_APOLLO_SYNC_DESIRED"))
        .unwrap_or(false);
    let create_wave = binding.create_wave.unwrap_or(false);
    let expected_candidate_hex = spec.candidate_digest_hex();
    let expected_provenance = spec.evolve_provenance.as_ref();

    ctx.solution = expected_solution.clone();
    ctx.solution_version = expected_solution_version.clone();
    ctx.product_kind = expected_kind.clone();
    ctx.channel = expected_channel.clone();
    ctx.oci_image = expected_oci_image.clone();
    ctx.installation_id = configured_installation_id.clone();
    ctx.plan_id = requested_plan_id.clone();
    ctx.wave_id = requested_wave_id.clone();

    if server_require_signature && binding.require_signature == Some(false) {
        ctx.record_step(
            "validate_apollo_binding",
            "blocked",
            json!({
                "server_require_signature": true,
                "requested_require_signature": false
            }),
        );
        return Ok(ctx.into_blocked(
            "conflicting_signature_policy",
            "Server policy requires signed Apollo releases; apollo.require_signature=false is not permitted",
        ));
    }
    let require_signature = server_require_signature || binding.require_signature.unwrap_or(false);

    let Some(raw_digest) = binding.archive_digest.as_deref() else {
        ctx.record_step(
            "validate_apollo_binding",
            "blocked",
            json!({ "missing": "archive_digest" }),
        );
        return Ok(ctx.into_blocked(
            "missing_apollo_artifact_digest",
            "Apollo runtime rollout requires automation_policy.apollo.archive_digest",
        ));
    };
    let expected_digest = raw_digest.trim().to_ascii_lowercase();
    ctx.release_digest = Some(expected_digest.clone());
    if !is_valid_sha256_hex(&expected_digest) {
        ctx.record_step(
            "validate_apollo_binding",
            "blocked",
            json!({ "archive_digest": expected_digest }),
        );
        return Ok(ctx.into_blocked(
            "invalid_apollo_archive_digest",
            format!("Apollo archive_digest '{raw_digest}' is not a valid 64-hex SHA-256 digest"),
        ));
    }

    let timeout_seconds = non_empty_env(lookup, "MDN_AGENTS_APOLLO_TIMEOUT_SECONDS")
        .or_else(|| non_empty_env(lookup, "MDN_AGENTS_AGENT_RELEASE_TIMEOUT_SECONDS"))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|seconds| (1..=120).contains(seconds))
        .unwrap_or(15);
    let token = non_empty_env(lookup, "MDN_AGENTS_APOLLO_HUB_TOKEN")
        .or_else(|| non_empty_env(lookup, "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_TOKEN"));
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_seconds))
        .build()?;

    // Step 1: Verify release exists in Apollo Hub catalog (`GET /api/v1/releases`)
    let releases_url = apollo_url_with_segments(&hub_base, &["api", "v1", "releases"])?;
    let releases_response = apollo_auth_request(client.get(releases_url), token.as_deref())
        .send()
        .await?;
    let (releases_status, releases_body) =
        apollo_json_response(releases_response, "Apollo Hub GET /api/v1/releases").await?;
    if !releases_status.is_success() {
        return Err(AppError::bad_request(format!(
            "Apollo Hub GET /api/v1/releases failed with status {releases_status}: {}",
            apollo_error_message(&releases_body, releases_status)
        )));
    }
    let releases_array = releases_body.as_array().ok_or_else(|| AppError {
        status: axum::http::StatusCode::BAD_GATEWAY,
        message: "Apollo Hub GET /api/v1/releases must return a JSON array".to_string(),
        execution_outcome_known: false,
        execution_retry_safe: false,
    })?;
    let hub_release = releases_array
        .iter()
        .filter_map(parse_apollo_hub_release)
        .find(|item| constant_time_digest_eq(&item.archive_digest, &expected_digest));

    let Some(hub_release) = hub_release else {
        ctx.record_step(
            "verify_hub_release",
            "blocked",
            json!({
                "route": "GET /api/v1/releases",
                "expected_digest": expected_digest,
                "catalog_count": releases_array.len()
            }),
        );
        return Ok(ctx.into_blocked(
            "release_not_found",
            format!(
                "Apollo Hub catalog does not contain release with archiveDigest '{expected_digest}'"
            ),
        ));
    };

    ctx.solution = Some(hub_release.solution.clone());
    ctx.solution_version = Some(hub_release.solution_version.clone());
    ctx.product_kind = Some(hub_release.kind.clone());
    ctx.channel = hub_release.channel.clone();
    ctx.oci_image = hub_release.oci_image.clone();
    ctx.release_signed = Some(hub_release.signed);
    ctx.release_recalled = Some(hub_release.recalled);
    if binding.rollout_scope.is_none() && is_apollo_addon_kind(&hub_release.kind) {
        ctx.rollout_scope = "pack_artifact".to_string();
    }

    if hub_release.recalled {
        let recall_detail = hub_release
            .recall_reason
            .as_deref()
            .unwrap_or("recalled in Apollo Hub");
        ctx.record_step(
            "verify_hub_release",
            "blocked",
            json!({ "recalled": true, "recall_reason": recall_detail }),
        );
        return Ok(ctx.into_blocked(
            "release_recalled",
            format!("Apollo Hub release '{expected_digest}' is recalled: {recall_detail}"),
        ));
    }
    if require_signature && !hub_release.signed {
        ctx.record_step(
            "verify_hub_release",
            "blocked",
            json!({ "signed": false, "require_signature": true }),
        );
        return Ok(ctx.into_blocked(
            "release_unsigned",
            format!(
                "Apollo Hub release '{}@{}' ({expected_digest}) is not signed",
                hub_release.solution, hub_release.solution_version
            ),
        ));
    }
    if let Some(expected_sol) = expected_solution.as_deref()
        && hub_release.solution != expected_sol
    {
        ctx.record_step(
            "verify_hub_release",
            "blocked",
            json!({
                "expected_solution": expected_sol,
                "hub_solution": hub_release.solution
            }),
        );
        return Ok(ctx.into_blocked(
            "release_solution_mismatch",
            format!(
                "Apollo Hub release '{expected_digest}' belongs to solution '{}', expected '{expected_sol}'",
                hub_release.solution
            ),
        ));
    }
    if let Some(expected_ver) = expected_solution_version.as_deref()
        && hub_release.solution_version != expected_ver
    {
        ctx.record_step(
            "verify_hub_release",
            "blocked",
            json!({
                "expected_solution_version": expected_ver,
                "hub_solution_version": hub_release.solution_version
            }),
        );
        return Ok(ctx.into_blocked(
            "release_version_mismatch",
            format!(
                "Apollo Hub release '{expected_digest}' has solutionVersion '{}', expected '{expected_ver}'",
                hub_release.solution_version
            ),
        ));
    }
    if let Some(expected_k) = expected_kind.as_deref()
        && hub_release.kind != expected_k
    {
        ctx.record_step(
            "verify_hub_release",
            "blocked",
            json!({ "expected_kind": expected_k, "hub_kind": hub_release.kind }),
        );
        return Ok(ctx.into_blocked(
            "release_kind_mismatch",
            format!(
                "Apollo Hub release '{expected_digest}' has kind '{}', expected '{expected_k}'",
                hub_release.kind
            ),
        ));
    }
    if let Some(expected_oci) = expected_oci_image.as_deref()
        && hub_release.oci_image.as_deref() != Some(expected_oci)
    {
        ctx.record_step(
            "verify_hub_release",
            "blocked",
            json!({
                "expected_oci_image": expected_oci,
                "hub_oci_image": hub_release.oci_image
            }),
        );
        return Ok(ctx.into_blocked(
            "release_oci_image_mismatch",
            format!(
                "Apollo Hub release '{expected_digest}' ociImage mismatch: expected '{expected_oci}'"
            ),
        ));
    }
    if let Some(expected_ch) = expected_channel.as_deref()
        && hub_release.channel.as_deref() != Some(expected_ch)
    {
        ctx.record_step(
            "verify_hub_release",
            "blocked",
            json!({
                "expected_channel": expected_ch,
                "hub_channel": hub_release.channel
            }),
        );
        return Ok(ctx.into_blocked(
            "release_channel_mismatch",
            format!(
                "Apollo Hub release '{expected_digest}' channel '{}' does not match expected '{expected_ch}'",
                hub_release.channel.as_deref().unwrap_or("none")
            ),
        ));
    }

    ctx.record_step(
        "verify_hub_release",
        "ok",
        json!({
            "route": "GET /api/v1/releases",
            "solution": hub_release.solution,
            "solution_version": hub_release.solution_version,
            "kind": hub_release.kind,
            "channel": hub_release.channel,
            "archive_digest": hub_release.archive_digest,
            "signed": hub_release.signed,
            "evolve_provenance": hub_release.evolve_provenance,
        }),
    );

    // Step 1b: Verify Evolve candidate provenance on Hub catalog, signature envelope & archive manifest (fail-closed)
    let provenance_expectation = if let Some(expected_prov) = expected_provenance {
        Some(ArchiveProvenanceExpectation::Full(expected_prov))
    } else {
        expected_candidate_hex
            .as_deref()
            .map(ArchiveProvenanceExpectation::CandidateDigestOnly)
    };
    if let Some(expectation) = provenance_expectation {
        if hub_release.raw_top_evolve_provenance_present
            && hub_release.top_evolve_provenance.is_none()
        {
            ctx.record_step(
                "verify_evolve_provenance",
                "blocked",
                json!({ "source": "hub_catalog", "blocked_reason": "invalid_evolve_provenance" }),
            );
            return Ok(ctx.into_blocked(
                "invalid_evolve_provenance",
                format!(
                    "Apollo Hub release '{expected_digest}' contains malformed top-level evolve_provenance"
                ),
            ));
        }
        if hub_release.raw_signature_evolve_provenance_present
            && hub_release.signature_evolve_provenance.is_none()
        {
            ctx.record_step(
                "verify_evolve_provenance",
                "blocked",
                json!({ "source": "hub_signature", "blocked_reason": "invalid_evolve_provenance" }),
            );
            return Ok(ctx.into_blocked(
                "invalid_evolve_provenance",
                format!(
                    "Apollo Hub release '{expected_digest}' signature envelope contains malformed evolve_provenance"
                ),
            ));
        }

        let verify_prov = |observed: &ApolloEvolveProvenance,
                           label: &str|
         -> Result<(), (&'static str, String)> {
            match expectation {
                ArchiveProvenanceExpectation::Full(expected_prov) => {
                    verify_evolve_provenance_matches(observed, expected_prov, label)
                }
                ArchiveProvenanceExpectation::CandidateDigestOnly(expected_cand_hex) => {
                    if !constant_time_digest_eq(&observed.candidate_digest, expected_cand_hex) {
                        return Err((
                            "evolve_provenance_mismatch",
                            format!(
                                "{label} candidate_digest '{}' does not match expected '{expected_cand_hex}'",
                                observed.candidate_digest
                            ),
                        ));
                    }
                    Ok(())
                }
            }
        };

        // Unconditionally enforce signed `evolve_provenance` whenever `require_signature=true`:
        // NEVER fall back to an unsigned catalog or unsigned archive manifest!
        if require_signature {
            let Some(sig_prov) = hub_release.signature_evolve_provenance.as_ref() else {
                ctx.record_step(
                    "verify_evolve_provenance",
                    "blocked",
                    json!({
                        "source": "hub_signature",
                        "blocked_reason": "evolve_provenance_unsigned",
                        "has_signature_object": hub_release.has_signature_object,
                    }),
                );
                return Ok(ctx.into_blocked(
                    "evolve_provenance_unsigned",
                    format!(
                        "Apollo Hub release '{expected_digest}' signature envelope does not sign evolve_provenance"
                    ),
                ));
            };
            if let Err((code, msg)) = verify_prov(sig_prov, "Apollo Hub signed attestation") {
                ctx.record_step(
                    "verify_evolve_provenance",
                    "blocked",
                    json!({ "source": "hub_signature", "blocked_reason": code, "detail": msg }),
                );
                return Ok(ctx.into_blocked(code, msg));
            }
        } else if let Some(sig_prov) = hub_release.signature_evolve_provenance.as_ref()
            && let Err((code, msg)) = verify_prov(sig_prov, "Apollo Hub signed attestation")
        {
            ctx.record_step(
                "verify_evolve_provenance",
                "blocked",
                json!({ "source": "hub_signature", "blocked_reason": code, "detail": msg }),
            );
            return Ok(ctx.into_blocked(code, msg));
        }

        if let Some(top_prov) = hub_release.top_evolve_provenance.as_ref()
            && let Err((code, msg)) = verify_prov(top_prov, "Apollo Hub release")
        {
            ctx.record_step(
                "verify_evolve_provenance",
                "blocked",
                json!({ "source": "hub_catalog", "blocked_reason": code, "detail": msg }),
            );
            return Ok(ctx.into_blocked(code, msg));
        }

        let hub_provenance_verified = hub_release.top_evolve_provenance.is_some()
            || hub_release.signature_evolve_provenance.is_some();

        // Probe `GET /api/v1/artifacts/{expected_digest}` when available to independently verify
        // the archive tarball's inner manifest with strict bounded size, multi-member gzip,
        // typeflag allowlist, and path-traversal checks.
        let artifact_url =
            apollo_url_with_segments(&hub_base, &["api", "v1", "artifacts", &expected_digest])?;
        let artifact_resp = apollo_auth_request(client.get(artifact_url), token.as_deref())
            .send()
            .await?;
        let artifact_status = artifact_resp.status();
        let mut archive_manifest_evidence = Value::Null;
        if artifact_status.is_success() {
            let archive_bytes = match read_bounded_response_bytes(
                artifact_resp,
                MAX_APOLLO_ARCHIVE_COMPRESSED_BYTES,
            )
            .await
            {
                Ok(bytes) => bytes,
                Err((code, msg)) => {
                    ctx.record_step(
                        "verify_evolve_provenance",
                        "blocked",
                        json!({ "source": "archive_download", "blocked_reason": code, "detail": msg }),
                    );
                    return Ok(ctx.into_blocked(code, msg));
                }
            };
            match verify_archive_bytes_provenance_inner(
                &archive_bytes,
                &expected_digest,
                expectation,
            ) {
                Ok(evidence) => {
                    archive_manifest_evidence = evidence;
                }
                Err((code, msg)) => {
                    ctx.record_step(
                        "verify_evolve_provenance",
                        "blocked",
                        json!({ "source": "archive_manifest", "blocked_reason": code, "detail": msg }),
                    );
                    return Ok(ctx.into_blocked(code, msg));
                }
            }
        } else if !hub_provenance_verified
            || !matches!(
                artifact_status,
                reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::METHOD_NOT_ALLOWED
            )
        {
            let blocked_code = if !hub_provenance_verified {
                "evolve_provenance_missing"
            } else {
                "archive_verification_failed"
            };
            let msg = if !hub_provenance_verified {
                format!(
                    "Apollo Hub release '{expected_digest}' lacks evolve_provenance and GET /api/v1/artifacts/{expected_digest} returned HTTP {artifact_status}"
                )
            } else {
                format!(
                    "Apollo Hub GET /api/v1/artifacts/{expected_digest} returned unexpected HTTP {artifact_status}"
                )
            };
            ctx.record_step(
                "verify_evolve_provenance",
                "blocked",
                json!({ "blocked_reason": blocked_code, "http_status": artifact_status.as_u16() }),
            );
            return Ok(ctx.into_blocked(blocked_code, msg));
        }

        ctx.provenance_verified = true;
        let (cand_digest_out, prop_out, eval_out) = match expectation {
            ArchiveProvenanceExpectation::Full(expected_prov) => (
                expected_prov.candidate_digest.as_str(),
                Some(expected_prov.proposal_id.as_str()),
                Some(expected_prov.eval_run_id.as_str()),
            ),
            ArchiveProvenanceExpectation::CandidateDigestOnly(cand_hex) => (cand_hex, None, None),
        };
        ctx.record_step(
            "verify_evolve_provenance",
            "ok",
            json!({
                "hub_provenance_verified": hub_provenance_verified,
                "hub_signature_provenance_verified": hub_release.signature_evolve_provenance.is_some(),
                "archive_manifest_verified": !archive_manifest_evidence.is_null(),
                "archive_manifest": archive_manifest_evidence,
                "candidate_digest": cand_digest_out,
                "proposal_id": prop_out,
                "eval_run_id": eval_out,
            }),
        );
    }

    if create_wave
        && (is_apollo_addon_kind(&hub_release.kind) || ctx.rollout_scope == "pack_artifact")
    {
        ctx.record_step(
            "validate_wave_policy",
            "blocked",
            json!({
                "kind": hub_release.kind,
                "rollout_scope": ctx.rollout_scope,
                "solution": hub_release.solution,
                "create_wave": true,
            }),
        );
        let reason = format!(
            "Apollo Hub waves do not support addon kind '{}' (rollout_scope '{}') for solution '{}'; use sync_desired: true (PUT /api/v1/installations/:id/overlay) instead of create_wave: true",
            hub_release.kind, ctx.rollout_scope, hub_release.solution
        );
        return Ok(ctx.into_blocked("addon_wave_not_supported", reason));
    }
    if let Some(requested_wave_solution) = binding.wave_solution.as_deref()
        && requested_wave_solution != hub_release.solution
    {
        ctx.record_step(
            "validate_wave_policy",
            "blocked",
            json!({
                "wave_solution": requested_wave_solution,
                "hub_solution": hub_release.solution,
            }),
        );
        return Ok(ctx.into_blocked(
            "conflicting_wave_solution",
            format!(
                "apollo.wave_solution '{requested_wave_solution}' must match Apollo Hub release solution '{}'; cross-solution wave targeting is forbidden",
                hub_release.solution
            ),
        ));
    }

    // Step 2: Inspect target installation in Apollo Hub (`GET /api/v1/installations`)
    let installations_url = apollo_url_with_segments(&hub_base, &["api", "v1", "installations"])?;
    let mut installations_req =
        apollo_auth_request(client.get(installations_url), token.as_deref());
    if let Some(customer) = binding.customer.as_deref() {
        installations_req = installations_req.query(&[("customer", customer)]);
    }
    let installations_response = installations_req.send().await?;
    let (installations_status, installations_body) = apollo_json_response(
        installations_response,
        "Apollo Hub GET /api/v1/installations",
    )
    .await?;
    if !installations_status.is_success() {
        return Err(AppError::bad_request(format!(
            "Apollo Hub GET /api/v1/installations failed with status {installations_status}: {}",
            apollo_error_message(&installations_body, installations_status)
        )));
    }
    let installations_array = installations_body.as_array().ok_or_else(|| AppError {
        status: axum::http::StatusCode::BAD_GATEWAY,
        message: "Apollo Hub GET /api/v1/installations must return a JSON array".to_string(),
        execution_outcome_known: false,
        execution_retry_safe: false,
    })?;
    let parsed_installations: Vec<ApolloHubInstallation> = installations_array
        .iter()
        .filter_map(parse_apollo_hub_installation)
        .collect();

    let mut installation = if let Some(target_id) = configured_installation_id.as_deref() {
        match parsed_installations
            .into_iter()
            .find(|item| item.installation_id == target_id)
        {
            Some(found) => found,
            None => {
                ctx.record_step(
                    "resolve_installation",
                    "blocked",
                    json!({
                        "route": "GET /api/v1/installations",
                        "installation_id": target_id
                    }),
                );
                return Ok(ctx.into_blocked(
                    "installation_not_found",
                    format!("Apollo Hub does not have target installation '{target_id}'"),
                ));
            }
        }
    } else {
        let filter_solution = !is_apollo_addon_kind(&hub_release.kind);
        let mut exact_matches: Vec<ApolloHubInstallation> = parsed_installations
            .iter()
            .filter(|item| {
                stage_matches_environment(item.stage.as_deref(), &spec.environment, false)
                    && (!filter_solution
                        || item.desired_solution.as_deref() == Some(hub_release.solution.as_str()))
            })
            .cloned()
            .collect();
        if exact_matches.is_empty() {
            exact_matches = parsed_installations
                .into_iter()
                .filter(|item| {
                    stage_matches_environment(item.stage.as_deref(), &spec.environment, true)
                        && (!filter_solution
                            || item.desired_solution.as_deref()
                                == Some(hub_release.solution.as_str()))
                })
                .collect();
        }
        match exact_matches.len() {
            0 => {
                ctx.record_step(
                    "resolve_installation",
                    "blocked",
                    json!({
                        "route": "GET /api/v1/installations",
                        "environment": spec.environment
                    }),
                );
                return Ok(ctx.into_blocked(
                    "installation_not_found",
                    format!(
                        "No Apollo Hub installation matched environment '{}'; configure apollo.installation_id or MDN_AGENTS_APOLLO_ENVIRONMENT_INSTALLATIONS",
                        spec.environment
                    ),
                ));
            }
            1 => exact_matches.remove(0),
            count => {
                ctx.record_step(
                    "resolve_installation",
                    "blocked",
                    json!({
                        "route": "GET /api/v1/installations",
                        "environment": spec.environment,
                        "matched_count": count
                    }),
                );
                return Ok(ctx.into_blocked(
                    "ambiguous_installation_target",
                    format!(
                        "Environment '{}' matched {count} Apollo Hub installations; specify apollo.installation_id or MDN_AGENTS_APOLLO_ENVIRONMENT_INSTALLATIONS",
                        spec.environment
                    ),
                ));
            }
        }
    };

    ctx.installation_id = Some(installation.installation_id.clone());
    let mut artifact_readback =
        extract_actual_artifact_readback(&installation, &hub_release.solution, &hub_release.kind);
    ctx.actual_digest = artifact_readback.digest.clone();
    ctx.health_status = installation.health_status.clone();
    ctx.readback = Some(build_apollo_readback_snapshot(
        &installation,
        &artifact_readback,
        requested_at,
    ));
    ctx.record_step(
        "resolve_installation",
        "ok",
        json!({
            "route": "GET /api/v1/installations",
            "installation_id": installation.installation_id,
            "stage": installation.stage,
            "channel": installation.channel,
            "drift": installation.drift,
        }),
    );

    // Step 2b (optional): Bind desired target in Apollo Hub when explicitly requested (`sync_desired`)
    if sync_desired && artifact_readback.digest.as_deref() != Some(expected_digest.as_str()) {
        if is_apollo_addon_kind(&hub_release.kind) {
            if installation.desired_overlay_digest.as_deref() != Some(expected_digest.as_str()) {
                let overlay_url = apollo_url_with_segments(
                    &hub_base,
                    &[
                        "api",
                        "v1",
                        "installations",
                        &installation.installation_id,
                        "overlay",
                    ],
                )?;
                let overlay_resp = apollo_auth_request(client.put(overlay_url), token.as_deref())
                    .json(&json!({ "overlayDigest": expected_digest }))
                    .send()
                    .await?;
                let (overlay_status, overlay_body) = apollo_json_response(
                    overlay_resp,
                    "Apollo Hub PUT /api/v1/installations/:id/overlay",
                )
                .await?;
                if overlay_status == reqwest::StatusCode::BAD_REQUEST {
                    let err_msg = apollo_error_message(&overlay_body, overlay_status);
                    ctx.record_step(
                        "sync_desired_target",
                        "blocked",
                        json!({
                            "route": "PUT /api/v1/installations/:id/overlay",
                            "error": err_msg
                        }),
                    );
                    return Ok(ctx.into_blocked("desired_target_rejected", err_msg));
                }
                if !overlay_status.is_success() {
                    return Err(AppError::bad_request(format!(
                        "Apollo Hub PUT /api/v1/installations/:id/overlay failed with status {overlay_status}: {}",
                        apollo_error_message(&overlay_body, overlay_status)
                    )));
                }
                if let Some(updated) = parse_apollo_hub_installation(&overlay_body) {
                    installation = updated;
                    artifact_readback = extract_actual_artifact_readback(
                        &installation,
                        &hub_release.solution,
                        &hub_release.kind,
                    );
                    ctx.actual_digest = artifact_readback.digest.clone();
                    ctx.health_status = installation.health_status.clone();
                    ctx.readback = Some(build_apollo_readback_snapshot(
                        &installation,
                        &artifact_readback,
                        requested_at,
                    ));
                }
                ctx.record_step(
                    "sync_desired_target",
                    "updated",
                    json!({
                        "route": "PUT /api/v1/installations/:id/overlay",
                        "installation_id": installation.installation_id,
                        "desired_overlay_digest": expected_digest,
                    }),
                );
            }
        } else if !is_apollo_addon_kind(&hub_release.kind)
            && installation.desired_solution.as_deref() == Some(hub_release.solution.as_str())
        {
            let needs_desired_update = installation.desired_archive_digest.as_deref()
                != Some(expected_digest.as_str())
                || installation.desired_solution_version.as_deref()
                    != Some(hub_release.solution_version.as_str());
            if needs_desired_update {
                let desired_url = apollo_url_with_segments(
                    &hub_base,
                    &[
                        "api",
                        "v1",
                        "installations",
                        &installation.installation_id,
                        "desired",
                    ],
                )?;
                let mut desired_payload = json!({
                    "desiredSolutionVersion": hub_release.solution_version,
                    "desiredArchiveDigest": expected_digest,
                });
                if let (Some(obj), Some(cand_hex)) = (
                    desired_payload.as_object_mut(),
                    expected_candidate_hex.as_deref(),
                ) {
                    obj.insert("expected_candidate_digest".to_string(), json!(cand_hex));
                }
                let desired_resp = apollo_auth_request(client.put(desired_url), token.as_deref())
                    .json(&desired_payload)
                    .send()
                    .await?;
                let (desired_status, desired_body) = apollo_json_response(
                    desired_resp,
                    "Apollo Hub PUT /api/v1/installations/:id/desired",
                )
                .await?;
                if matches!(
                    desired_status,
                    reqwest::StatusCode::BAD_REQUEST | reqwest::StatusCode::CONFLICT
                ) {
                    let err_msg = apollo_error_message(&desired_body, desired_status);
                    let blocked_code = if desired_status == reqwest::StatusCode::CONFLICT
                        || err_msg.contains("candidate_digest")
                    {
                        "expected_candidate_digest_mismatch"
                    } else {
                        "desired_target_rejected"
                    };
                    ctx.record_step(
                        "sync_desired_target",
                        "blocked",
                        json!({
                            "route": "PUT /api/v1/installations/:id/desired",
                            "http_status": desired_status.as_u16(),
                            "error": err_msg
                        }),
                    );
                    return Ok(ctx.into_blocked(blocked_code, err_msg));
                }
                if !desired_status.is_success() {
                    return Err(AppError::bad_request(format!(
                        "Apollo Hub PUT /api/v1/installations/:id/desired failed with status {desired_status}: {}",
                        apollo_error_message(&desired_body, desired_status)
                    )));
                }
                if let Some(updated) = parse_apollo_hub_installation(&desired_body) {
                    installation = updated;
                    artifact_readback = extract_actual_artifact_readback(
                        &installation,
                        &hub_release.solution,
                        &hub_release.kind,
                    );
                    ctx.actual_digest = artifact_readback.digest.clone();
                    ctx.health_status = installation.health_status.clone();
                    ctx.readback = Some(build_apollo_readback_snapshot(
                        &installation,
                        &artifact_readback,
                        requested_at,
                    ));
                }
                ctx.record_step(
                    "sync_desired_target",
                    "updated",
                    json!({
                        "route": "PUT /api/v1/installations/:id/desired",
                        "installation_id": installation.installation_id,
                        "desired_solution_version": hub_release.solution_version,
                        "desired_archive_digest": expected_digest,
                    }),
                );
            }
        } else {
            ctx.record_step(
                "sync_desired_target",
                "skipped",
                json!({ "reason": "different_base_solution" }),
            );
        }
    }

    // Step 3: Solve rollout plan (`POST /api/v1/solve`) and correlate waves/change requests
    let solve_url = apollo_url_with_segments(&hub_base, &["api", "v1", "solve"])?;
    let solve_resp = apollo_auth_request(client.post(solve_url), token.as_deref())
        .json(&json!({
            "installationId": installation.installation_id,
            "targetProduct": hub_release.solution,
            "targetVersion": hub_release.solution_version,
            "targetDigest": expected_digest,
        }))
        .send()
        .await?;
    let (solve_status, solve_body) =
        apollo_json_response(solve_resp, "Apollo Hub POST /api/v1/solve").await?;
    if solve_status == reqwest::StatusCode::BAD_REQUEST {
        let err_msg = apollo_error_message(&solve_body, solve_status);
        ctx.record_step(
            "solve_rollout_plan",
            "blocked",
            json!({ "route": "POST /api/v1/solve", "error": err_msg }),
        );
        return Ok(ctx.into_blocked("rollout_plan_rejected", err_msg));
    }
    if !solve_status.is_success() {
        return Err(AppError::bad_request(format!(
            "Apollo Hub POST /api/v1/solve failed with status {solve_status}: {}",
            apollo_error_message(&solve_body, solve_status)
        )));
    }
    let solved_plan_digest = solve_body
        .get("planDigest")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let solve_up_to_date = solve_body
        .get("upToDate")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let solve_step_count = solve_body
        .get("steps")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);
    ctx.plan_digest = solved_plan_digest.clone();
    if ctx.plan_id.is_none() {
        ctx.plan_id = solved_plan_digest.clone();
    }
    ctx.record_step(
        "solve_rollout_plan",
        "ok",
        json!({
            "route": "POST /api/v1/solve",
            "plan_digest": solved_plan_digest,
            "up_to_date": solve_up_to_date,
            "step_count": solve_step_count,
        }),
    );

    // Inspect Apollo waves (`GET /api/v1/waves`) to bind rollout wave correlation & catch halted waves
    let waves_url = apollo_url_with_segments(&hub_base, &["api", "v1", "waves"])?;
    let waves_resp = apollo_auth_request(client.get(waves_url), token.as_deref())
        .send()
        .await?;
    let (waves_status, waves_body) =
        apollo_json_response(waves_resp, "Apollo Hub GET /api/v1/waves").await?;
    let waves_list: Vec<Value> = if waves_status.is_success() {
        waves_body
            .as_array()
            .ok_or_else(|| AppError {
                status: axum::http::StatusCode::BAD_GATEWAY,
                message: "Apollo Hub GET /api/v1/waves must return a JSON array".to_string(),
                execution_outcome_known: false,
                execution_retry_safe: false,
            })?
            .clone()
    } else if waves_status == reqwest::StatusCode::NOT_FOUND
        && requested_wave_id.is_none()
        && binding.verify_wave != Some(true)
        && !create_wave
    {
        Vec::new()
    } else {
        return Err(AppError::bad_request(format!(
            "Apollo Hub GET /api/v1/waves failed with status {waves_status}: {}",
            apollo_error_message(&waves_body, waves_status)
        )));
    };

    let mut matched_wave: Option<Value> = if let Some(target_wave_id) = requested_wave_id.as_deref()
    {
        match waves_list
            .iter()
            .find(|wave| wave.get("id").and_then(Value::as_str) == Some(target_wave_id))
            .cloned()
        {
            Some(wave) => Some(wave),
            None => {
                ctx.record_step(
                    "correlate_wave",
                    "blocked",
                    json!({ "route": "GET /api/v1/waves", "wave_id": target_wave_id }),
                );
                return Ok(ctx.into_blocked(
                    "wave_not_found",
                    format!("Apollo Hub wave '{target_wave_id}' was not found"),
                ));
            }
        }
    } else if let Some(target_plan_id) = requested_plan_id.as_deref() {
        waves_list
            .iter()
            .find(|wave| wave.get("id").and_then(Value::as_str) == Some(target_plan_id))
            .cloned()
            .or_else(|| {
                waves_list
                    .iter()
                    .find(|wave| {
                        wave_matches_target(wave, &expected_digest, &installation.installation_id)
                    })
                    .cloned()
            })
    } else {
        waves_list
            .iter()
            .find(|wave| wave_matches_target(wave, &expected_digest, &installation.installation_id))
            .cloned()
    };

    if create_wave
        && matched_wave.is_none()
        && artifact_readback.digest.as_deref() != Some(expected_digest.as_str())
    {
        if is_apollo_addon_kind(&hub_release.kind) || ctx.rollout_scope == "pack_artifact" {
            ctx.record_step(
                "create_wave",
                "blocked",
                json!({
                    "route": "POST /api/v1/waves",
                    "kind": hub_release.kind,
                    "rollout_scope": ctx.rollout_scope,
                    "solution": hub_release.solution,
                }),
            );
            let reason = format!(
                "Apollo Hub waves do not support addon kind '{}' (rollout_scope '{}') for solution '{}'; use sync_desired: true (PUT /api/v1/installations/:id/overlay) instead of create_wave: true",
                hub_release.kind, ctx.rollout_scope, hub_release.solution
            );
            return Ok(ctx.into_blocked("addon_wave_not_supported", reason));
        }
        let create_wave_url = apollo_url_with_segments(&hub_base, &["api", "v1", "waves"])?;
        let wave_solution = hub_release.solution.as_str();
        let mut wave_payload = json!({
            "solution": wave_solution,
            "solutionVersion": hub_release.solution_version,
            "archiveDigest": expected_digest,
        });
        if let Some(obj) = wave_payload.as_object_mut() {
            if let Some(channel) = installation.channel.as_deref() {
                obj.insert("channel".to_string(), json!(channel));
            }
            if let Some(stage) = installation.stage.as_deref() {
                obj.insert("stage".to_string(), json!(stage));
            }
            if let Some(cand_hex) = expected_candidate_hex.as_deref() {
                obj.insert("expected_candidate_digest".to_string(), json!(cand_hex));
            }
        }
        let create_wave_resp = apollo_auth_request(client.post(create_wave_url), token.as_deref())
            .json(&wave_payload)
            .send()
            .await?;
        let (create_wave_status, create_wave_body) =
            apollo_json_response(create_wave_resp, "Apollo Hub POST /api/v1/waves").await?;
        if matches!(
            create_wave_status,
            reqwest::StatusCode::BAD_REQUEST | reqwest::StatusCode::CONFLICT
        ) {
            let err_msg = apollo_error_message(&create_wave_body, create_wave_status);
            let blocked_code = if create_wave_status == reqwest::StatusCode::CONFLICT
                || err_msg.contains("candidate_digest")
            {
                "expected_candidate_digest_mismatch"
            } else {
                "wave_creation_rejected"
            };
            ctx.record_step(
                "create_wave",
                "blocked",
                json!({
                    "route": "POST /api/v1/waves",
                    "solution": wave_solution,
                    "http_status": create_wave_status.as_u16(),
                    "error": err_msg
                }),
            );
            return Ok(ctx.into_blocked(blocked_code, err_msg));
        }
        if !create_wave_status.is_success() {
            return Err(AppError::bad_request(format!(
                "Apollo Hub POST /api/v1/waves failed with status {create_wave_status}: {}",
                apollo_error_message(&create_wave_body, create_wave_status)
            )));
        }
        ctx.record_step(
            "create_wave",
            "created",
            json!({
                "route": "POST /api/v1/waves",
                "solution": wave_solution,
                "wave_id": create_wave_body.get("id").and_then(Value::as_str),
                "state": create_wave_body.get("state").and_then(Value::as_str),
            }),
        );
        matched_wave = Some(create_wave_body);
    }

    let mut matched_plan_by_wave = false;
    if let Some(wave) = matched_wave.as_ref() {
        let wave_id = wave.get("id").and_then(Value::as_str).map(str::to_string);
        let wave_digest = wave
            .get("archiveDigest")
            .and_then(Value::as_str)
            .map(|value| value.trim().to_ascii_lowercase());
        let wave_state = wave
            .get("state")
            .and_then(Value::as_str)
            .map(str::to_string);
        let wave_halt_reason = wave
            .get("haltReason")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        ctx.wave_id = wave_id.clone();
        ctx.wave_state = wave_state.clone();
        if let Some(id) = wave_id.as_deref()
            && (requested_plan_id.is_none() || requested_plan_id.as_deref() == Some(id))
        {
            ctx.plan_id = Some(id.to_string());
            if requested_plan_id.as_deref() == Some(id) {
                matched_plan_by_wave = true;
            }
        }
        if wave_digest.as_deref() != Some(expected_digest.as_str()) {
            ctx.record_step(
                "correlate_wave",
                "blocked",
                json!({
                    "wave_id": wave_id,
                    "wave_digest": wave_digest,
                    "expected_digest": expected_digest,
                }),
            );
            return Ok(ctx.into_blocked(
                "wave_digest_mismatch",
                format!(
                    "Apollo wave '{}' targets digest '{}', expected '{expected_digest}'",
                    wave_id.as_deref().unwrap_or("unknown"),
                    wave_digest.as_deref().unwrap_or("none")
                ),
            ));
        }
        let wave_target = wave
            .get("targets")
            .and_then(Value::as_array)
            .and_then(|targets| {
                targets.iter().find(|target| {
                    target.get("installationId").and_then(Value::as_str)
                        == Some(installation.installation_id.as_str())
                })
            });
        let Some(wave_target) = wave_target else {
            ctx.record_step(
                "correlate_wave",
                "blocked",
                json!({
                    "wave_id": wave_id,
                    "installation_id": installation.installation_id,
                }),
            );
            return Ok(ctx.into_blocked(
                "wave_installation_not_targeted",
                format!(
                    "Apollo wave '{}' does not target installation '{}'",
                    wave_id.as_deref().unwrap_or("unknown"),
                    installation.installation_id
                ),
            ));
        };
        if wave_state.as_deref() == Some("halted") {
            let detail = wave_halt_reason.as_deref().unwrap_or("halted");
            ctx.record_step(
                "correlate_wave",
                "blocked",
                json!({ "wave_id": wave_id, "state": "halted", "halt_reason": detail }),
            );
            return Ok(ctx.into_blocked(
                "wave_halted",
                format!(
                    "Apollo rollout wave '{}' is halted: {detail}",
                    wave_id.as_deref().unwrap_or("unknown")
                ),
            ));
        }
        let target_state = wave_target.get("state").and_then(Value::as_str);
        if target_state == Some("failed") {
            let detail = wave_target
                .get("detail")
                .and_then(Value::as_str)
                .unwrap_or("wave target failed");
            ctx.record_step(
                "correlate_wave",
                "blocked",
                json!({
                    "wave_id": wave_id,
                    "installation_id": installation.installation_id,
                    "target_state": "failed",
                    "detail": detail,
                }),
            );
            return Ok(ctx.into_blocked(
                "wave_target_failed",
                format!(
                    "Apollo wave '{}' target '{}' failed: {detail}",
                    wave_id.as_deref().unwrap_or("unknown"),
                    installation.installation_id
                ),
            ));
        }
        ctx.record_step(
            "correlate_wave",
            "ok",
            json!({
                "route": "GET /api/v1/waves",
                "wave_id": wave_id,
                "state": wave_state,
                "target_state": target_state,
            }),
        );
    } else if binding.verify_wave == Some(true) {
        ctx.record_step(
            "correlate_wave",
            "blocked",
            json!({ "route": "GET /api/v1/waves", "found": false }),
        );
        return Ok(ctx.into_blocked(
            "wave_not_found",
            format!(
                "No Apollo rollout wave matched installation '{}' and archiveDigest '{expected_digest}'",
                installation.installation_id
            ),
        ));
    }

    // If an explicit `plan_id` was requested and did not match the wave ID or solved `planDigest`,
    // check Apollo Change Requests (`GET /api/v1/change-requests?installationId=...`) as well.
    if let Some(requested_plan) = requested_plan_id.as_deref() {
        let matched_solved = solved_plan_digest
            .as_deref()
            .is_some_and(|digest| digest.eq_ignore_ascii_case(requested_plan));
        if !matched_plan_by_wave && !matched_solved {
            let cr_url = apollo_url_with_segments(&hub_base, &["api", "v1", "change-requests"])?;
            let cr_resp = apollo_auth_request(client.get(cr_url), token.as_deref())
                .query(&[("installationId", installation.installation_id.as_str())])
                .send()
                .await?;
            let (cr_status, cr_body) =
                apollo_json_response(cr_resp, "Apollo Hub GET /api/v1/change-requests").await?;
            let matched_cr = if cr_status.is_success() {
                let requested_plan_lower = requested_plan.trim().to_ascii_lowercase();
                cr_body.as_array().and_then(|items| {
                    items.iter().find(|cr| {
                        let cr_installation = cr.get("installationId").and_then(Value::as_str);
                        if cr_installation
                            .is_some_and(|id| id != installation.installation_id.as_str())
                        {
                            return false;
                        }
                        let cr_digest = cr
                            .get("archiveDigest")
                            .and_then(Value::as_str)
                            .map(|v| v.trim().to_ascii_lowercase());
                        let cr_id = cr.get("id").and_then(Value::as_str);
                        let cr_plan = cr
                            .get("planDigest")
                            .and_then(Value::as_str)
                            .map(|v| v.trim().to_ascii_lowercase());
                        let matches_plan_digest =
                            cr_plan.as_deref() == Some(requested_plan_lower.as_str());
                        let matches_cr_id = cr_id == Some(requested_plan);
                        if matches_plan_digest {
                            cr_digest.as_deref() == Some(expected_digest.as_str())
                                || cr_digest.as_deref() == Some(requested_plan_lower.as_str())
                        } else if matches_cr_id {
                            cr_digest.as_deref() == Some(expected_digest.as_str())
                                || (cr_plan.is_some() && cr_digest == cr_plan)
                        } else {
                            false
                        }
                    })
                })
            } else if cr_status == reqwest::StatusCode::NOT_FOUND {
                None
            } else {
                return Err(AppError::bad_request(format!(
                    "Apollo Hub GET /api/v1/change-requests failed with status {cr_status}: {}",
                    apollo_error_message(&cr_body, cr_status)
                )));
            };

            let Some(matched_cr) = matched_cr else {
                ctx.record_step(
                    "correlate_plan",
                    "blocked",
                    json!({
                        "requested_plan_id": requested_plan,
                        "solved_plan_digest": solved_plan_digest,
                        "wave_id": ctx.wave_id,
                    }),
                );
                return Ok(ctx.into_blocked(
                    "plan_not_found_or_mismatched",
                    format!(
                        "Apollo plan_id '{requested_plan}' did not match solved planDigest, wave, or change request for installation '{}'",
                        installation.installation_id
                    ),
                ));
            };

            let cr_state = matched_cr
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            if matches!(cr_state, "rejected" | "expired") {
                ctx.record_step(
                    "correlate_plan",
                    "blocked",
                    json!({
                        "route": "GET /api/v1/change-requests",
                        "plan_id": requested_plan,
                        "change_request_state": cr_state,
                    }),
                );
                return Ok(ctx.into_blocked(
                    "change_request_not_approved",
                    format!("Apollo change request for plan '{requested_plan}' is '{cr_state}'"),
                ));
            }
            if installation.require_approval && cr_state != "approved" {
                ctx.record_step(
                    "correlate_plan",
                    "blocked",
                    json!({
                        "route": "GET /api/v1/change-requests",
                        "plan_id": requested_plan,
                        "change_request_state": cr_state,
                    }),
                );
                return Ok(ctx.into_blocked(
                    "change_request_pending_approval",
                    format!(
                        "Apollo installation '{}' requires an approved change request for plan '{requested_plan}' (current state: '{cr_state}')",
                        installation.installation_id
                    ),
                ));
            }
            ctx.record_step(
                "correlate_plan",
                "ok",
                json!({
                    "route": "GET /api/v1/change-requests",
                    "plan_id": requested_plan,
                    "change_request_state": cr_state,
                }),
            );
        }
    }

    // Step 4: Verify actual installation readback & health
    // For Evolve releases with candidate provenance, fetch authoritative single-installation
    // status via `GET /api/v1/installations/:id` (Apollo PR #14).
    if spec.has_evolve_identity() {
        let single_url = apollo_url_with_segments(
            &hub_base,
            &["api", "v1", "installations", &installation.installation_id],
        )?;
        let single_resp = apollo_auth_request(client.get(single_url), token.as_deref())
            .send()
            .await?;
        let (single_status, single_body) =
            apollo_json_response(single_resp, "Apollo Hub GET /api/v1/installations/:id").await?;
        if !single_status.is_success() {
            let err_msg = apollo_error_message(&single_body, single_status);
            ctx.record_step(
                "verify_installation_readback",
                "blocked",
                json!({
                    "route": "GET /api/v1/installations/:id",
                    "http_status": single_status.as_u16(),
                    "error": err_msg,
                }),
            );
            return Ok(ctx.into_blocked(
                "installation_readback_failed",
                format!(
                    "Apollo Hub GET /api/v1/installations/{} failed with status {single_status}: {err_msg}",
                    installation.installation_id
                ),
            ));
        }
        let Some(refreshed) = parse_apollo_hub_installation(&single_body) else {
            ctx.record_step(
                "verify_installation_readback",
                "blocked",
                json!({ "route": "GET /api/v1/installations/:id", "error": "invalid_payload" }),
            );
            return Ok(ctx.into_blocked(
                "installation_readback_failed",
                format!(
                    "Apollo Hub GET /api/v1/installations/{} returned malformed installation payload",
                    installation.installation_id
                ),
            ));
        };
        installation = refreshed;
        artifact_readback = extract_actual_artifact_readback(
            &installation,
            &hub_release.solution,
            &hub_release.kind,
        );
        ctx.actual_digest = artifact_readback.digest.clone();
        ctx.health_status = installation.health_status.clone();
        ctx.active_candidate_digest = installation.active_candidate_digest.clone();
        ctx.active_proposal_id = installation.active_proposal_id.clone();
        ctx.active_eval_run_id = installation.active_eval_run_id.clone();
        ctx.readback = Some(build_apollo_readback_snapshot(
            &installation,
            &artifact_readback,
            requested_at,
        ));
    }

    if installation.actual.is_none() {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({ "reason": "actual_state_missing" }),
        );
        return Ok(ctx.into_blocked(
            "installation_unreported",
            format!(
                "Apollo installation '{}' has not reported actual deployment state yet",
                installation.installation_id
            ),
        ));
    }

    if is_partial_rollback_readback(&installation) {
        let detail = installation
            .blocked_reason
            .as_deref()
            .unwrap_or("partial_rollback reported by Apollo installation");
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({
                "health_status": installation.health_status,
                "blocked_reason": detail,
                "drift": installation.drift,
            }),
        );
        return Ok(ctx.into_blocked(
            "installation_partial_rollback",
            format!(
                "Apollo installation '{}' reported partial_rollback: {detail}",
                installation.installation_id
            ),
        ));
    }

    if installation.desired_recalled || installation.drift.as_deref() == Some("recalled") {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({ "drift": installation.drift, "desired_recalled": installation.desired_recalled }),
        );
        return Ok(ctx.into_blocked(
            "installation_recalled",
            format!(
                "Apollo installation '{}' is in recalled state",
                installation.installation_id
            ),
        ));
    }

    if let Some(blocked) = installation.blocked_reason.as_deref() {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({
                "health_status": installation.health_status,
                "blocked_reason": blocked,
            }),
        );
        return Ok(ctx.into_blocked(
            "installation_blocked",
            format!(
                "Apollo installation '{}' reported blockedReason: {blocked}",
                installation.installation_id
            ),
        ));
    }

    match installation
        .health_status
        .as_deref()
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("healthy") => {}
        None | Some("unknown") => {
            ctx.record_step(
                "verify_installation_readback",
                "blocked",
                json!({ "health_status": installation.health_status }),
            );
            return Ok(ctx.into_blocked(
                "installation_health_unknown",
                format!(
                    "Apollo installation '{}' healthStatus is unknown",
                    installation.installation_id
                ),
            ));
        }
        Some(other) => {
            ctx.record_step(
                "verify_installation_readback",
                "blocked",
                json!({ "health_status": other }),
            );
            return Ok(ctx.into_blocked(
                "installation_unhealthy",
                format!(
                    "Apollo installation '{}' healthStatus is '{other}', expected 'healthy'",
                    installation.installation_id
                ),
            ));
        }
    }

    if let Some(drift) = installation.drift.as_deref() {
        match drift.to_ascii_lowercase().as_str() {
            "unhealthy" => {
                ctx.record_step(
                    "verify_installation_readback",
                    "blocked",
                    json!({ "drift": drift }),
                );
                return Ok(ctx.into_blocked(
                    "installation_unhealthy",
                    format!(
                        "Apollo installation '{}' drift status is 'unhealthy'",
                        installation.installation_id
                    ),
                ));
            }
            "blocked" => {
                ctx.record_step(
                    "verify_installation_readback",
                    "blocked",
                    json!({ "drift": drift }),
                );
                return Ok(ctx.into_blocked(
                    "installation_blocked",
                    format!(
                        "Apollo installation '{}' drift status is 'blocked'",
                        installation.installation_id
                    ),
                ));
            }
            "unknown" => {
                ctx.record_step(
                    "verify_installation_readback",
                    "blocked",
                    json!({ "drift": drift }),
                );
                return Ok(ctx.into_blocked(
                    "installation_health_unknown",
                    format!(
                        "Apollo installation '{}' drift status is 'unknown' (unverified health probe)",
                        installation.installation_id
                    ),
                ));
            }
            _ => {}
        }
    }

    if installation.paused {
        let pause_detail = installation
            .pause_reason
            .as_deref()
            .unwrap_or("paused by operator or auto-pause");
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({ "paused": true, "pause_reason": pause_detail }),
        );
        return Ok(ctx.into_blocked(
            "installation_paused",
            format!(
                "Apollo installation '{}' is paused: {pause_detail}",
                installation.installation_id
            ),
        ));
    }

    if let Some(stale_at) = installation.stale_notified_at.as_deref() {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({ "stale_notified_at": stale_at }),
        );
        return Ok(ctx.into_blocked(
            "installation_heartbeat_stale",
            format!(
                "Apollo installation '{}' heartbeat has been stale since {stale_at}",
                installation.installation_id
            ),
        ));
    }

    if let Some(inconsistent_top) = artifact_readback.inconsistent_top_digest.as_deref() {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({
                "actual_archive_digest": inconsistent_top,
                "actual_component_digest": artifact_readback.component_digest,
                "expected_digest": expected_digest,
            }),
        );
        return Ok(ctx.into_blocked(
            "actual_digest_inconsistent",
            format!(
                "Apollo installation '{}' reported conflicting top-level digest '{inconsistent_top}' vs component digest '{}'",
                installation.installation_id,
                artifact_readback.component_digest.as_deref().unwrap_or("none")
            ),
        ));
    }

    let Some(actual_digest) = artifact_readback.digest.as_deref() else {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({ "actual_digest": Value::Null, "expected_digest": expected_digest }),
        );
        return Ok(ctx.into_blocked(
            "actual_digest_missing",
            format!(
                "Apollo installation '{}' readback does not include an actual archiveDigest for '{}'",
                installation.installation_id, hub_release.solution
            ),
        ));
    };

    if !constant_time_digest_eq(actual_digest, &expected_digest) {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({
                "actual_digest": actual_digest,
                "expected_digest": expected_digest,
            }),
        );
        return Ok(ctx.into_blocked(
            "actual_digest_mismatch",
            format!(
                "Apollo installation '{}' actual archiveDigest '{actual_digest}' does not match expected '{expected_digest}'",
                installation.installation_id
            ),
        ));
    }

    if let Some(actual_ver) = artifact_readback.version.as_deref()
        && actual_ver != hub_release.solution_version
    {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({
                "actual_version": actual_ver,
                "expected_version": hub_release.solution_version,
            }),
        );
        return Ok(ctx.into_blocked(
            "actual_version_mismatch",
            format!(
                "Apollo installation '{}' actual version '{actual_ver}' does not match expected '{}'",
                installation.installation_id, hub_release.solution_version
            ),
        ));
    }

    if solve_body.get("upToDate").and_then(Value::as_bool) == Some(false) && solve_step_count > 0 {
        ctx.record_step(
            "verify_installation_readback",
            "blocked",
            json!({
                "solve_up_to_date": false,
                "pending_step_count": solve_step_count,
                "plan_digest": ctx.plan_digest,
            }),
        );
        return Ok(ctx.into_blocked(
            "rollout_plan_pending_steps",
            format!(
                "Apollo rollout plan for '{}' still has {solve_step_count} pending dependency/upgrade step(s)",
                installation.installation_id
            ),
        ));
    }

    if spec.has_evolve_identity() {
        if installation.drift.as_deref() != Some("in_sync") {
            ctx.record_step(
                "verify_installation_readback",
                "blocked",
                json!({
                    "drift": installation.drift,
                    "expected_drift": "in_sync",
                }),
            );
            return Ok(ctx.into_blocked(
                "installation_not_in_sync",
                format!(
                    "Apollo installation '{}' drift is '{}', expected 'in_sync'",
                    installation.installation_id,
                    installation.drift.as_deref().unwrap_or("none")
                ),
            ));
        }
        if installation.last_verified_at.is_none() {
            ctx.record_step(
                "verify_installation_readback",
                "blocked",
                json!({ "last_verified_at": Value::Null }),
            );
            return Ok(ctx.into_blocked(
                "installation_not_verified",
                format!(
                    "Apollo installation '{}' has no lastVerifiedAt timestamp",
                    installation.installation_id
                ),
            ));
        }
        if let Some(expected_cand_hex) = expected_candidate_hex.as_deref() {
            let Some(active_cand) = installation.active_candidate_digest.as_deref() else {
                ctx.record_step(
                    "verify_installation_readback",
                    "blocked",
                    json!({
                        "active_candidate_digest": Value::Null,
                        "expected_candidate_digest": expected_cand_hex,
                    }),
                );
                return Ok(ctx.into_blocked(
                    "actual_candidate_digest_mismatch",
                    format!(
                        "Apollo installation '{}' readback is missing active_candidate_digest (expected '{expected_cand_hex}')",
                        installation.installation_id
                    ),
                ));
            };
            if !constant_time_digest_eq(active_cand, expected_cand_hex) {
                ctx.record_step(
                    "verify_installation_readback",
                    "blocked",
                    json!({
                        "active_candidate_digest": active_cand,
                        "expected_candidate_digest": expected_cand_hex,
                    }),
                );
                return Ok(ctx.into_blocked(
                    "actual_candidate_digest_mismatch",
                    format!(
                        "Apollo installation '{}' active_candidate_digest '{active_cand}' does not match expected '{expected_cand_hex}'",
                        installation.installation_id
                    ),
                ));
            }
        }
        if let Some(expected_prov) = expected_provenance {
            if installation.active_proposal_id.as_deref()
                != Some(expected_prov.proposal_id.as_str())
            {
                ctx.record_step(
                    "verify_installation_readback",
                    "blocked",
                    json!({
                        "active_proposal_id": installation.active_proposal_id,
                        "expected_proposal_id": expected_prov.proposal_id,
                    }),
                );
                return Ok(ctx.into_blocked(
                    "actual_proposal_id_mismatch",
                    format!(
                        "Apollo installation '{}' active_proposal_id '{:?}' does not match expected '{}'",
                        installation.installation_id,
                        installation.active_proposal_id,
                        expected_prov.proposal_id
                    ),
                ));
            }
            if installation.active_eval_run_id.as_deref()
                != Some(expected_prov.eval_run_id.as_str())
            {
                ctx.record_step(
                    "verify_installation_readback",
                    "blocked",
                    json!({
                        "active_eval_run_id": installation.active_eval_run_id,
                        "expected_eval_run_id": expected_prov.eval_run_id,
                    }),
                );
                return Ok(ctx.into_blocked(
                    "actual_eval_run_id_mismatch",
                    format!(
                        "Apollo installation '{}' active_eval_run_id '{:?}' does not match expected '{}'",
                        installation.installation_id,
                        installation.active_eval_run_id,
                        expected_prov.eval_run_id
                    ),
                ));
            }
        }

        // Step 4b: Call Apollo Hub PR #14 `POST /api/v1/installations/:id/verify-convergence`
        let verify_conv_url = apollo_url_with_segments(
            &hub_base,
            &[
                "api",
                "v1",
                "installations",
                &installation.installation_id,
                "verify-convergence",
            ],
        )?;
        let mut verify_conv_payload = json!({
            "expected_archive_digest": expected_digest,
        });
        if let Some(obj) = verify_conv_payload.as_object_mut() {
            if let Some(cand_hex) = expected_candidate_hex.as_deref() {
                obj.insert("expected_candidate_digest".to_string(), json!(cand_hex));
            }
            if let Some(expected_prov) = expected_provenance {
                obj.insert(
                    "expected_proposal_id".to_string(),
                    json!(expected_prov.proposal_id),
                );
                obj.insert(
                    "expected_eval_run_id".to_string(),
                    json!(expected_prov.eval_run_id),
                );
            }
        }
        let verify_conv_resp = apollo_auth_request(client.post(verify_conv_url), token.as_deref())
            .json(&verify_conv_payload)
            .send()
            .await?;
        let (verify_conv_status, verify_conv_body) = apollo_json_response(
            verify_conv_resp,
            "Apollo Hub POST /api/v1/installations/:id/verify-convergence",
        )
        .await?;
        if !verify_conv_status.is_success() {
            let err_msg = apollo_error_message(&verify_conv_body, verify_conv_status);
            ctx.record_step(
                "verify_convergence",
                "blocked",
                json!({
                    "route": "POST /api/v1/installations/:id/verify-convergence",
                    "http_status": verify_conv_status.as_u16(),
                    "error": err_msg,
                }),
            );
            return Ok(ctx.into_blocked(
                "apollo_convergence_not_verified",
                format!(
                    "Apollo Hub POST /api/v1/installations/{}/verify-convergence failed with status {verify_conv_status}: {err_msg}",
                    installation.installation_id
                ),
            ));
        }
        let matched = verify_conv_body
            .get("matched")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let reasons: Vec<String> = verify_conv_body
            .get("reasons")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_else(|| vec!["missing_reasons_array".to_string()]);
        ctx.convergence_verification = Some(verify_conv_body.clone());
        if !matched || !reasons.is_empty() {
            ctx.record_step(
                "verify_convergence",
                "blocked",
                json!({
                    "route": "POST /api/v1/installations/:id/verify-convergence",
                    "matched": matched,
                    "reasons": reasons,
                }),
            );
            return Ok(ctx.into_blocked(
                "apollo_convergence_not_verified",
                format!(
                    "Apollo Hub verify-convergence failed for '{}': matched={matched}, reasons={}",
                    installation.installation_id,
                    reasons.join(", ")
                ),
            ));
        }
        ctx.record_step(
            "verify_convergence",
            "ok",
            json!({
                "route": "POST /api/v1/installations/:id/verify-convergence",
                "matched": true,
                "reasons": [],
                "observed": verify_conv_body.get("observed").cloned().unwrap_or(Value::Null),
            }),
        );
    }

    ctx.record_step(
        "verify_installation_readback",
        "ok",
        json!({
            "installation_id": installation.installation_id,
            "actual_digest": actual_digest,
            "active_candidate_digest": installation.active_candidate_digest,
            "active_proposal_id": installation.active_proposal_id,
            "active_eval_run_id": installation.active_eval_run_id,
            "health_status": installation.health_status,
            "drift": installation.drift,
        }),
    );

    let message = format!(
        "Apollo Hub confirmed '{}@{}' ({}) is installed and healthy on '{}'",
        hub_release.solution,
        hub_release.solution_version,
        &expected_digest[..12],
        installation.installation_id
    );
    Ok(ctx.into_promoted(message))
}

/// Read-only live Apollo Hub readback check (Stage 3/4 verification without mutating desired state).
pub(crate) async fn verify_apollo_live_installation_readback<F>(
    lookup: &F,
    spec: &ApolloArtifactDeliverySpec,
    checked_at: DateTime<Utc>,
) -> Result<ReleaseIdentityStageCheck, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let mut read_only_spec = spec.clone();
    read_only_spec.binding.sync_desired = Some(false);
    read_only_spec.binding.create_wave = Some(false);
    let execution =
        execute_apollo_artifact_delivery_controller(lookup, &read_only_spec, checked_at).await?;
    let promoted = execution.get("status").and_then(Value::as_str) == Some("promoted");
    let blocked_code = execution
        .get("apollo_blocked_reason")
        .and_then(Value::as_str)
        .map(str::to_string);
    let reason = execution
        .get("reason")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut reasons = Vec::new();
    if !promoted {
        if let Some(code) = blocked_code {
            reasons.push(match reason {
                Some(detail) if !detail.contains(&code) => format!("{code}: {detail}"),
                Some(detail) => detail,
                None => code,
            });
        } else if let Some(detail) = reason {
            reasons.push(detail);
        } else {
            reasons.push("apollo_live_readback_failed".to_string());
        }
    }
    Ok(ReleaseIdentityStageCheck {
        verified: promoted && reasons.is_empty(),
        status: if promoted && reasons.is_empty() {
            "apollo_live_readback_verified".to_string()
        } else {
            "apollo_live_readback_blocked".to_string()
        },
        reasons,
        evidence: execution,
    })
}

fn release_requires_evolve_identity(release: &AgentRelease) -> bool {
    release.candidate_digest.is_some()
        || release.evolve_provenance_json.is_some()
        || release
            .automation_policy
            .get("source")
            .and_then(Value::as_str)
            == Some("eval_evolve_proposal")
        || release
            .automation_policy
            .get("evolve_proposal_id")
            .is_some()
}

pub(crate) fn extract_release_proposal_id(
    release: &AgentRelease,
) -> Result<Option<Uuid>, AppError> {
    let from_prov = release
        .evolve_provenance_json
        .as_ref()
        .and_then(|v| v.get("proposal_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let from_policy = release
        .automation_policy
        .get("evolve_proposal_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match (from_prov, from_policy) {
        (Some(p), Some(pol)) if p != pol => Err(AppError::conflict(
            "evolve_candidate_digest_mismatch: conflicting proposal_id between evolve_provenance_json and automation_policy",
        )),
        (Some(raw), _) | (None, Some(raw)) => {
            let id = Uuid::parse_str(raw).map_err(|_| {
                AppError::conflict(format!(
                    "evolve_candidate_digest_mismatch: invalid proposal_id '{raw}' on agent release"
                ))
            })?;
            Ok(Some(id))
        }
        (None, None) => Ok(None),
    }
}

/// Stage 2 (Approval anti-TOCTOU): Recomputes `AgentVersion` canonical digest and verifies
/// consistency against `release.candidate_digest`, `evolve_provenance_json`, linked verified
/// `EvalEvolveProposal`, and completed `EvalRun` (plus holdout run if present) BEFORE touching Apollo.
pub(crate) async fn verify_evolve_release_approval_identity(
    state: &AppState,
    release: &AgentRelease,
) -> Result<Value, AppError> {
    let agent_version = state
        .get_agent_version_by_id(release.agent_id, release.agent_version_id)
        .await
        .map_err(|_| {
            AppError::conflict(
                "evolve_candidate_digest_mismatch: release agent_version_id no longer exists",
            )
        })?;
    let recomputed_digest = compute_agent_version_digest(&agent_version);
    let recomputed_hex = strip_sha256_prefix(&recomputed_digest).ok_or_else(|| {
        AppError::internal("failed to extract 64-hex digest from computed AgentVersion digest")
    })?;

    if !release_requires_evolve_identity(release) {
        return Ok(json!({
            "applicable": false,
            "verified": true,
            "agent_version_id": agent_version.id,
            "recomputed_candidate_digest": recomputed_digest,
            "recomputed_candidate_digest_hex": recomputed_hex,
            "verified_at": Utc::now(),
        }));
    }

    if let Some(release_cand) = release.candidate_digest.as_deref()
        && !constant_time_candidate_digest_eq(&recomputed_digest, release_cand)
    {
        return Err(AppError::conflict(
            "evolve_candidate_digest_mismatch: recomputed AgentVersion digest does not match agent_releases.candidate_digest",
        ));
    }

    let parsed_prov = match release.evolve_provenance_json.as_ref() {
        Some(val) if !val.is_null() => {
            let prov = serde_json::from_value::<ApolloEvolveProvenance>(val.clone())
                .map_err(|error| {
                    AppError::conflict(format!(
                        "evolve_candidate_digest_mismatch: malformed evolve_provenance_json: {error}"
                    ))
                })?
                .validate_and_normalize()
                .map_err(|error| {
                    AppError::conflict(format!(
                        "evolve_candidate_digest_mismatch: invalid evolve_provenance_json: {}",
                        error.message
                    ))
                })?;
            if !constant_time_digest_eq(&prov.candidate_digest, &recomputed_hex) {
                return Err(AppError::conflict(
                    "evolve_candidate_digest_mismatch: recomputed AgentVersion digest does not match evolve_provenance_json.candidate_digest",
                ));
            }
            if prov.delivery_mode != release.delivery_mode {
                return Err(AppError::conflict(
                    "evolve_candidate_digest_mismatch: evolve_provenance_json.delivery_mode does not match agent_releases.delivery_mode",
                ));
            }
            if let Some(ver_id) = prov.agent_version_id.as_deref()
                && ver_id != release.agent_version_id.to_string()
            {
                return Err(AppError::conflict(
                    "evolve_candidate_digest_mismatch: evolve_provenance_json.agent_version_id does not match release.agent_version_id",
                ));
            }
            Some(prov)
        }
        _ => None,
    };

    // Reconcile Apollo policy spec consistency too (rejects conflicting column vs policy fields).
    let spec = ApolloArtifactDeliverySpec::from_agent_release(release)?;
    if let Some(spec_cand_hex) = spec.candidate_digest_hex()
        && !constant_time_digest_eq(&spec_cand_hex, &recomputed_hex)
    {
        return Err(AppError::conflict(
            "evolve_candidate_digest_mismatch: recomputed AgentVersion digest does not match Apollo policy candidate_digest",
        ));
    }

    let mut verified_proposal_id: Option<Uuid> = None;
    let mut verified_holdout_id: Option<Uuid> = None;

    if let Some(proposal_id) = extract_release_proposal_id(release)? {
        let proposal = state.get_eval_evolve_proposal(proposal_id).await.map_err(|_| {
            AppError::conflict(format!(
                "evolve_candidate_digest_mismatch: linked eval evolve proposal {proposal_id} not found"
            ))
        })?;
        if proposal.status != "verified" {
            return Err(AppError::conflict(format!(
                "evolve_candidate_digest_mismatch: linked eval evolve proposal {proposal_id} status is '{}', expected 'verified'",
                proposal.status
            )));
        }
        if proposal
            .verification_report
            .get("verified")
            .and_then(Value::as_bool)
            != Some(true)
        {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: linked eval evolve proposal verification_report.verified is not true",
            ));
        }
        if proposal.release_request_id != Some(release.id) {
            return Err(AppError::conflict(format!(
                "evolve_candidate_digest_mismatch: linked eval evolve proposal {proposal_id} release_request_id does not match release {}",
                release.id
            )));
        }
        if proposal.agent_id != release.agent_id {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: linked eval evolve proposal agent_id does not match release agent_id",
            ));
        }
        if let Some(win_ver_raw) = proposal
            .verification_report
            .get("winning_version_id")
            .and_then(Value::as_str)
        {
            let win_ver_id = Uuid::parse_str(win_ver_raw).map_err(|_| {
                AppError::conflict(
                    "evolve_candidate_digest_mismatch: proposal winning_version_id is invalid UUID",
                )
            })?;
            if win_ver_id != release.agent_version_id {
                return Err(AppError::conflict(
                    "evolve_candidate_digest_mismatch: proposal winning_version_id does not match release.agent_version_id",
                ));
            }
        }
        let Some(proposal_digest) = proposal
            .verification_report
            .get("winning_candidate_digest")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: verified proposal is missing winning_candidate_digest",
            ));
        };
        if !constant_time_candidate_digest_eq(&recomputed_digest, proposal_digest) {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: recomputed AgentVersion digest does not match proposal.verification_report.winning_candidate_digest",
            ));
        }
        if let Some(prop_cand_eval_id) = proposal.candidate_eval_run_id
            && release.eval_run_id != Some(prop_cand_eval_id)
        {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: release.eval_run_id does not match proposal.candidate_eval_run_id",
            ));
        }
        if let Some(holdout_raw) = proposal
            .verification_report
            .get("winning_holdout_eval_run_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let holdout_id = Uuid::parse_str(holdout_raw).map_err(|_| {
                AppError::conflict(
                    "evolve_candidate_digest_mismatch: invalid winning_holdout_eval_run_id on proposal",
                )
            })?;
            if let Some(holdout_ver) = proposal
                .verification_report
                .get("holdout_verification")
                .and_then(Value::as_object)
                && holdout_ver.get("passed").and_then(Value::as_bool) != Some(true)
            {
                return Err(AppError::conflict(
                    "evolve_candidate_digest_mismatch: proposal holdout_verification.passed is not true",
                ));
            }
            let holdout_run = state.get_eval_run(holdout_id).await.map_err(|_| {
                AppError::conflict(format!(
                    "evolve_candidate_digest_mismatch: holdout eval run {holdout_id} not found"
                ))
            })?;
            if holdout_run.agent_id != release.agent_id
                || holdout_run.agent_version_id != release.agent_version_id
            {
                return Err(AppError::conflict(
                    "evolve_candidate_digest_mismatch: holdout eval run does not target release agent_version_id",
                ));
            }
            let holdout_min_score = resolve_holdout_min_score(&proposal, release.min_score);
            validate_eval_run_release_gate(&holdout_run, holdout_min_score).map_err(|reason| {
                AppError::conflict(format!(
                    "evolve_candidate_digest_mismatch: holdout eval run {holdout_id} failed eval gate: {reason}"
                ))
            })?;
            verified_holdout_id = Some(holdout_id);
        }
        verified_proposal_id = Some(proposal.id);
    }

    let eval_run_id = release.eval_run_id.ok_or_else(|| {
        AppError::conflict(
            "evolve_candidate_digest_mismatch: evolve release is missing eval_run_id",
        )
    })?;
    if let Some(prov) = parsed_prov.as_ref()
        && prov.eval_run_id != eval_run_id.to_string()
    {
        return Err(AppError::conflict(
            "evolve_candidate_digest_mismatch: evolve_provenance_json.eval_run_id does not match release.eval_run_id",
        ));
    }
    let eval_run = state.get_eval_run(eval_run_id).await.map_err(|_| {
        AppError::conflict(format!(
            "evolve_candidate_digest_mismatch: linked eval run {eval_run_id} not found"
        ))
    })?;
    if eval_run.agent_id != release.agent_id
        || eval_run.agent_version_id != release.agent_version_id
    {
        return Err(AppError::conflict(
            "evolve_candidate_digest_mismatch: linked eval run does not target release agent_version_id",
        ));
    }
    validate_eval_run_release_gate(&eval_run, release.min_score).map_err(|reason| {
        AppError::conflict(format!(
            "evolve_candidate_digest_mismatch: linked eval run {eval_run_id} failed eval gate: {reason}"
        ))
    })?;

    Ok(json!({
        "applicable": true,
        "verified": true,
        "agent_version_id": agent_version.id,
        "recomputed_candidate_digest": recomputed_digest,
        "recomputed_candidate_digest_hex": recomputed_hex,
        "proposal_id": verified_proposal_id,
        "eval_run_id": eval_run_id,
        "holdout_eval_run_id": verified_holdout_id,
        "delivery_mode": release.delivery_mode,
        "apollo_archive_digest": release.apollo_archive_digest,
        "verified_at": Utc::now(),
    }))
}

pub(crate) fn build_promotion_readback_receipt(
    release: &AgentRelease,
    stage2_identity: &Value,
    controller_configured: bool,
    controller_execution: &Value,
    verified_at: DateTime<Utc>,
) -> Value {
    let stage3_verified = !controller_configured
        || controller_execution.get("status").and_then(Value::as_str) == Some("promoted");
    let stage2_verified = stage2_identity
        .get("verified")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let identity_verified = stage2_verified && stage3_verified;
    json!({
        "schema_version": "evolve_promotion_readback.v1",
        "verified_at": verified_at,
        "release_id": release.id,
        "agent_id": release.agent_id,
        "agent_version_id": release.agent_version_id,
        "environment": release.environment,
        "delivery_mode": release.delivery_mode,
        "candidate_digest": release.candidate_digest,
        "candidate_digest_hex": release.candidate_digest.as_deref().and_then(strip_sha256_prefix),
        "apollo_archive_digest": release.apollo_archive_digest,
        "evolve_provenance": release.evolve_provenance_json,
        "identity_verified": identity_verified,
        "controller_configured": controller_configured,
        "controller_execution": controller_execution,
        "identity_chain": {
            "evaluation": {
                "verified": stage2_verified,
                "proposal_id": stage2_identity.get("proposal_id").cloned().unwrap_or(Value::Null),
                "eval_run_id": stage2_identity.get("eval_run_id").cloned().unwrap_or_else(|| json!(release.eval_run_id)),
                "holdout_eval_run_id": stage2_identity.get("holdout_eval_run_id").cloned().unwrap_or(Value::Null),
                "candidate_digest": stage2_identity.get("recomputed_candidate_digest").cloned().unwrap_or_else(|| json!(release.candidate_digest)),
            },
            "approval": stage2_identity,
            "deployment": {
                "verified": stage3_verified,
                "controller_configured": controller_configured,
                "apollo_archive_digest": release.apollo_archive_digest,
                "active_candidate_digest": controller_execution.get("active_candidate_digest").cloned().unwrap_or(Value::Null),
                "active_proposal_id": controller_execution.get("active_proposal_id").cloned().unwrap_or(Value::Null),
                "active_eval_run_id": controller_execution.get("active_eval_run_id").cloned().unwrap_or(Value::Null),
                "convergence_verification": controller_execution.get("convergence_verification").cloned().unwrap_or(Value::Null),
            },
            "live_runtime": {
                "status": "promoted_ready_for_readback",
                "agent_version_id": release.agent_version_id,
            }
        }
    })
}

/// Full 4-stage identity readback verification (`evaluation -> approval -> deployment -> live_runtime`).
pub(crate) async fn verify_agent_release_identity_readback<F>(
    state: &AppState,
    agent_id: Uuid,
    release_id: Uuid,
    session_id: Option<Uuid>,
    verify_apollo_live: Option<bool>,
    lookup: &F,
) -> Result<ReleaseIdentityReadbackReport, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let verified_at = Utc::now();
    let release = state.get_agent_release(agent_id, release_id).await?;
    let mut blocking_reasons = Vec::new();

    // Stage 1: Evaluation
    let mut eval_reasons = Vec::new();
    let agent_version = match state
        .get_agent_version_by_id(release.agent_id, release.agent_version_id)
        .await
    {
        Ok(ver) => Some(ver),
        Err(error) => {
            eval_reasons.push(format!("agent version missing: {}", error.message));
            None
        }
    };
    let recomputed_digest = agent_version.as_ref().map(compute_agent_version_digest);
    let recomputed_hex = recomputed_digest.as_deref().and_then(strip_sha256_prefix);

    let mut eval_run_summary = Value::Null;
    if let Some(eval_run_id) = release.eval_run_id {
        match state.get_eval_run(eval_run_id).await {
            Ok(eval_run) => {
                if eval_run.agent_id != release.agent_id
                    || eval_run.agent_version_id != release.agent_version_id
                {
                    eval_reasons.push(
                        "eval run does not match release agent_id/agent_version_id".to_string(),
                    );
                }
                if let Err(reason) = validate_eval_run_release_gate(&eval_run, release.min_score) {
                    eval_reasons.push(format!("eval run {eval_run_id} failed eval gate: {reason}"));
                }
                eval_run_summary = json!({
                    "eval_run_id": eval_run.id,
                    "status": eval_run.status,
                    "score": eval_run.score,
                    "agent_version_id": eval_run.agent_version_id,
                });
            }
            Err(error) => {
                eval_reasons.push(format!("linked eval run missing: {}", error.message));
            }
        }
    } else if release_requires_evolve_identity(&release) {
        eval_reasons.push("evolve release is missing eval_run_id".to_string());
    }

    let mut proposal_summary = Value::Null;
    match extract_release_proposal_id(&release) {
        Ok(Some(proposal_id)) => match state.get_eval_evolve_proposal(proposal_id).await {
            Ok(proposal) => {
                if proposal.status != "verified" {
                    eval_reasons.push(format!(
                        "proposal {proposal_id} status is '{}', expected 'verified'",
                        proposal.status
                    ));
                }
                if proposal
                    .verification_report
                    .get("verified")
                    .and_then(Value::as_bool)
                    != Some(true)
                {
                    eval_reasons
                        .push("proposal verification_report.verified is not true".to_string());
                }
                if proposal.release_request_id != Some(release.id) {
                    eval_reasons
                        .push("proposal release_request_id does not match release id".to_string());
                }
                let prop_digest = proposal
                    .verification_report
                    .get("winning_candidate_digest")
                    .and_then(Value::as_str);
                match (recomputed_digest.as_deref(), prop_digest) {
                    (Some(recomp), Some(prop_d))
                        if constant_time_candidate_digest_eq(recomp, prop_d) => {}
                    (_, Some(_)) => {
                        eval_reasons.push(
                            "recomputed AgentVersion digest mismatches proposal winning_candidate_digest"
                                .to_string(),
                        );
                    }
                    (_, None) => {
                        eval_reasons.push(
                            "proposal verification_report is missing winning_candidate_digest"
                                .to_string(),
                        );
                    }
                }
                if let Some(holdout_raw) = proposal
                    .verification_report
                    .get("winning_holdout_eval_run_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if let Some(holdout_ver) = proposal
                        .verification_report
                        .get("holdout_verification")
                        .and_then(Value::as_object)
                        && holdout_ver.get("passed").and_then(Value::as_bool) != Some(true)
                    {
                        eval_reasons
                            .push("proposal holdout_verification.passed is not true".to_string());
                    }
                    match Uuid::parse_str(holdout_raw) {
                        Ok(holdout_id) => match state.get_eval_run(holdout_id).await {
                            Ok(holdout_run) => {
                                if holdout_run.agent_id != release.agent_id
                                    || holdout_run.agent_version_id != release.agent_version_id
                                {
                                    eval_reasons.push(
                                        "holdout eval run does not match release agent_id/agent_version_id"
                                            .to_string(),
                                    );
                                }
                                let holdout_min_score =
                                    resolve_holdout_min_score(&proposal, release.min_score);
                                if let Err(reason) =
                                    validate_eval_run_release_gate(&holdout_run, holdout_min_score)
                                {
                                    eval_reasons.push(format!(
                                        "holdout eval run {holdout_id} failed eval gate: {reason}"
                                    ));
                                }
                            }
                            Err(_) => {
                                eval_reasons
                                    .push(format!("holdout eval run {holdout_id} not found"));
                            }
                        },
                        Err(_) => {
                            eval_reasons.push("invalid winning_holdout_eval_run_id".to_string());
                        }
                    }
                }
                proposal_summary = json!({
                    "proposal_id": proposal.id,
                    "status": proposal.status,
                    "winning_candidate_digest": prop_digest,
                    "winning_holdout_eval_run_id": proposal.verification_report.get("winning_holdout_eval_run_id").cloned().unwrap_or(Value::Null),
                });
            }
            Err(error) => {
                eval_reasons.push(format!("linked proposal missing: {}", error.message));
            }
        },
        Ok(None) => {}
        Err(error) => {
            eval_reasons.push(error.message);
        }
    }

    let evaluation = ReleaseIdentityStageCheck {
        verified: eval_reasons.is_empty(),
        status: if eval_reasons.is_empty() {
            "verified".to_string()
        } else {
            "failed".to_string()
        },
        reasons: eval_reasons.clone(),
        evidence: json!({
            "candidate_digest": recomputed_digest,
            "candidate_digest_hex": recomputed_hex,
            "eval_run": eval_run_summary,
            "proposal": proposal_summary,
        }),
    };
    blocking_reasons.extend(eval_reasons);

    // Stage 2: Approval
    let mut approval_reasons = Vec::new();
    if release.status != "promoted" {
        approval_reasons.push(format!(
            "release status is '{}', expected 'promoted'",
            release.status
        ));
    }
    if release.promoted_at.is_none() {
        approval_reasons.push("release is missing promoted_at timestamp".to_string());
    }
    match (
        release.requested_by.as_deref(),
        release.decision_by.as_deref(),
    ) {
        (Some(req), Some(dec)) if !req.trim().is_empty() && !dec.trim().is_empty() => {
            if req == dec {
                approval_reasons
                    .push("four-eyes violation: requested_by equals decision_by".to_string());
            }
        }
        _ => {
            approval_reasons.push(
                "four-eyes violation: requested_by and decision_by must both be recorded"
                    .to_string(),
            );
        }
    }
    if let (Some(expected_approver), Some(decided_by)) = (
        release.approver_subject.as_deref(),
        release.decision_by.as_deref(),
    ) && expected_approver != decided_by
    {
        approval_reasons.push("decision_by does not match delegated approver_subject".to_string());
    }
    if let (Some(recomp), Some(rel_cand)) = (
        recomputed_digest.as_deref(),
        release.candidate_digest.as_deref(),
    ) && !constant_time_candidate_digest_eq(recomp, rel_cand)
    {
        approval_reasons
            .push("recomputed AgentVersion digest mismatches release.candidate_digest".to_string());
    }
    if let Some(prov_val) = release
        .evolve_provenance_json
        .as_ref()
        .filter(|v| !v.is_null())
    {
        match serde_json::from_value::<ApolloEvolveProvenance>(prov_val.clone())
            .ok()
            .and_then(|p| p.validate_and_normalize().ok())
        {
            Some(prov) => {
                if let Some(recomp_hex) = recomputed_hex.as_deref()
                    && !constant_time_digest_eq(&prov.candidate_digest, recomp_hex)
                {
                    approval_reasons.push(
                        "recomputed AgentVersion digest mismatches evolve_provenance_json.candidate_digest"
                            .to_string(),
                    );
                }
            }
            None => {
                approval_reasons.push("malformed evolve_provenance_json on release".to_string());
            }
        }
    }
    let approval = ReleaseIdentityStageCheck {
        verified: approval_reasons.is_empty(),
        status: if approval_reasons.is_empty() {
            "verified".to_string()
        } else {
            "failed".to_string()
        },
        reasons: approval_reasons.clone(),
        evidence: json!({
            "release_status": release.status,
            "requested_by": release.requested_by,
            "decision_by": release.decision_by,
            "approver_subject": release.approver_subject,
            "promoted_by": release.promoted_by,
            "promoted_at": release.promoted_at,
            "candidate_digest": release.candidate_digest,
            "evolve_provenance": release.evolve_provenance_json,
        }),
    };
    blocking_reasons.extend(approval_reasons);

    // Stage 3: Deployment (Apollo live readback for artifact_backed)
    let deployment = if release.delivery_mode == EvolveDeliveryMode::ArtifactBacked.as_str() {
        let should_query_live = verify_apollo_live.unwrap_or(true);
        match ApolloArtifactDeliverySpec::from_agent_release(&release) {
            Ok(spec) => {
                if spec.apollo_archive_digest.is_none() {
                    ReleaseIdentityStageCheck {
                        verified: false,
                        status: "failed".to_string(),
                        reasons: vec![
                            "artifact_backed release is missing apollo_archive_digest".to_string(),
                        ],
                        evidence: json!({ "delivery_mode": release.delivery_mode }),
                    }
                } else if !should_query_live {
                    let stored_ok = release
                        .promotion_readback_json
                        .as_ref()
                        .and_then(|r| r.get("identity_verified"))
                        .and_then(Value::as_bool)
                        == Some(true);
                    let reasons = if stored_ok {
                        Vec::new()
                    } else {
                        vec![
                            "stored promotion_readback_json does not confirm verified Apollo identity"
                                .to_string(),
                        ]
                    };
                    ReleaseIdentityStageCheck {
                        verified: stored_ok,
                        status: if stored_ok {
                            "stored_readback_verified".to_string()
                        } else {
                            "failed".to_string()
                        },
                        reasons,
                        evidence: release
                            .promotion_readback_json
                            .clone()
                            .unwrap_or(Value::Null),
                    }
                } else if apollo_hub_base_url(lookup, true).is_none() {
                    ReleaseIdentityStageCheck {
                        verified: false,
                        status: "failed".to_string(),
                        reasons: vec![
                            "apollo_controller_not_configured: MDN_AGENTS_APOLLO_HUB_URL is required for artifact_backed live readback"
                                .to_string(),
                        ],
                        evidence: json!({
                            "apollo_archive_digest": release.apollo_archive_digest,
                        }),
                    }
                } else {
                    match verify_apollo_live_installation_readback(lookup, &spec, verified_at).await
                    {
                        Ok(check) => check,
                        Err(error) => ReleaseIdentityStageCheck {
                            verified: false,
                            status: "failed".to_string(),
                            reasons: vec![format!("apollo_live_readback_error: {}", error.message)],
                            evidence: json!({
                                "apollo_archive_digest": release.apollo_archive_digest,
                                "error": error.message,
                            }),
                        },
                    }
                }
            }
            Err(error) => ReleaseIdentityStageCheck {
                verified: false,
                status: "failed".to_string(),
                reasons: vec![error.message.clone()],
                evidence: json!({ "error": error.message }),
            },
        }
    } else {
        let mut dep_reasons = Vec::new();
        if release.apollo_archive_digest.is_some() {
            dep_reasons.push(
                "behavior_config_only release unexpectedly carries apollo_archive_digest"
                    .to_string(),
            );
        }
        if apollo_require_runtime_rollout_default(lookup) {
            dep_reasons.push(
                "MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true forbids behavior_config_only release"
                    .to_string(),
            );
        }
        ReleaseIdentityStageCheck {
            verified: dep_reasons.is_empty(),
            status: if dep_reasons.is_empty() {
                "behavior_config_only_verified".to_string()
            } else {
                "failed".to_string()
            },
            reasons: dep_reasons,
            evidence: json!({
                "delivery_mode": release.delivery_mode,
                "apollo_deployment_required": false,
                "promotion_readback": release.promotion_readback_json,
            }),
        }
    };
    blocking_reasons.extend(deployment.reasons.clone());

    // Stage 4: Live Runtime Readback (promoted_agent_version + optional live session binding)
    let mut live_reasons = Vec::new();
    let mut promoted_version_evidence = Value::Null;
    match state
        .promoted_agent_version(release.agent_id, &release.environment)
        .await
    {
        Ok(promoted_ver) => {
            let promoted_digest = compute_agent_version_digest(&promoted_ver);
            if promoted_ver.id != release.agent_version_id {
                live_reasons.push(format!(
                    "active promoted_agent_version '{}' for environment '{}' does not match release agent_version_id '{}'",
                    promoted_ver.id, release.environment, release.agent_version_id
                ));
            }
            if let Some(recomp) = recomputed_digest.as_deref()
                && !constant_time_candidate_digest_eq(&promoted_digest, recomp)
            {
                live_reasons.push(
                    "active promoted_agent_version digest does not match expected candidate_digest"
                        .to_string(),
                );
            }
            promoted_version_evidence = json!({
                "agent_version_id": promoted_ver.id,
                "version": promoted_ver.version,
                "model": promoted_ver.model,
                "candidate_digest": promoted_digest,
                "candidate_digest_hex": strip_sha256_prefix(&promoted_digest),
            });
        }
        Err(error) => {
            live_reasons.push(format!(
                "no active promoted_agent_version for environment '{}': {}",
                release.environment, error.message
            ));
        }
    }

    let mut session_evidence = Value::Null;
    if let Some(sid) = session_id {
        match state.get_session(sid).await {
            Ok(session) => {
                let mut session_release_env: Option<String> = None;
                if let Some(env_id) = session.environment_id {
                    match state.get_environment(env_id).await {
                        Ok(env) => {
                            session_release_env = env
                                .worker_queue_binding
                                .get("release_environment")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|v| !v.is_empty())
                                .map(str::to_string);
                            if let Some(ref rel_env) = session_release_env {
                                if !rel_env.eq_ignore_ascii_case(&release.environment) {
                                    live_reasons.push(format!(
                                        "live session {sid} environment '{env_id}' targets release_environment '{rel_env}', expected '{}'",
                                        release.environment
                                    ));
                                }
                            } else if crate::store_entities::agent_release_enforcement_required() {
                                live_reasons.push(format!(
                                    "live session {sid} environment '{env_id}' is missing worker_queue_binding.release_environment"
                                ));
                            }
                        }
                        Err(error) => {
                            live_reasons.push(format!(
                                "live session {sid} environment '{env_id}' not found: {}",
                                error.message
                            ));
                        }
                    }
                } else if crate::store_entities::agent_release_enforcement_required() {
                    live_reasons.push(format!(
                        "live session {sid} has no bound environment_id under release enforcement for environment '{}'",
                        release.environment
                    ));
                }

                if session.agent_id != release.agent_id {
                    live_reasons.push(format!(
                        "session {sid} belongs to agent {}, expected {}",
                        session.agent_id, release.agent_id
                    ));
                } else if session.agent_version_id != Some(release.agent_version_id) {
                    live_reasons.push(format!(
                        "live session {sid} is bound to agent_version_id '{:?}', expected promoted '{}'",
                        session.agent_version_id, release.agent_version_id
                    ));
                } else {
                    match state
                        .get_agent_version_by_id(session.agent_id, release.agent_version_id)
                        .await
                    {
                        Ok(session_ver) => {
                            let session_digest = compute_agent_version_digest(&session_ver);
                            if let Some(recomp) = recomputed_digest.as_deref()
                                && !constant_time_candidate_digest_eq(&session_digest, recomp)
                            {
                                live_reasons.push(
                                    "live session agent version digest mismatches expected candidate_digest"
                                        .to_string(),
                                );
                            }
                            session_evidence = json!({
                                "session_id": session.id,
                                "agent_id": session.agent_id,
                                "agent_version_id": session.agent_version_id,
                                "environment_id": session.environment_id,
                                "release_environment": session_release_env,
                                "status": session.status,
                                "candidate_digest": session_digest,
                                "candidate_digest_hex": strip_sha256_prefix(&session_digest),
                            });
                        }
                        Err(error) => {
                            live_reasons.push(format!(
                                "live session {sid} agent version not found: {}",
                                error.message
                            ));
                        }
                    }
                }
            }
            Err(error) => {
                live_reasons.push(format!("live session {sid} not found: {}", error.message));
            }
        }
    }

    let live_runtime = ReleaseIdentityStageCheck {
        verified: live_reasons.is_empty(),
        status: if live_reasons.is_empty() {
            "verified".to_string()
        } else {
            "failed".to_string()
        },
        reasons: live_reasons.clone(),
        evidence: json!({
            "environment": release.environment,
            "release_enforcement_required": crate::store_entities::agent_release_enforcement_required(),
            "promoted_agent_version": promoted_version_evidence,
            "live_session": session_evidence,
        }),
    };
    blocking_reasons.extend(live_reasons);

    let identity_verified = evaluation.verified
        && approval.verified
        && deployment.verified
        && live_runtime.verified
        && blocking_reasons.is_empty();

    Ok(ReleaseIdentityReadbackReport {
        release_id: release.id,
        agent_id: release.agent_id,
        agent_version_id: release.agent_version_id,
        environment: release.environment,
        delivery_mode: release.delivery_mode,
        candidate_digest: recomputed_digest.or(release.candidate_digest),
        candidate_digest_hex: recomputed_hex,
        apollo_archive_digest: release.apollo_archive_digest,
        identity_verified,
        blocking_reasons,
        evaluation,
        approval,
        deployment,
        live_runtime,
        verified_at,
    })
}

fn wave_matches_target(wave: &Value, expected_digest: &str, installation_id: &str) -> bool {
    let digest_matches = wave
        .get("archiveDigest")
        .and_then(Value::as_str)
        .is_some_and(|digest| digest.trim().eq_ignore_ascii_case(expected_digest));
    if !digest_matches {
        return false;
    }
    wave.get("targets")
        .and_then(Value::as_array)
        .is_some_and(|targets| {
            targets.iter().any(|target| {
                target.get("installationId").and_then(Value::as_str) == Some(installation_id)
            })
        })
}

pub(crate) fn agent_release_deployment_controller_required<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    agent_release_controller_required_for(
        lookup,
        "MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_CONTROLLER_REQUIRED",
    )
}

pub(crate) fn agent_release_deployment_controller_configured<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    lookup("MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_CONTROLLER_URL")
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false)
}

pub(crate) async fn execute_agent_release_deployment_controller<F>(
    lookup: &F,
    subject: &str,
    requested_at: DateTime<Utc>,
    rollout_summary: &AgentReleaseRolloutSummary,
    automation_summary: &AgentReleaseAutomationRunSummary,
) -> Result<Value, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let endpoint = lookup("MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_CONTROLLER_URL")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            AppError::bad_request("MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_CONTROLLER_URL is required")
        })?;
    let timeout_seconds = lookup("MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_TIMEOUT_SECONDS")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|seconds| (1..=120).contains(seconds))
        .unwrap_or(15);
    let token = lookup("MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_CONTROLLER_TOKEN")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let latest_promotions = rollout_summary
        .latest_promoted_by_environment
        .iter()
        .map(|promotion| {
            json!({
                "environment": promotion.environment,
                "release_id": promotion.release_id,
                "agent_id": promotion.agent_id,
                "agent_version_id": promotion.agent_version_id,
                "promoted_at": promotion.promoted_at,
                "eval_score": promotion.eval_score,
            })
        })
        .collect::<Vec<_>>();
    let payload = json!({
        "type": "mdn-agents.agent_release_deployment_validation",
        "subject": subject,
        "release_counts": {
            "release_count": rollout_summary.release_count,
            "pending_count": rollout_summary.pending_count,
            "promoted_count": rollout_summary.promoted_count,
            "rejected_count": rollout_summary.rejected_count,
            "rolled_back_count": rollout_summary.rolled_back_count,
            "auto_pending_count": rollout_summary.auto_pending_count,
            "manual_pending_count": rollout_summary.manual_pending_count,
            "expired_pending_count": rollout_summary.expired_pending_count,
            "stale_pending_count": rollout_summary.stale_pending_count,
        },
        "automation": {
            "run_count": automation_summary.run_count,
            "processed_run_count": automation_summary.processed_run_count,
            "skipped_run_count": automation_summary.skipped_run_count,
            "latest_run": automation_summary.latest_run,
            "production_ops": automation_summary.production_ops,
            "production_orchestration": automation_summary.production_orchestration,
        },
        "latest_promotions": latest_promotions,
        "requested_at": requested_at,
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_seconds))
        .build()?;
    let mut request = client.post(endpoint).json(&payload);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?;
    let (http_status, body) =
        controller_response_json(response, "agent release deployment controller").await?;
    let provider_status = required_controller_status(&body)?;
    let validated = matches!(provider_status, "validated" | "success" | "ok" | "healthy");
    Ok(json!({
        "attempted": true,
        "status": if validated { "validated" } else { "blocked" },
        "http_status": http_status.as_u16(),
        "provider_status": provider_status,
        "deployment_id": body.get("deployment_id").and_then(Value::as_str),
        "message": body.get("message").and_then(Value::as_str),
        "steps": body.get("steps").cloned().unwrap_or_else(|| json!([])),
    }))
}

pub(crate) fn agent_release_orchestration_controller_required<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    agent_release_controller_required_for(
        lookup,
        "MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_CONTROLLER_REQUIRED",
    )
}

pub(crate) fn agent_release_orchestration_controller_configured<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    lookup("MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_CONTROLLER_URL")
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false)
}

pub(crate) async fn execute_agent_release_orchestration_controller<F>(
    lookup: &F,
    subject: &str,
    requested_at: DateTime<Utc>,
    rollout_summary: &AgentReleaseRolloutSummary,
    automation_summary: &AgentReleaseAutomationRunSummary,
) -> Result<Value, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let endpoint = lookup("MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_CONTROLLER_URL")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            AppError::bad_request(
                "MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_CONTROLLER_URL is required",
            )
        })?;
    let timeout_seconds = lookup("MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_TIMEOUT_SECONDS")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|seconds| (1..=120).contains(seconds))
        .unwrap_or(15);
    let token = lookup("MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_CONTROLLER_TOKEN")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let payload = json!({
        "type": "mdn-agents.agent_release_orchestration_validation",
        "subject": subject,
        "release_counts": {
            "release_count": rollout_summary.release_count,
            "pending_count": rollout_summary.pending_count,
            "promoted_count": rollout_summary.promoted_count,
            "rejected_count": rollout_summary.rejected_count,
            "rolled_back_count": rollout_summary.rolled_back_count,
            "auto_pending_count": rollout_summary.auto_pending_count,
            "manual_pending_count": rollout_summary.manual_pending_count,
            "expired_pending_count": rollout_summary.expired_pending_count,
            "stale_pending_count": rollout_summary.stale_pending_count,
        },
        "automation": {
            "run_count": automation_summary.run_count,
            "processed_run_count": automation_summary.processed_run_count,
            "skipped_run_count": automation_summary.skipped_run_count,
            "latest_run": automation_summary.latest_run,
            "production_ops": automation_summary.production_ops,
            "production_orchestration": automation_summary.production_orchestration,
        },
        "requested_at": requested_at,
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_seconds))
        .build()?;
    let mut request = client.post(endpoint).json(&payload);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?;
    let (http_status, body) =
        controller_response_json(response, "agent release orchestration controller").await?;
    let provider_status = required_controller_status(&body)?;
    let validated = matches!(provider_status, "validated" | "success" | "ok" | "healthy");
    Ok(json!({
        "attempted": true,
        "status": if validated { "validated" } else { "blocked" },
        "http_status": http_status.as_u16(),
        "provider_status": provider_status,
        "orchestration_id": body.get("orchestration_id").and_then(Value::as_str),
        "message": body.get("message").and_then(Value::as_str),
        "steps": body.get("steps").cloned().unwrap_or_else(|| json!([])),
    }))
}

pub(crate) fn agent_release_rollback_controller_required<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    agent_release_controller_required_for(
        lookup,
        "MDN_AGENTS_AGENT_RELEASE_ROLLBACK_CONTROLLER_REQUIRED",
    )
}

pub(crate) fn agent_release_rollback_controller_configured<F>(lookup: &F) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    lookup("MDN_AGENTS_AGENT_RELEASE_ROLLBACK_CONTROLLER_URL")
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false)
}

pub(crate) async fn execute_agent_release_rollback_controller<F>(
    lookup: &F,
    subject: &str,
    requested_at: DateTime<Utc>,
    release: &AgentRelease,
) -> Result<Value, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let endpoint = lookup("MDN_AGENTS_AGENT_RELEASE_ROLLBACK_CONTROLLER_URL")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            AppError::bad_request("MDN_AGENTS_AGENT_RELEASE_ROLLBACK_CONTROLLER_URL is required")
        })?;
    let timeout_seconds = lookup("MDN_AGENTS_AGENT_RELEASE_ROLLBACK_TIMEOUT_SECONDS")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|seconds| (1..=120).contains(seconds))
        .unwrap_or(15);
    let token = lookup("MDN_AGENTS_AGENT_RELEASE_ROLLBACK_CONTROLLER_TOKEN")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let payload = json!({
        "type": "mdn-agents.agent_release_rollback",
        "subject": subject,
        "release": {
            "release_id": release.id,
            "agent_id": release.agent_id,
            "agent_version_id": release.agent_version_id,
            "environment": release.environment,
            "status": release.status,
            "eval_run_id": release.eval_run_id,
            "eval_score": release.eval_score,
            "min_score": release.min_score,
            "promoted_by": release.promoted_by,
            "promoted_at": release.promoted_at,
        },
        "requested_at": requested_at,
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_seconds))
        .build()?;
    let mut request = client.post(endpoint).json(&payload);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await?;
    let (http_status, body) =
        controller_response_json(response, "agent release rollback controller").await?;
    let provider_status = required_controller_status(&body)?;
    let rolled_back = matches!(
        provider_status,
        "rolled_back" | "recovered" | "success" | "ok" | "applied"
    );
    Ok(json!({
        "attempted": true,
        "status": if rolled_back { "rolled_back" } else { "blocked" },
        "http_status": http_status.as_u16(),
        "provider_status": provider_status,
        "rollback_id": body.get("rollback_id").and_then(Value::as_str),
        "message": body.get("message").and_then(Value::as_str),
        "steps": body.get("steps").cloned().unwrap_or_else(|| json!([])),
    }))
}

pub(crate) fn build_agent_release_automation_run_summary(
    audit_logs: &[AuditLog],
    rollout_summary: &AgentReleaseRolloutSummary,
    generated_at: DateTime<Utc>,
) -> AgentReleaseAutomationRunSummary {
    let mut recent_runs: Vec<_> = audit_logs
        .iter()
        .filter_map(agent_release_automation_run_from_audit_log)
        .collect();
    recent_runs.sort_by_key(|run| std::cmp::Reverse(run.ran_at));
    let run_count = recent_runs.len();
    let processed_run_count = recent_runs
        .iter()
        .filter(|run| run.promoted_count > 0 || run.rejected_count > 0)
        .count();
    let skipped_run_count = recent_runs
        .iter()
        .filter(|run| run.status == "skipped")
        .count();
    let latest_run = recent_runs.first().cloned();
    let mut attention_items = Vec::new();
    match latest_run.as_ref() {
        Some(run) if run.status == "skipped" && run.pending_count > 0 => {
            attention_items.push(AgentReleaseAutomationRunAttentionItem {
                kind: "latest_run_skipped_pending".to_string(),
                severity: "warning".to_string(),
                message: format!(
                    "latest release automation run skipped {} pending release(s)",
                    run.skipped_count
                ),
            });
        }
        Some(run) if (generated_at - run.ran_at).num_hours() >= 24 => {
            attention_items.push(AgentReleaseAutomationRunAttentionItem {
                kind: "stale_release_automation_run".to_string(),
                severity: "warning".to_string(),
                message: "release automation has not been run in the last 24 hours".to_string(),
            });
        }
        None => {
            attention_items.push(AgentReleaseAutomationRunAttentionItem {
                kind: "missing_release_automation_run".to_string(),
                severity: "warning".to_string(),
                message: "release automation has not been run yet".to_string(),
            });
        }
        _ => {}
    }
    let production_ops = build_agent_release_production_ops_readiness(
        latest_run.as_ref(),
        rollout_summary,
        generated_at,
    );
    let lookup = |key: &str| std::env::var(key).ok();
    let production_orchestration = build_agent_release_production_orchestration_readiness(
        latest_run.as_ref(),
        rollout_summary,
        audit_logs,
        generated_at,
        agent_release_orchestration_controller_required(&lookup),
        agent_release_orchestration_controller_configured(&lookup),
    );
    let deployment_readiness = build_agent_release_deployment_readiness(
        audit_logs,
        generated_at,
        agent_release_deployment_controller_required(&lookup),
        agent_release_deployment_controller_configured(&lookup),
    );
    if production_ops.production_blocked {
        attention_items.push(AgentReleaseAutomationRunAttentionItem {
            kind: "release_production_ops_blocked".to_string(),
            severity: if production_ops.status == "blocked" {
                "critical".to_string()
            } else {
                "warning".to_string()
            },
            message: production_ops.message.clone(),
        });
    }
    if production_orchestration.production_blocked {
        attention_items.push(AgentReleaseAutomationRunAttentionItem {
            kind: "release_production_orchestration_blocked".to_string(),
            severity: if production_orchestration.status == "blocked" {
                "critical".to_string()
            } else {
                "warning".to_string()
            },
            message: production_orchestration.message.clone(),
        });
    }
    if deployment_readiness.production_blocked {
        attention_items.push(AgentReleaseAutomationRunAttentionItem {
            kind: "release_deployment_validation_blocked".to_string(),
            severity: if deployment_readiness.status == "blocked" {
                "critical".to_string()
            } else {
                "warning".to_string()
            },
            message: deployment_readiness.message.clone(),
        });
    }
    recent_runs.truncate(10);
    AgentReleaseAutomationRunSummary {
        generated_at,
        run_count,
        processed_run_count,
        skipped_run_count,
        latest_run,
        recent_runs,
        production_ops,
        production_orchestration,
        deployment_readiness,
        attention_items,
    }
}

pub(crate) fn build_agent_release_deployment_readiness(
    audit_logs: &[AuditLog],
    generated_at: DateTime<Utc>,
    controller_required: bool,
    controller_configured: bool,
) -> AgentReleaseDeploymentReadiness {
    let latest_validation = audit_logs
        .iter()
        .filter(|log| log.action == "agent.release_deployment_validation_run")
        .max_by_key(|log| log.created_at);
    let controller_validation_logs = audit_logs
        .iter()
        .filter(|log| {
            log.action == "agent.release_deployment_validation_run"
                && log
                    .details
                    .get("controller_execution")
                    .and_then(|execution| execution.get("attempted"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
        })
        .collect::<Vec<_>>();
    let controller_execution_count = controller_validation_logs.len();
    let controller_failed_count = controller_validation_logs
        .iter()
        .filter(|log| {
            log.details
                .get("controller_execution")
                .and_then(|execution| execution.get("status"))
                .and_then(Value::as_str)
                .is_some_and(|status| status != "validated")
        })
        .count();
    let latest_validation_at = latest_validation.map(|log| log.created_at);
    let latest_validation_age_hours =
        latest_validation_at.map(|created_at| (generated_at - created_at).num_hours());
    let latest_validation_status = latest_validation
        .and_then(|log| log.details.get("status"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let latest_validation_healthy = latest_validation_status.as_deref() == Some("healthy");
    let release_count = latest_validation
        .and_then(|log| log.details.get("release_count"))
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let pending_count = latest_validation
        .and_then(|log| log.details.get("pending_count"))
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let promoted_count = latest_validation
        .and_then(|log| log.details.get("promoted_count"))
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let rejected_count = latest_validation
        .and_then(|log| log.details.get("rejected_count"))
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let rolled_back_count = latest_validation
        .and_then(|log| log.details.get("rolled_back_count"))
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let latest_controller_status = latest_validation
        .and_then(|log| log.details.get("controller_execution"))
        .and_then(|execution| execution.get("status"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let latest_controller_age_hours = latest_validation
        .filter(|_| latest_controller_status.is_some())
        .map(|log| (generated_at - log.created_at).num_hours());
    let controller_evidence_fresh =
        latest_controller_age_hours.is_some_and(|age_hours| age_hours < 24);
    let latest_controller_validated = latest_controller_status.as_deref() == Some("validated");
    let mut blocking_reasons = Vec::new();

    if latest_validation.is_none() {
        blocking_reasons.push("agent release deployment validation has not run".to_string());
    }
    if latest_validation.is_some() && !latest_validation_healthy {
        blocking_reasons
            .push("latest agent release deployment validation was not healthy".to_string());
    }
    if latest_validation.is_some() && release_count == 0 {
        blocking_reasons
            .push("agent release deployment validation covered no releases".to_string());
    }
    if latest_validation_age_hours.is_some_and(|hours| hours >= 24) {
        blocking_reasons.push("agent release deployment validation evidence is stale".to_string());
    }
    if controller_required && !controller_configured {
        blocking_reasons
            .push("agent release deployment controller is required but not configured".to_string());
    }
    if controller_required && controller_configured && !latest_controller_validated {
        blocking_reasons.push(
            "agent release deployment controller evidence is missing or not validated".to_string(),
        );
    }
    if controller_required && latest_controller_validated && !controller_evidence_fresh {
        blocking_reasons.push("agent release deployment controller evidence is stale".to_string());
    }

    let production_blocked = !blocking_reasons.is_empty();
    let status = if production_blocked {
        "blocked"
    } else {
        "ready"
    }
    .to_string();
    let message = if production_blocked {
        format!(
            "Agent release deployment validation is blocked: {}",
            blocking_reasons.join("; ")
        )
    } else {
        "Agent release deployment has recent healthy validation evidence".to_string()
    };

    AgentReleaseDeploymentReadiness {
        status,
        production_blocked,
        latest_validation_at,
        latest_validation_age_hours,
        latest_validation_status,
        latest_validation_healthy,
        release_count,
        pending_count,
        promoted_count,
        rejected_count,
        rolled_back_count,
        controller_required,
        controller_configured,
        latest_controller_status,
        latest_controller_age_hours,
        controller_evidence_fresh,
        latest_controller_validated,
        controller_execution_count,
        controller_failed_count,
        deployment_validated: !production_blocked,
        blocking_reasons,
        message,
    }
}

pub(crate) fn build_agent_release_production_ops_readiness(
    latest_run: Option<&AgentReleaseAutomationRunRecord>,
    rollout_summary: &AgentReleaseRolloutSummary,
    generated_at: DateTime<Utc>,
) -> AgentReleaseProductionOpsReadiness {
    let latest_run_age_hours = latest_run.map(|run| (generated_at - run.ran_at).num_hours());
    let latest_run_status = latest_run.map(|run| run.status.clone());
    let (status, production_blocked, message) = if rollout_summary.expired_pending_count > 0 {
        (
            "blocked",
            true,
            "Agent release production rollout is blocked by expired pending release request(s)"
                .to_string(),
        )
    } else if rollout_summary.stale_pending_count > 0 {
        (
            "blocked",
            true,
            "Agent release production rollout is blocked by stale pending release request(s)"
                .to_string(),
        )
    } else {
        match latest_run {
            None => (
                "blocked",
                true,
                "Agent release production rollout is blocked until release automation supervision has run"
                    .to_string(),
            ),
            Some(run) if (generated_at - run.ran_at).num_hours() >= 24 => (
                "stale",
                true,
                "Agent release production rollout is blocked until release automation supervision is refreshed"
                    .to_string(),
            ),
            Some(run) if run.status == "skipped" && rollout_summary.auto_pending_count > 0 => (
                "blocked",
                true,
                "Agent release production rollout is blocked because automation skipped auto-pending release request(s)"
                    .to_string(),
            ),
            Some(_) if rollout_summary.pending_count > 0 => (
                "attention",
                true,
                "Agent release production rollout is blocked while release request(s) remain pending"
                    .to_string(),
            ),
            Some(_) => (
                "ready",
                false,
                "Agent release automation supervision is fresh and no pending production release requests remain"
                    .to_string(),
            ),
        }
    };
    AgentReleaseProductionOpsReadiness {
        status: status.to_string(),
        production_blocked,
        pending_count: rollout_summary.pending_count,
        auto_pending_count: rollout_summary.auto_pending_count,
        manual_pending_count: rollout_summary.manual_pending_count,
        expired_pending_count: rollout_summary.expired_pending_count,
        stale_pending_count: rollout_summary.stale_pending_count,
        latest_run_status,
        latest_run_age_hours,
        message,
    }
}

pub(crate) fn build_agent_release_production_orchestration_readiness(
    latest_run: Option<&AgentReleaseAutomationRunRecord>,
    rollout_summary: &AgentReleaseRolloutSummary,
    audit_logs: &[AuditLog],
    generated_at: DateTime<Utc>,
    controller_required: bool,
    controller_configured: bool,
) -> AgentReleaseProductionOrchestrationReadiness {
    let automation_supervision_fresh =
        latest_run.is_some_and(|run| (generated_at - run.ran_at).num_hours() < 6);
    let pending_clear = rollout_summary.pending_count == 0
        && rollout_summary.auto_pending_count == 0
        && rollout_summary.manual_pending_count == 0;
    let expired_clear = rollout_summary.expired_pending_count == 0;
    let stale_clear = rollout_summary.stale_pending_count == 0;
    let skipped_automation_clear = latest_run.is_some_and(|run| run.skipped_count == 0);
    let manual_approval_clear = rollout_summary.manual_pending_count == 0;
    let latest_controller_log = audit_logs
        .iter()
        .filter(|log| log.action == "agent.release_orchestration_validation_run")
        .max_by_key(|log| log.created_at);
    let latest_controller_status = latest_controller_log
        .and_then(|log| {
            log.details
                .get("controller_execution")
                .and_then(|execution| execution.get("status"))
                .and_then(Value::as_str)
        })
        .map(str::to_string);
    let latest_controller_age_hours = latest_controller_log
        .filter(|_| latest_controller_status.is_some())
        .map(|log| (generated_at - log.created_at).num_hours());
    let controller_evidence_fresh =
        latest_controller_age_hours.is_some_and(|age_hours| age_hours < 24);
    let latest_controller_validated = latest_controller_status.as_deref() == Some("validated");
    let mut blocking_reasons = Vec::new();

    if !automation_supervision_fresh {
        blocking_reasons.push("fresh release automation supervision is missing".to_string());
    }
    if !pending_clear {
        blocking_reasons.push("pending production release requests remain".to_string());
    }
    if !expired_clear {
        blocking_reasons.push("expired production release requests remain".to_string());
    }
    if !stale_clear {
        blocking_reasons.push("stale production release requests remain".to_string());
    }
    if !skipped_automation_clear {
        blocking_reasons.push("latest release automation skipped eligible work".to_string());
    }
    if !manual_approval_clear {
        blocking_reasons.push("manual release approval steps remain".to_string());
    }
    if controller_required && !controller_configured {
        blocking_reasons.push(
            "agent release orchestration controller is required but not configured".to_string(),
        );
    }
    if controller_required && controller_configured && !latest_controller_validated {
        blocking_reasons.push(
            "agent release orchestration controller evidence is missing or not validated"
                .to_string(),
        );
    }
    if controller_required && latest_controller_validated && !controller_evidence_fresh {
        blocking_reasons
            .push("agent release orchestration controller evidence is stale".to_string());
    }

    let production_blocked = !blocking_reasons.is_empty();
    let status = if production_blocked {
        "blocked"
    } else {
        "ready"
    }
    .to_string();
    let latest_run_status = latest_run.map(|run| run.status.clone());
    let message = if production_blocked {
        format!(
            "Agent release production orchestration is blocked: {}",
            blocking_reasons.join("; ")
        )
    } else {
        "Agent release production orchestration has fresh automation supervision, no pending releases, no stale or expired requests, and no skipped automation".to_string()
    };

    AgentReleaseProductionOrchestrationReadiness {
        status,
        production_blocked,
        automation_supervision_fresh,
        latest_run_status,
        pending_clear,
        expired_clear,
        stale_clear,
        skipped_automation_clear,
        manual_approval_clear,
        controller_required,
        controller_configured,
        latest_controller_status,
        latest_controller_age_hours,
        controller_evidence_fresh,
        latest_controller_validated,
        blocking_reasons,
        message,
    }
}

pub(crate) fn agent_release_automation_run_from_audit_log(
    log: &AuditLog,
) -> Option<AgentReleaseAutomationRunRecord> {
    if log.action != "agent.release_promotion_due_run" {
        return None;
    }
    let promoted_count = json_usize(&log.details, "promoted_count");
    let rejected_count = json_usize(&log.details, "rejected_count");
    let skipped_count = json_usize(&log.details, "skipped_count");
    let status = log
        .details
        .get("status")
        .and_then(Value::as_str)
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            if promoted_count > 0 || rejected_count > 0 {
                "processed".to_string()
            } else if skipped_count > 0 {
                "skipped".to_string()
            } else {
                "no_pending".to_string()
            }
        });
    Some(AgentReleaseAutomationRunRecord {
        id: log.id,
        status,
        pending_count: json_usize(&log.details, "pending_count"),
        promoted_count,
        rejected_count,
        skipped_count,
        ran_at: log.created_at,
    })
}

pub(crate) enum ReleaseAutomationDecision {
    Promote,
    Skip(String),
}

pub(crate) fn normalize_apollo_release_policy(
    input: &ApolloReleasePolicyInput,
) -> Result<Value, AppError> {
    let mut obj = serde_json::Map::new();
    if let Some(raw_scope) = input.rollout_scope.as_deref() {
        let trimmed = raw_scope.trim();
        if trimmed.is_empty() {
            return Err(AppError::bad_request(
                "apollo.rollout_scope must not be empty",
            ));
        }
        let lower = trimmed.to_ascii_lowercase();
        let valid = matches!(
            lower.as_str(),
            "behavior_only"
                | "behavior"
                | "agent_behavior_only"
                | "prompt_only"
                | "runtime"
                | "runtime_artifact"
                | "artifact"
                | "apollo"
                | "agent"
                | "pack"
                | "pack_artifact"
                | "agent-pack"
                | "agent_pack"
                | "overlay"
                | "function"
        );
        if !valid {
            return Err(AppError::bad_request(format!(
                "unsupported apollo.rollout_scope '{trimmed}'"
            )));
        }
        obj.insert("rollout_scope".to_string(), json!(trimmed));
    }
    if let Some(value) = input.require_runtime_rollout {
        obj.insert("require_runtime_rollout".to_string(), json!(value));
    }
    if let Some(raw_digest) = input.archive_digest.as_deref() {
        let digest = raw_digest.trim().to_ascii_lowercase();
        if !is_valid_sha256_hex(&digest) {
            return Err(AppError::bad_request(format!(
                "apollo.archive_digest '{raw_digest}' must be a valid 64-hex SHA-256 digest"
            )));
        }
        obj.insert("archive_digest".to_string(), json!(digest));
    }
    for (key, value) in [
        ("solution", input.solution.as_deref()),
        ("solution_version", input.solution_version.as_deref()),
        ("kind", input.kind.as_deref()),
        ("oci_image", input.oci_image.as_deref()),
        ("channel", input.channel.as_deref()),
        ("installation_id", input.installation_id.as_deref()),
        ("customer", input.customer.as_deref()),
        ("plan_id", input.plan_id.as_deref()),
        ("wave_id", input.wave_id.as_deref()),
        ("wave_solution", input.wave_solution.as_deref()),
    ] {
        if let Some(raw) = value {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(AppError::bad_request(format!(
                    "apollo.{key} must not be empty"
                )));
            }
            obj.insert(key.to_string(), json!(trimmed));
        }
    }
    if let Some(map) = input.environment_installations.as_ref() {
        let mut normalized = serde_json::Map::new();
        for (env_key, installation_id) in map {
            let env_trimmed = env_key.trim();
            let id_trimmed = installation_id.trim();
            if env_trimmed.is_empty() || id_trimmed.is_empty() {
                return Err(AppError::bad_request(
                    "apollo.environment_installations keys and values must not be empty",
                ));
            }
            normalized.insert(env_trimmed.to_string(), json!(id_trimmed));
        }
        obj.insert(
            "environment_installations".to_string(),
            Value::Object(normalized),
        );
    }
    for (key, value) in [
        ("require_signature", input.require_signature),
        ("verify_wave", input.verify_wave),
        ("sync_desired", input.sync_desired),
        ("create_wave", input.create_wave),
    ] {
        if let Some(flag) = value {
            obj.insert(key.to_string(), json!(flag));
        }
    }
    let normalized_candidate_hex = if let Some(raw_cand) = input.candidate_digest.as_deref() {
        let Some(hex) = strip_sha256_prefix(raw_cand) else {
            return Err(AppError::bad_request(format!(
                "apollo.candidate_digest '{raw_cand}' must be a valid 64-hex SHA-256 digest"
            )));
        };
        obj.insert("candidate_digest".to_string(), json!(hex));
        Some(hex)
    } else {
        None
    };
    if let Some(raw_prov) = input.evolve_provenance.as_ref().filter(|v| !v.is_null()) {
        let parsed: ApolloEvolveProvenance =
            serde_json::from_value(raw_prov.clone()).map_err(|error| {
                AppError::bad_request(format!("invalid_evolve_provenance: {error}"))
            })?;
        let normalized = parsed.validate_and_normalize()?;
        if let Some(cand_hex) = normalized_candidate_hex.as_deref()
            && !constant_time_digest_eq(&normalized.candidate_digest, cand_hex)
        {
            return Err(AppError::conflict(
                "evolve_candidate_digest_mismatch: apollo.candidate_digest conflicts with apollo.evolve_provenance.candidate_digest",
            ));
        }
        obj.insert(
            "evolve_provenance".to_string(),
            serde_json::to_value(&normalized)?,
        );
    }
    Ok(Value::Object(obj))
}

pub(crate) fn normalize_release_automation_policy(
    auto_approve: Option<bool>,
    activate_after: Option<&str>,
    expires_at: Option<&str>,
    apollo: Option<&ApolloReleasePolicyInput>,
) -> Result<Value, AppError> {
    let activate_after = parse_optional_rfc3339("activate_after", activate_after)?;
    let expires_at = parse_optional_rfc3339("expires_at", expires_at)?;
    if let (Some(activate_after), Some(expires_at)) = (activate_after, expires_at)
        && activate_after >= expires_at
    {
        return Err(AppError::bad_request(
            "release automation activate_after must be before expires_at",
        ));
    }
    let mut policy = serde_json::Map::new();
    policy.insert(
        "auto_approve".to_string(),
        json!(auto_approve.unwrap_or(false)),
    );
    policy.insert("activate_after".to_string(), json!(activate_after));
    policy.insert("expires_at".to_string(), json!(expires_at));
    if let Some(apollo_input) = apollo {
        policy.insert(
            "apollo".to_string(),
            normalize_apollo_release_policy(apollo_input)?,
        );
    }
    Ok(Value::Object(policy))
}

pub(crate) fn release_automation_due_decision(
    release: &AgentRelease,
    now: DateTime<Utc>,
) -> ReleaseAutomationDecision {
    if release
        .approver_subject
        .as_deref()
        .is_some_and(|subject| !subject.trim().is_empty() && subject.trim() != "system")
    {
        return ReleaseAutomationDecision::Skip("delegated_human_approver".to_string());
    }
    if release
        .automation_policy
        .get("auto_approve")
        .and_then(Value::as_bool)
        != Some(true)
    {
        return ReleaseAutomationDecision::Skip("auto_approve_disabled".to_string());
    }
    if let Some(activate_after) = release_automation_time(release, "activate_after")
        && now < activate_after
    {
        return ReleaseAutomationDecision::Skip("activation_window_not_open".to_string());
    }
    let score = release.eval_score.unwrap_or(0.0);
    if score < release.min_score {
        return ReleaseAutomationDecision::Skip("eval_score_below_minimum".to_string());
    }
    ReleaseAutomationDecision::Promote
}

pub(crate) fn release_automation_is_expired(release: &AgentRelease, now: DateTime<Utc>) -> bool {
    release_automation_time(release, "expires_at").is_some_and(|expires_at| now > expires_at)
}

pub(crate) fn release_automation_time(
    release: &AgentRelease,
    field: &str,
) -> Option<DateTime<Utc>> {
    release
        .automation_policy
        .get(field)
        .and_then(Value::as_str)
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.with_timezone(&Utc))
}

pub(crate) fn build_agent_release_rollout_summary(
    releases: Vec<AgentRelease>,
    now: DateTime<Utc>,
) -> AgentReleaseRolloutSummary {
    let mut by_status = BTreeMap::new();
    let mut by_environment = BTreeMap::new();
    let mut latest_promoted = BTreeMap::<String, AgentReleaseLatestPromotion>::new();
    let mut attention_items = Vec::new();
    let mut pending_count = 0usize;
    let mut promoted_count = 0usize;
    let mut rejected_count = 0usize;
    let mut rolled_back_count = 0usize;
    let mut auto_pending_count = 0usize;
    let mut manual_pending_count = 0usize;
    let mut expired_pending_count = 0usize;
    let mut expiring_soon_count = 0usize;
    let mut stale_pending_count = 0usize;
    let expiring_soon_cutoff = now + chrono::Duration::hours(24);
    let stale_cutoff = now - chrono::Duration::hours(24);

    for release in &releases {
        *by_status.entry(release.status.clone()).or_insert(0) += 1;
        *by_environment
            .entry(release.environment.clone())
            .or_insert(0) += 1;

        match release.status.as_str() {
            "pending_approval" | "promotion_in_progress" | "promotion_failed" => {
                pending_count += 1;
                let auto_approve = release
                    .automation_policy
                    .get("auto_approve")
                    .and_then(Value::as_bool)
                    == Some(true);
                if auto_approve {
                    auto_pending_count += 1;
                } else {
                    manual_pending_count += 1;
                }
                let activate_after = release_automation_time(release, "activate_after");
                let expires_at = release_automation_time(release, "expires_at");
                let mut reasons = Vec::new();
                if release.status == "promotion_in_progress" {
                    reasons.push("promotion_reconciliation_in_progress".to_string());
                } else {
                    if release.status == "promotion_failed" {
                        reasons.push("promotion_failed_retryable".to_string());
                    }
                    if expires_at.is_some_and(|expires_at| now > expires_at) {
                        expired_pending_count += 1;
                        reasons.push("expired_pending".to_string());
                    } else if expires_at
                        .is_some_and(|expires_at| expires_at <= expiring_soon_cutoff)
                    {
                        expiring_soon_count += 1;
                        reasons.push("expiring_soon".to_string());
                    }
                }
                if release
                    .requested_at
                    .is_some_and(|requested_at| requested_at < stale_cutoff)
                {
                    stale_pending_count += 1;
                    reasons.push("stale_pending".to_string());
                }
                if release.status != "promotion_in_progress" {
                    match release_automation_due_decision(release, now) {
                        ReleaseAutomationDecision::Promote => {
                            reasons.push("automation_ready".to_string());
                        }
                        ReleaseAutomationDecision::Skip(reason) => {
                            reasons.push(reason);
                        }
                    }
                }
                attention_items.push(AgentReleaseAttentionItem {
                    release_id: release.id,
                    agent_id: release.agent_id,
                    agent_version_id: release.agent_version_id,
                    environment: release.environment.clone(),
                    status: release.status.clone(),
                    reason: reasons.join(","),
                    requested_by: release.requested_by.clone(),
                    approver_subject: release.approver_subject.clone(),
                    requested_at: release.requested_at,
                    activate_after,
                    expires_at,
                    eval_score: release.eval_score,
                    min_score: release.min_score,
                });
            }
            "promoted" => {
                promoted_count += 1;
                if let Some(promoted_at) = release.promoted_at {
                    let candidate = AgentReleaseLatestPromotion {
                        environment: release.environment.clone(),
                        release_id: release.id,
                        agent_id: release.agent_id,
                        agent_version_id: release.agent_version_id,
                        promoted_at,
                        eval_score: release.eval_score,
                    };
                    let should_replace = latest_promoted
                        .get(&release.environment)
                        .is_none_or(|existing| existing.promoted_at < candidate.promoted_at);
                    if should_replace {
                        latest_promoted.insert(release.environment.clone(), candidate);
                    }
                }
            }
            "rejected" => rejected_count += 1,
            "rolled_back" => rolled_back_count += 1,
            _ => {}
        }
    }

    attention_items.sort_by(|left, right| {
        attention_priority(&left.reason)
            .cmp(&attention_priority(&right.reason))
            .then_with(|| left.environment.cmp(&right.environment))
            .then_with(|| left.release_id.cmp(&right.release_id))
    });

    AgentReleaseRolloutSummary {
        generated_at: now,
        release_count: releases.len(),
        by_status,
        by_environment,
        pending_count,
        promoted_count,
        rejected_count,
        rolled_back_count,
        auto_pending_count,
        manual_pending_count,
        expired_pending_count,
        expiring_soon_count,
        stale_pending_count,
        latest_promoted_by_environment: latest_promoted.into_values().collect(),
        attention_items,
    }
}

pub(crate) fn attention_priority(reason: &str) -> usize {
    if reason.contains("expired_pending") {
        0
    } else if reason.contains("eval_score_below_minimum") {
        1
    } else if reason.contains("stale_pending") {
        2
    } else if reason.contains("expiring_soon") {
        3
    } else if reason.contains("automation_ready") {
        4
    } else {
        5
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::Arc;

    use axum::extract::{Path, Query, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::{get, post, put};
    use axum::{Json, Router};
    use chrono::Utc;
    use serde_json::{Value, json};
    use tokio::sync::{Mutex, RwLock};
    use uuid::Uuid;

    use super::*;

    const TEST_APOLLO_TOKEN: &str = "apollo-test-operator-token-0123456789";
    const AGENT_DIGEST_V2: &str =
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const AGENT_DIGEST_V1: &str =
        "1111111111111111111111111111111111111111111111111111111111111111";
    const PACKS_DIGEST_V2: &str =
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const PACKS_DIGEST_V1: &str =
        "2222222222222222222222222222222222222222222222222222222222222222";
    const SOLVED_PLAN_DIGEST: &str =
        "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945";

    #[derive(Clone, Default)]
    struct MockApolloHubState {
        expected_token: String,
        releases: Arc<Mutex<Vec<Value>>>,
        installations: Arc<Mutex<Vec<Value>>>,
        waves: Arc<Mutex<Vec<Value>>>,
        wave_create_payloads: Arc<Mutex<Vec<Value>>>,
        change_requests: Arc<Mutex<Vec<Value>>>,
        solve_error: Arc<Mutex<Option<String>>>,
        solve_plan_digest: Arc<Mutex<String>>,
        requests: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl MockApolloHubState {
        fn new() -> Self {
            Self {
                expected_token: TEST_APOLLO_TOKEN.to_string(),
                releases: Arc::new(Mutex::new(Vec::new())),
                installations: Arc::new(Mutex::new(Vec::new())),
                waves: Arc::new(Mutex::new(Vec::new())),
                wave_create_payloads: Arc::new(Mutex::new(Vec::new())),
                change_requests: Arc::new(Mutex::new(Vec::new())),
                solve_error: Arc::new(Mutex::new(None)),
                solve_plan_digest: Arc::new(Mutex::new(SOLVED_PLAN_DIGEST.to_string())),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        async fn record(&self, method: &str, path: &str) {
            self.requests
                .lock()
                .await
                .push((method.to_string(), path.to_string()));
        }

        fn authorized(&self, headers: &HeaderMap) -> bool {
            let expected = format!("Bearer {}", self.expected_token);
            headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                == Some(expected.as_str())
        }
    }

    async fn mock_apollo_list_releases(
        State(hub): State<MockApolloHubState>,
        headers: HeaderMap,
        Query(params): Query<HashMap<String, String>>,
    ) -> (StatusCode, Json<Value>) {
        hub.record("GET", "/api/v1/releases").await;
        if !hub.authorized(&headers) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid bearer token" })),
            );
        }
        let releases = hub.releases.lock().await;
        let filtered: Vec<Value> = releases
            .iter()
            .filter(|item| {
                params
                    .get("solution")
                    .is_none_or(|sol| item.get("solution").and_then(Value::as_str) == Some(sol))
                    && params
                        .get("kind")
                        .is_none_or(|kind| item.get("kind").and_then(Value::as_str) == Some(kind))
                    && params
                        .get("channel")
                        .is_none_or(|ch| item.get("channel").and_then(Value::as_str) == Some(ch))
            })
            .cloned()
            .collect();
        (StatusCode::OK, Json(Value::Array(filtered)))
    }

    async fn mock_apollo_list_installations(
        State(hub): State<MockApolloHubState>,
        headers: HeaderMap,
        Query(params): Query<HashMap<String, String>>,
    ) -> (StatusCode, Json<Value>) {
        hub.record("GET", "/api/v1/installations").await;
        if !hub.authorized(&headers) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid bearer token" })),
            );
        }
        let installations = hub.installations.lock().await;
        let filtered: Vec<Value> = installations
            .iter()
            .filter(|item| {
                params
                    .get("customer")
                    .is_none_or(|cust| item.get("customer").and_then(Value::as_str) == Some(cust))
                    && params
                        .get("channel")
                        .is_none_or(|ch| item.get("channel").and_then(Value::as_str) == Some(ch))
            })
            .cloned()
            .collect();
        (StatusCode::OK, Json(Value::Array(filtered)))
    }

    async fn mock_apollo_set_desired(
        State(hub): State<MockApolloHubState>,
        Path(id): Path<String>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        hub.record("PUT", &format!("/api/v1/installations/{id}/desired"))
            .await;
        if !hub.authorized(&headers) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid bearer token" })),
            );
        }
        let mut installations = hub.installations.lock().await;
        let Some(inst) = installations
            .iter_mut()
            .find(|item| item.get("installationId").and_then(Value::as_str) == Some(id.as_str()))
        else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("Unknown installation: {id}") })),
            );
        };
        if let Some(desired) = inst.get_mut("desired").and_then(Value::as_object_mut) {
            if let Some(ver) = body.get("desiredSolutionVersion") {
                desired.insert("solutionVersion".to_string(), ver.clone());
            }
            if let Some(digest) = body.get("desiredArchiveDigest") {
                desired.insert("archiveDigest".to_string(), digest.clone());
            }
        }
        (StatusCode::OK, Json(inst.clone()))
    }

    async fn mock_apollo_set_overlay(
        State(hub): State<MockApolloHubState>,
        Path(id): Path<String>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        hub.record("PUT", &format!("/api/v1/installations/{id}/overlay"))
            .await;
        if !hub.authorized(&headers) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid bearer token" })),
            );
        }
        let mut installations = hub.installations.lock().await;
        let Some(inst) = installations
            .iter_mut()
            .find(|item| item.get("installationId").and_then(Value::as_str) == Some(id.as_str()))
        else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("Unknown installation: {id}") })),
            );
        };
        if let Some(desired) = inst.get_mut("desired").and_then(Value::as_object_mut) {
            if let Some(digest) = body.get("overlayDigest") {
                desired.insert("overlayDigest".to_string(), digest.clone());
            }
            if let Some(cfg_digest) = body.get("overlayConfigDigest") {
                desired.insert("overlayConfigDigest".to_string(), cfg_digest.clone());
            }
        }
        (StatusCode::OK, Json(inst.clone()))
    }

    async fn mock_apollo_solve(
        State(hub): State<MockApolloHubState>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        hub.record("POST", "/api/v1/solve").await;
        if !hub.authorized(&headers) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid bearer token" })),
            );
        }
        if let Some(err) = hub.solve_error.lock().await.clone() {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": err })));
        }
        let target_product = body
            .get("targetProduct")
            .and_then(Value::as_str)
            .unwrap_or("mdn-agents");
        let target_version = body
            .get("targetVersion")
            .and_then(Value::as_str)
            .unwrap_or("0.1.1");
        let target_digest = body
            .get("targetDigest")
            .and_then(Value::as_str)
            .unwrap_or(AGENT_DIGEST_V2);
        let plan_digest = hub.solve_plan_digest.lock().await.clone();
        (
            StatusCode::OK,
            Json(json!({
                "target": {
                    "product": target_product,
                    "version": target_version,
                    "archiveDigest": target_digest,
                    "kind": "agent",
                },
                "channel": "release",
                "planDigest": plan_digest,
                "upToDate": true,
                "requiresMaintenanceWindow": false,
                "steps": [],
            })),
        )
    }

    async fn mock_apollo_list_waves(
        State(hub): State<MockApolloHubState>,
        headers: HeaderMap,
    ) -> (StatusCode, Json<Value>) {
        hub.record("GET", "/api/v1/waves").await;
        if !hub.authorized(&headers) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid bearer token" })),
            );
        }
        let waves = hub.waves.lock().await.clone();
        (StatusCode::OK, Json(Value::Array(waves)))
    }

    async fn mock_apollo_create_wave(
        State(hub): State<MockApolloHubState>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        hub.record("POST", "/api/v1/waves").await;
        if !hub.authorized(&headers) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid bearer token" })),
            );
        }
        hub.wave_create_payloads.lock().await.push(body.clone());
        let solution = body
            .get("solution")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let solution_version = body
            .get("solutionVersion")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let archive_digest = body
            .get("archiveDigest")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let channel_filter = body.get("channel").and_then(Value::as_str);
        let stage_filter = body.get("stage").and_then(Value::as_str);

        // Mirrors real MDN-Apollo `fleet.mjs:1457-1459`: wave eligibility filters by `entry.desired.solution === solution`.
        let installations = hub.installations.lock().await;
        let targets: Vec<Value> = installations
            .iter()
            .filter(|entry| {
                let desired_solution = entry
                    .get("desired")
                    .and_then(|d| d.get("solution"))
                    .and_then(Value::as_str);
                let stage_ok = stage_filter
                    .is_none_or(|s| entry.get("stage").and_then(Value::as_str) == Some(s));
                let channel_ok = channel_filter
                    .is_none_or(|c| entry.get("channel").and_then(Value::as_str) == Some(c));
                desired_solution == Some(solution.as_str()) && stage_ok && channel_ok
            })
            .filter_map(|entry| {
                let id = entry.get("installationId").and_then(Value::as_str)?;
                Some(json!({
                    "installationId": id,
                    "batchIndex": 0,
                    "state": "pending",
                    "detail": Value::Null,
                }))
            })
            .collect();
        drop(installations);

        if targets.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": format!("No eligible installations to roll out {solution}@{solution_version}")
                })),
            );
        }

        let wave = json!({
            "id": format!("wave-{}", Uuid::new_v4()),
            "solution": solution,
            "solutionVersion": solution_version,
            "archiveDigest": archive_digest,
            "channel": channel_filter,
            "stage": stage_filter,
            "state": "pending",
            "haltReason": Value::Null,
            "targets": targets,
        });
        hub.waves.lock().await.push(wave.clone());
        (StatusCode::CREATED, Json(wave))
    }

    async fn mock_apollo_list_change_requests(
        State(hub): State<MockApolloHubState>,
        headers: HeaderMap,
        Query(params): Query<HashMap<String, String>>,
    ) -> (StatusCode, Json<Value>) {
        hub.record("GET", "/api/v1/change-requests").await;
        if !hub.authorized(&headers) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Unauthorized: invalid bearer token" })),
            );
        }
        let crs = hub.change_requests.lock().await;
        let filtered: Vec<Value> = crs
            .iter()
            .filter(|cr| {
                params.get("installationId").is_none_or(|id| {
                    cr.get("installationId").and_then(Value::as_str) == Some(id.as_str())
                })
            })
            .cloned()
            .collect();
        (StatusCode::OK, Json(Value::Array(filtered)))
    }

    async fn spawn_mock_apollo_hub(
        hub: MockApolloHubState,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("apollo mock listener");
        let addr = listener.local_addr().expect("apollo mock addr");
        let router = Router::new()
            .route("/api/v1/releases", get(mock_apollo_list_releases))
            .route("/api/v1/installations", get(mock_apollo_list_installations))
            .route(
                "/api/v1/installations/{id}/desired",
                put(mock_apollo_set_desired),
            )
            .route(
                "/api/v1/installations/{id}/overlay",
                put(mock_apollo_set_overlay),
            )
            .route("/api/v1/solve", post(mock_apollo_solve))
            .route(
                "/api/v1/waves",
                get(mock_apollo_list_waves).post(mock_apollo_create_wave),
            )
            .route(
                "/api/v1/change-requests",
                get(mock_apollo_list_change_requests),
            )
            .with_state(hub);
        let handle = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("serve mock apollo hub");
        });
        (format!("http://{addr}"), handle)
    }

    fn signed_apollo_release_json(
        solution: &str,
        version: &str,
        kind: &str,
        digest: &str,
        signed: bool,
        recalled: bool,
    ) -> Value {
        json!({
            "archiveDigest": digest,
            "solution": solution,
            "solutionVersion": version,
            "kind": kind,
            "ociImage": if kind == "agent" {
                Value::String(format!("ghcr.io/proerror77/mdn-agents/mdn-agents-api@sha256:{digest}"))
            } else {
                Value::Null
            },
            "channel": "release",
            "foundryVersion": Value::Null,
            "dependencies": {},
            "compatibility": { "foundry": ">=0.1.0" },
            "migration": { "mode": "online", "reversible": false },
            "signature": if signed {
                json!({
                    "format": "mdn-apollo-release-signature-v1",
                    "solution": solution,
                    "solutionVersion": version,
                    "kind": kind,
                    "archiveDigest": digest,
                    "channel": "release",
                    "signedAt": "2026-12-06T00:00:00.000Z",
                    "signature": {
                        "algorithm": "ed25519",
                        "keyId": "publisher-prod-2026",
                        "value": "ZmFrZS1lZDI1NTE5LXNpZ25hdHVyZQ=="
                    }
                })
            } else {
                Value::Null
            },
            "signed": signed,
            "registeredAt": "2026-12-06T00:00:00.000Z",
            "recalled": recalled,
            "recallReason": if recalled { json!("canary regression detected") } else { Value::Null },
        })
    }

    fn installation_status_json(
        installation_id: &str,
        stage: &str,
        desired_solution: &str,
        desired_version: &str,
        desired_digest: &str,
        actual_digest: &str,
        health_status: &str,
        blocked_reason: Option<&str>,
        components: Option<Value>,
    ) -> Value {
        let drift = if blocked_reason.is_some() {
            "blocked"
        } else if health_status != "healthy" {
            "unhealthy"
        } else if actual_digest != desired_digest {
            "outdated"
        } else {
            "in_sync"
        };
        json!({
            "installationId": installation_id,
            "customer": "acme",
            "stage": stage,
            "channel": "release",
            "desired": {
                "solution": desired_solution,
                "solutionVersion": desired_version,
                "archiveDigest": desired_digest,
                "overlayDigest": Value::Null,
                "overlayConfigDigest": Value::Null,
                "recalled": false
            },
            "actual": {
                "solution": desired_solution,
                "solutionVersion": desired_version,
                "archiveDigest": actual_digest,
                "foundryVersion": "0.12.0",
                "components": components.clone().unwrap_or_else(|| json!({})),
            },
            "healthStatus": health_status,
            "lastReportedAt": "2026-12-06T12:00:00.000Z",
            "lastHeartbeatAt": "2026-12-06T12:00:00.000Z",
            "lastVerifiedAt": if health_status == "healthy" { json!("2026-12-06T12:00:00.000Z") } else { Value::Null },
            "lastSuccessfulProbeAt": if health_status == "healthy" { json!("2026-12-06T12:00:00.000Z") } else { Value::Null },
            "blockedReason": blocked_reason,
            "signatureVerified": true,
            "paused": false,
            "pauseReason": Value::Null,
            "autoPauseOnUnhealthy": true,
            "requireApproval": false,
            "minApprovals": 1,
            "maintenanceWindow": Value::Null,
            "components": components.unwrap_or_else(|| json!({})),
            "heartbeatTimeoutSeconds": Value::Null,
            "staleNotifiedAt": Value::Null,
            "spokeKeyRotationInProgress": false,
            "drift": drift,
        })
    }

    fn test_app_state() -> AppState {
        AppState {
            process_role: ProcessRole::Worker,
            store: StoreBackend::Memory(Arc::new(RwLock::new(MemoryStore::default()))),
            execution_queue: ExecutionQueue::default(),
            execution_worker: Arc::new(InlineExecutionWorker),
            authorizer: Arc::new(RoleBasedAuthorizer),
            observability_config: ObservabilityConfig {
                service_name: "mdn-agents-api-apollo-test".to_string(),
                otlp_endpoint: None,
                collector_health_endpoint: None,
                sample_ratio: 1.0,
            },
            telemetry_exporter: Arc::new(ReservedTelemetryExporter),
            mcp_gateway_config: None,
            mcp_gateway_client: Arc::new(ReservedMcpGatewayClient),
            codex_app_server_config: None,
            codex_app_server_client: Arc::new(ReservedCodexAppServerClient),
            eval_judge_config: None,
            eval_judge_client: Arc::new(ReservedEvalJudgeClient),
            evolve_synthesizer: None,
            cost_alert_webhook_url: None,
            cost_alert_email_relay_url: None,
            cost_alert_smtp_config: None,
            approval_webhook_url: None,
            workspace_root: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../.mdn-agents/test-workspaces"),
            tenant_id: Uuid::parse_str("00000000-0000-4000-8000-000000000001").expect("valid uuid"),
            tenant_runtime_mode: TenantRuntimeMode::SingleRuntimeTenant,
            policy: runtime_policy(PolicyConfig::default()),
        }
    }

    async fn seed_auto_approvable_release(
        state: &AppState,
        environment: &str,
        automation_policy: Value,
    ) -> AgentRelease {
        if state.list_agents().await.expect("list agents").is_empty() {
            state.seed_demo_agent().await.expect("seed demo agent");
        }
        let agent = state
            .list_agents()
            .await
            .expect("list agents")
            .into_iter()
            .next()
            .expect("seeded agent");
        let version = state
            .current_agent_version(agent.id)
            .await
            .expect("agent version");
        let now = Utc::now();
        let release = AgentRelease {
            id: Uuid::new_v4(),
            agent_id: agent.id,
            agent_version_id: version.id,
            environment: environment.to_string(),
            status: "pending_approval".to_string(),
            eval_run_id: Some(Uuid::new_v4()),
            eval_score: Some(1.0),
            min_score: 0.9,
            requested_by: Some("release-requester".to_string()),
            requested_at: Some(now),
            request_reason: Some("apollo bridge test".to_string()),
            approver_subject: Some("system".to_string()),
            decision_by: None,
            decided_at: None,
            decision_reason: None,
            promoted_by: None,
            promoted_at: None,
            automation_policy,
            delivery_mode: crate::default_evolve_delivery_mode_string(),
            candidate_digest: None,
            apollo_archive_digest: None,
            evolve_provenance_json: None,
            promotion_readback_json: None,
            created_at: now,
        };
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("test requires memory store");
        };
        inner
            .write()
            .await
            .agent_releases
            .insert(release.id, release.clone());
        release
    }

    fn sample_release(automation_policy: Value) -> AgentRelease {
        let now = Utc::now();
        AgentRelease {
            id: Uuid::new_v4(),
            agent_id: Uuid::new_v4(),
            agent_version_id: Uuid::new_v4(),
            environment: "prod".to_string(),
            status: "promotion_in_progress".to_string(),
            eval_run_id: Some(Uuid::new_v4()),
            eval_score: Some(1.0),
            min_score: 0.9,
            requested_by: Some("release-requester".to_string()),
            requested_at: Some(now),
            request_reason: Some("unit test".to_string()),
            approver_subject: Some("system".to_string()),
            decision_by: None,
            decided_at: None,
            decision_reason: None,
            promoted_by: None,
            promoted_at: None,
            automation_policy,
            delivery_mode: crate::default_evolve_delivery_mode_string(),
            candidate_digest: None,
            apollo_archive_digest: None,
            evolve_provenance_json: None,
            promotion_readback_json: None,
            created_at: now,
        }
    }

    #[test]
    fn apollo_controller_mode_detection_preserves_generic_webhook_compat() {
        let empty = |_: &str| None;
        assert!(!agent_release_controller_configured(&empty));

        let generic_only = |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_URL" => {
                Some("http://127.0.0.1:9000/release".to_string())
            }
            _ => None,
        };
        assert!(agent_release_controller_configured(&generic_only));
        assert_eq!(
            resolve_agent_release_controller_mode(&generic_only, &sample_release(json!({})))
                .expect("generic mode"),
            AgentReleaseControllerMode::GenericWebhook
        );

        let apollo_url_only = |key: &str| match key {
            "MDN_AGENTS_APOLLO_HUB_URL" => Some("http://127.0.0.1:8090".to_string()),
            _ => None,
        };
        assert!(agent_release_controller_configured(&apollo_url_only));
        assert_eq!(
            resolve_agent_release_controller_mode(&apollo_url_only, &sample_release(json!({})))
                .expect("apollo mode"),
            AgentReleaseControllerMode::Apollo
        );

        let apollo_mode_without_url = |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            _ => None,
        };
        assert!(!agent_release_controller_configured(
            &apollo_mode_without_url
        ));

        let webhook_mode_with_apollo_only = |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("webhook".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some("http://127.0.0.1:8090".to_string()),
            _ => None,
        };
        assert!(!agent_release_controller_configured(
            &webhook_mode_with_apollo_only
        ));

        let both_urls = |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_URL" => {
                Some("http://127.0.0.1:9000/release".to_string())
            }
            "MDN_AGENTS_APOLLO_HUB_URL" => Some("http://127.0.0.1:8090".to_string()),
            _ => None,
        };
        assert_eq!(
            resolve_agent_release_controller_mode(&both_urls, &sample_release(json!({})))
                .expect("generic default"),
            AgentReleaseControllerMode::GenericWebhook
        );
        assert_eq!(
            resolve_agent_release_controller_mode(
                &both_urls,
                &sample_release(json!({ "apollo": { "rollout_scope": "behavior_only" } })),
            )
            .expect("apollo policy routes to apollo"),
            AgentReleaseControllerMode::Apollo
        );
    }

    #[test]
    fn apollo_environment_installation_mapping_parses_json_and_kv() {
        let json_env = |key: &str| match key {
            "MDN_AGENTS_APOLLO_ENVIRONMENT_INSTALLATIONS" => {
                Some(r#"{"prod":"acme-prod-01","staging":"acme-staging-01"}"#.to_string())
            }
            _ => None,
        };
        assert_eq!(
            resolve_apollo_env_installation_mapping(&json_env, "prod").as_deref(),
            Some("acme-prod-01")
        );
        assert_eq!(
            resolve_apollo_env_installation_mapping(&json_env, "staging").as_deref(),
            Some("acme-staging-01")
        );
        assert_eq!(
            resolve_apollo_env_installation_mapping(&json_env, "dev"),
            None
        );

        let kv_env = |key: &str| match key {
            "MDN_AGENTS_APOLLO_ENVIRONMENT_INSTALLATIONS" => {
                Some("prod=acme-prod-02, staging = acme-staging-02".to_string())
            }
            _ => None,
        };
        assert_eq!(
            resolve_apollo_env_installation_mapping(&kv_env, "prod").as_deref(),
            Some("acme-prod-02")
        );
        assert_eq!(
            resolve_apollo_env_installation_mapping(&kv_env, "staging").as_deref(),
            Some("acme-staging-02")
        );
    }

    #[test]
    fn apollo_rollout_scope_classification_splits_behavior_only_and_runtime() {
        let empty = parse_apollo_policy_binding(&sample_release(json!({ "auto_approve": true })));
        assert_eq!(
            classify_apollo_rollout(&empty, false),
            ApolloRolloutClassification::BehaviorOnly
        );
        assert_eq!(
            classify_apollo_rollout(&empty, true),
            ApolloRolloutClassification::RuntimeArtifact {
                rollout_scope: "runtime_artifact".to_string()
            }
        );

        let explicit_behavior = parse_apollo_policy_binding(&sample_release(json!({
            "auto_approve": true,
            "apollo": { "rollout_scope": "behavior_only" }
        })));
        assert_eq!(
            classify_apollo_rollout(&explicit_behavior, false),
            ApolloRolloutClassification::BehaviorOnly
        );

        let conflicting = parse_apollo_policy_binding(&sample_release(json!({
            "apollo": {
                "rollout_scope": "behavior_only",
                "require_runtime_rollout": true
            }
        })));
        assert!(matches!(
            classify_apollo_rollout(&conflicting, false),
            ApolloRolloutClassification::Conflict {
                blocked_reason: "conflicting_rollout_scope",
                ..
            }
        ));

        for addon_kind in [
            "pack",
            "pack_artifact",
            "agent-pack",
            "agent_pack",
            "overlay",
            "function",
        ] {
            assert!(
                is_apollo_addon_kind(addon_kind),
                "expected is_apollo_addon_kind({addon_kind}) to be true"
            );
            let addon_binding = parse_apollo_policy_binding(&sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents-packs",
                    "kind": addon_kind,
                    "archive_digest": PACKS_DIGEST_V2
                }
            })));
            assert_eq!(
                classify_apollo_rollout(&addon_binding, false),
                ApolloRolloutClassification::RuntimeArtifact {
                    rollout_scope: "pack_artifact".to_string()
                },
                "addon kind '{addon_kind}' must classify as pack_artifact"
            );
        }

        // Partial flag-only or unmapped target payloads MUST classify as RuntimeArtifact (never silently BehaviorOnly)
        // and MUST conflict with `rollout_scope: "behavior_only"`.
        for partial_apollo in [
            json!({ "channel": "release" }),
            json!({ "customer": "acme" }),
            json!({ "require_signature": true }),
            json!({ "require_signature": false }),
            json!({ "verify_wave": true }),
            json!({ "sync_desired": true }),
            json!({ "create_wave": true }),
            json!({ "environment_installations": { "staging": "acme-stage-01" } }),
            json!({
                "verify_wave": true,
                "sync_desired": true,
                "channel": "release",
                "environment_installations": { "staging": "acme-stage-01" }
            }),
        ] {
            let partial = parse_apollo_policy_binding(&sample_release(json!({
                "apollo": partial_apollo.clone()
            })));
            assert_eq!(
                classify_apollo_rollout(&partial, false),
                ApolloRolloutClassification::RuntimeArtifact {
                    rollout_scope: "runtime_artifact".to_string()
                },
                "partial apollo payload must require runtime rollout: {partial_apollo}"
            );

            let mut conflict_apollo = partial_apollo.clone();
            conflict_apollo
                .as_object_mut()
                .expect("object")
                .insert("rollout_scope".to_string(), json!("behavior_only"));
            let conflict_binding = parse_apollo_policy_binding(&sample_release(json!({
                "apollo": conflict_apollo
            })));
            assert!(
                matches!(
                    classify_apollo_rollout(&conflict_binding, false),
                    ApolloRolloutClassification::Conflict {
                        blocked_reason: "conflicting_rollout_scope",
                        ..
                    }
                ),
                "behavior_only must conflict with partial apollo payload: {partial_apollo}"
            );
        }

        // Empty installation map and explicit false flags alone do not create an artifact binding.
        let inert_flags = parse_apollo_policy_binding(&sample_release(json!({
            "apollo": {
                "verify_wave": false,
                "sync_desired": false,
                "create_wave": false,
                "environment_installations": {}
            }
        })));
        assert_eq!(
            classify_apollo_rollout(&inert_flags, false),
            ApolloRolloutClassification::BehaviorOnly
        );
    }

    #[tokio::test]
    async fn behavior_only_agent_version_promotion_succeeds_without_touching_apollo_hub() {
        let hub = MockApolloHubState::new();
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let state = test_app_state();
        let explicit_release = seed_auto_approvable_release(
            &state,
            "prod",
            json!({
                "auto_approve": true,
                "apollo": {
                    "rollout_scope": "behavior_only",
                    "require_runtime_rollout": false
                }
            }),
        )
        .await;
        let implicit_release = seed_auto_approvable_release(
            &state,
            "staging",
            json!({
                "auto_approve": true
            }),
        )
        .await;

        let lookup = move |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_REQUIRED" => Some("true".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
            "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
            "MDN_AGENTS_APOLLO_SOLUTION" => Some("mdn-agents".to_string()),
            "MDN_AGENTS_APOLLO_ENVIRONMENT_INSTALLATIONS" => {
                Some(r#"{"prod":"acme-prod-01","staging":"acme-staging-01"}"#.to_string())
            }
            _ => None,
        };

        let run = execute_due_agent_release_promotions_with_lookup(&state, lookup)
            .await
            .expect("due release promotion run");

        assert!(run.controller_required);
        assert!(run.controller_configured);
        assert_eq!(run.promoted_count, 2);
        assert_eq!(run.skipped_count, 0);
        assert_eq!(run.controller_execution_count, 2);
        assert_eq!(run.controller_failed_count, 0);

        for release_id in [explicit_release.id, implicit_release.id] {
            let result = run
                .results
                .iter()
                .find(|entry| entry["release_id"] == release_id.to_string())
                .expect("result entry");
            assert_eq!(result["status"], "promoted");
            let exec = &result["controller_execution"];
            assert_eq!(exec["controller"], "apollo");
            assert_eq!(exec["status"], "promoted");
            assert_eq!(exec["rollout_scope"], "behavior_only");
            assert_eq!(exec["apollo_deployment_required"], false);
            assert_eq!(exec["release_id"], release_id.to_string());
            assert_eq!(
                exec["agent_version_id"],
                explicit_release.agent_version_id.to_string()
            );
        }

        // Apollo Hub must NOT receive any HTTP requests for behavior-only promotions.
        assert!(
            hub.requests.lock().await.is_empty(),
            "behavior-only promotion must not touch Apollo Hub"
        );

        let persisted = state
            .list_all_agent_releases()
            .await
            .expect("list releases");
        assert!(persisted.iter().all(|rel| rel.status == "promoted"));

        let audit_logs = state.list_audit_logs(None).await.expect("audit logs");
        assert!(audit_logs.iter().any(|log| {
            log.action == "agent.release_promotion_auto_approved"
                && log.resource_id == Some(explicit_release.id)
                && log.details["controller_execution"]["rollout_scope"] == "behavior_only"
                && log.details["controller_execution"]["apollo_deployment_required"] == false
        }));

        server.abort();
    }

    #[tokio::test]
    async fn apollo_bound_promotion_succeeds_when_hub_release_and_readback_match_healthy() {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                Some(json!({
                    "mdn-agents": {
                        "version": "0.1.1",
                        "archiveDigest": AGENT_DIGEST_V2,
                        "kind": "agent"
                    }
                })),
            ));
        hub.waves.lock().await.push(json!({
            "id": "wave-prod-2026-01",
            "solution": "mdn-agents",
            "solutionVersion": "0.1.1",
            "archiveDigest": AGENT_DIGEST_V2,
            "channel": "release",
            "stage": "prod",
            "state": "completed",
            "haltReason": Value::Null,
            "targets": [
                {
                    "installationId": "acme-prod-01",
                    "batchIndex": 0,
                    "state": "completed",
                    "detail": Value::Null
                }
            ]
        }));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let state = test_app_state();
        let release = seed_auto_approvable_release(
            &state,
            "prod",
            json!({
                "auto_approve": true,
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "plan_id": "wave-prod-2026-01",
                    "require_runtime_rollout": true
                }
            }),
        )
        .await;

        let lookup = move |key: &str| match key {
            "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
            "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
            "MDN_AGENTS_APOLLO_ENVIRONMENT_INSTALLATIONS" => {
                Some(r#"{"prod":"acme-prod-01"}"#.to_string())
            }
            _ => None,
        };

        let run = execute_due_agent_release_promotions_with_lookup(&state, lookup)
            .await
            .expect("apollo bound promotion run");

        assert_eq!(run.promoted_count, 1);
        assert_eq!(run.skipped_count, 0);
        assert_eq!(run.controller_execution_count, 1);
        assert_eq!(run.controller_failed_count, 0);

        let exec = &run.results[0]["controller_execution"];
        assert_eq!(exec["status"], "promoted");
        assert_eq!(exec["controller"], "apollo");
        assert_eq!(exec["rollout_scope"], "runtime_artifact");
        assert_eq!(exec["apollo_deployment_required"], true);
        assert_eq!(exec["release_id"], release.id.to_string());
        assert_eq!(
            exec["agent_version_id"],
            release.agent_version_id.to_string()
        );
        assert_eq!(exec["environment"], "prod");
        assert_eq!(exec["apollo_archive_digest"], AGENT_DIGEST_V2);
        assert_eq!(exec["apollo_release_digest"], AGENT_DIGEST_V2);
        assert_eq!(exec["apollo_plan_id"], "wave-prod-2026-01");
        assert_eq!(exec["apollo_plan_digest"], SOLVED_PLAN_DIGEST);
        assert_eq!(exec["apollo_wave_id"], "wave-prod-2026-01");
        assert_eq!(exec["apollo_installation_id"], "acme-prod-01");
        assert_eq!(exec["apollo_actual_digest"], AGENT_DIGEST_V2);
        assert_eq!(exec["apollo_health_status"], "healthy");
        assert_eq!(exec["apollo_blocked_reason"], Value::Null);
        assert_eq!(exec["apollo_readback"]["installation_id"], "acme-prod-01");
        assert_eq!(
            exec["apollo_readback"]["resolved_actual_digest"],
            AGENT_DIGEST_V2
        );
        assert_eq!(exec["apollo_readback"]["drift"], "in_sync");

        let recorded_routes = hub.requests.lock().await.clone();
        assert_eq!(
            recorded_routes,
            vec![
                ("GET".to_string(), "/api/v1/releases".to_string()),
                ("GET".to_string(), "/api/v1/installations".to_string()),
                ("POST".to_string(), "/api/v1/solve".to_string()),
                ("GET".to_string(), "/api/v1/waves".to_string()),
            ]
        );

        let audit_logs = state.list_audit_logs(None).await.expect("audit logs");
        assert!(audit_logs.iter().any(|log| {
            log.action == "agent.release_promotion_auto_approved"
                && log.resource_id == Some(release.id)
                && log.details["agent_version_id"] == release.agent_version_id.to_string()
                && log.details["controller_execution"]["apollo_archive_digest"] == AGENT_DIGEST_V2
                && log.details["controller_execution"]["apollo_installation_id"] == "acme-prod-01"
                && log.details["controller_execution"]["apollo_plan_id"] == "wave-prod-2026-01"
        }));

        server.abort();
    }

    #[tokio::test]
    async fn apollo_bound_agent_pack_promotion_verifies_component_readback() {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents-packs",
            "0.2.0",
            "agent-pack",
            PACKS_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                Some(json!({
                    "mdn-agents": {
                        "version": "0.1.1",
                        "archiveDigest": AGENT_DIGEST_V2,
                        "kind": "agent"
                    },
                    "mdn-agents-packs": {
                        "version": "0.2.0",
                        "archiveDigest": PACKS_DIGEST_V2,
                        "kind": "agent-pack"
                    }
                })),
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let release = sample_release(json!({
            "auto_approve": true,
            "apollo": {
                "solution": "mdn-agents-packs",
                "solution_version": "0.2.0",
                "kind": "agent-pack",
                "archive_digest": PACKS_DIGEST_V2,
                "installation_id": "acme-prod-01"
            }
        }));
        let hub_url_for_ok = hub_url.clone();
        let lookup = move |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url_for_ok.clone()),
            "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
            _ => None,
        };

        let ok_exec = execute_agent_release_controller(&lookup, &release, Utc::now())
            .await
            .expect("pack promotion verified");
        assert_eq!(ok_exec["status"], "promoted");
        assert_eq!(ok_exec["rollout_scope"], "pack_artifact");
        assert_eq!(ok_exec["apollo_actual_digest"], PACKS_DIGEST_V2);
        assert_eq!(
            ok_exec["apollo_readback"]["actual_component_digest"],
            PACKS_DIGEST_V2
        );

        // Now downgrade only the component pack digest in readback while base mdn-agents stays v2:
        // promotion MUST block on actual_digest_mismatch rather than matching base actual.archiveDigest!
        {
            let mut insts = hub.installations.lock().await;
            insts[0]["actual"]["components"]["mdn-agents-packs"]["archiveDigest"] =
                json!(PACKS_DIGEST_V1);
            insts[0]["components"]["mdn-agents-packs"]["archiveDigest"] = json!(PACKS_DIGEST_V1);
        }
        let blocked_exec = execute_agent_release_controller(&lookup, &release, Utc::now())
            .await
            .expect("pack promotion blocked");
        assert_eq!(blocked_exec["status"], "blocked");
        assert_eq!(
            blocked_exec["apollo_blocked_reason"],
            "actual_digest_mismatch"
        );
        assert_eq!(blocked_exec["apollo_actual_digest"], PACKS_DIGEST_V1);
        assert_eq!(blocked_exec["apollo_release_digest"], PACKS_DIGEST_V2);

        server.abort();
    }

    #[tokio::test]
    async fn apollo_bound_promotion_blocks_when_release_missing_mismatched_unsigned_or_recalled() {
        let hub = MockApolloHubState::new();
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                None,
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let make_lookup = || {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                _ => None,
            }
        };

        // Case (1): Digest missing in Hub catalog -> blocked via full promotion pipeline (never promoted!)
        let state = test_app_state();
        let missing_release = seed_auto_approvable_release(
            &state,
            "prod",
            json!({
                "auto_approve": true,
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01"
                }
            }),
        )
        .await;
        let run = execute_due_agent_release_promotions_with_lookup(&state, make_lookup())
            .await
            .expect("due promotion with missing release");
        assert_eq!(run.promoted_count, 0);
        assert_eq!(run.skipped_count, 1);
        assert_eq!(run.controller_failed_count, 1);
        assert_eq!(run.results[0]["reason"], "controller_not_promoted");
        assert_eq!(run.results[0]["controller_execution"]["status"], "blocked");
        assert_eq!(
            run.results[0]["controller_execution"]["apollo_blocked_reason"],
            "release_not_found"
        );
        let stored = state
            .list_all_agent_releases()
            .await
            .expect("list releases")
            .into_iter()
            .find(|r| r.id == missing_release.id)
            .expect("stored release");
        assert_eq!(stored.status, "promotion_failed");

        // Case (2): Version mismatch in Hub catalog
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.0",
            "agent",
            AGENT_DIGEST_V2,
            true,
            false,
        ));
        let version_mismatch = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01"
                }
            })),
            Utc::now(),
        )
        .await
        .expect("version mismatch blocked");
        assert_eq!(version_mismatch["status"], "blocked");
        assert_eq!(
            version_mismatch["apollo_blocked_reason"],
            "release_version_mismatch"
        );

        // Case (3): Unsigned release in Hub catalog
        *hub.releases.lock().await = vec![signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            false,
            false,
        )];
        let unsigned = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01"
                }
            })),
            Utc::now(),
        )
        .await
        .expect("unsigned release blocked");
        assert_eq!(unsigned["status"], "blocked");
        assert_eq!(unsigned["apollo_blocked_reason"], "release_unsigned");

        // Case (4): Recalled release in Hub catalog
        *hub.releases.lock().await = vec![signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            true,
            true,
        )];
        let recalled = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01"
                }
            })),
            Utc::now(),
        )
        .await
        .expect("recalled release blocked");
        assert_eq!(recalled["status"], "blocked");
        assert_eq!(recalled["apollo_blocked_reason"], "release_recalled");

        server.abort();
    }

    #[tokio::test]
    async fn apollo_bound_promotion_blocks_when_readback_older_digest_unhealthy_or_partial_rollback()
     {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            true,
            false,
        ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let make_lookup = || {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                _ => None,
            }
        };

        let policy = json!({
            "auto_approve": true,
            "apollo": {
                "solution": "mdn-agents",
                "solution_version": "0.1.1",
                "archive_digest": AGENT_DIGEST_V2,
                "installation_id": "acme-prod-01"
            }
        });

        // Case (1): Target installation is still running older digest v1
        *hub.installations.lock().await = vec![installation_status_json(
            "acme-prod-01",
            "prod",
            "mdn-agents",
            "0.1.1",
            AGENT_DIGEST_V2,
            AGENT_DIGEST_V1,
            "healthy",
            None,
            None,
        )];
        let state = test_app_state();
        let stale_release = seed_auto_approvable_release(&state, "prod", policy.clone()).await;
        let run = execute_due_agent_release_promotions_with_lookup(&state, make_lookup())
            .await
            .expect("due promotion blocked by stale digest");
        assert_eq!(run.promoted_count, 0);
        assert_eq!(run.skipped_count, 1);
        assert_eq!(run.controller_failed_count, 1);
        let stale_exec = &run.results[0]["controller_execution"];
        assert_eq!(stale_exec["status"], "blocked");
        assert_eq!(
            stale_exec["apollo_blocked_reason"],
            "actual_digest_mismatch"
        );
        assert_eq!(stale_exec["apollo_release_digest"], AGENT_DIGEST_V2);
        assert_eq!(stale_exec["apollo_actual_digest"], AGENT_DIGEST_V1);
        assert_eq!(stale_exec["apollo_installation_id"], "acme-prod-01");
        assert_eq!(stale_exec["apollo_health_status"], "healthy");
        let persisted = state
            .list_all_agent_releases()
            .await
            .expect("list releases")
            .into_iter()
            .find(|r| r.id == stale_release.id)
            .expect("stale release");
        assert_eq!(persisted.status, "promotion_failed");

        // Case (2): Target installation has new digest but healthStatus == "unhealthy"
        *hub.installations.lock().await = vec![installation_status_json(
            "acme-prod-01",
            "prod",
            "mdn-agents",
            "0.1.1",
            AGENT_DIGEST_V2,
            AGENT_DIGEST_V2,
            "unhealthy",
            None,
            None,
        )];
        let unhealthy = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(policy.clone()),
            Utc::now(),
        )
        .await
        .expect("unhealthy blocked");
        assert_eq!(unhealthy["status"], "blocked");
        assert_eq!(unhealthy["apollo_blocked_reason"], "installation_unhealthy");
        assert_eq!(unhealthy["apollo_health_status"], "unhealthy");
        assert_eq!(unhealthy["apollo_actual_digest"], AGENT_DIGEST_V2);

        // Case (3): Target installation reports `partial_rollback:` in blockedReason
        *hub.installations.lock().await = vec![installation_status_json(
            "acme-prod-01",
            "prod",
            "mdn-agents",
            "0.1.1",
            AGENT_DIGEST_V2,
            AGENT_DIGEST_V1,
            "unhealthy",
            Some("partial_rollback: unreverted=[mdn-agents@0.1.1]; post-apply probe failed"),
            None,
        )];
        let partial_rb = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(policy.clone()),
            Utc::now(),
        )
        .await
        .expect("partial rollback blocked");
        assert_eq!(partial_rb["status"], "blocked");
        assert_eq!(
            partial_rb["apollo_blocked_reason"],
            "installation_partial_rollback"
        );
        assert_eq!(partial_rb["apollo_health_status"], "unhealthy");
        assert!(
            partial_rb["apollo_readback"]["blocked_reason"]
                .as_str()
                .is_some_and(|s| s.starts_with("partial_rollback:"))
        );

        // Case (4): Rollout wave is halted
        *hub.installations.lock().await = vec![installation_status_json(
            "acme-prod-01",
            "prod",
            "mdn-agents",
            "0.1.1",
            AGENT_DIGEST_V2,
            AGENT_DIGEST_V2,
            "healthy",
            None,
            None,
        )];
        *hub.waves.lock().await = vec![json!({
            "id": "wave-halted-1",
            "solution": "mdn-agents",
            "solutionVersion": "0.1.1",
            "archiveDigest": AGENT_DIGEST_V2,
            "state": "halted",
            "haltReason": "batch_0_failure:acme-canary-01:unhealthy",
            "targets": [
                {
                    "installationId": "acme-prod-01",
                    "batchIndex": 1,
                    "state": "pending",
                    "detail": Value::Null
                }
            ]
        })];
        let halted_wave =
            execute_agent_release_controller(&make_lookup(), &sample_release(policy), Utc::now())
                .await
                .expect("halted wave blocked");
        assert_eq!(halted_wave["status"], "blocked");
        assert_eq!(halted_wave["apollo_blocked_reason"], "wave_halted");
        assert_eq!(halted_wave["apollo_wave_id"], "wave-halted-1");

        server.abort();
    }

    #[tokio::test]
    async fn apollo_bound_sync_desired_updates_hub_target_and_blocks_until_readback_converges() {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.0",
                AGENT_DIGEST_V1,
                AGENT_DIGEST_V1,
                "healthy",
                None,
                None,
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let state = test_app_state();
        let release = seed_auto_approvable_release(
            &state,
            "prod",
            json!({
                "auto_approve": true,
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01",
                    "sync_desired": true
                }
            }),
        )
        .await;

        let make_lookup = || {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                _ => None,
            }
        };

        // First reconciliation: binds desired target in Hub via PUT /api/v1/installations/acme-prod-01/desired
        // and blocks promotion until spoke readback confirms convergence.
        let first_run = execute_due_agent_release_promotions_with_lookup(&state, make_lookup())
            .await
            .expect("first sync_desired run");
        assert_eq!(first_run.promoted_count, 0);
        assert_eq!(first_run.skipped_count, 1);
        assert_eq!(
            first_run.results[0]["controller_execution"]["apollo_blocked_reason"],
            "actual_digest_mismatch"
        );
        assert!(
            hub.requests
                .lock()
                .await
                .iter()
                .any(|(m, p)| { m == "PUT" && p == "/api/v1/installations/acme-prod-01/desired" })
        );
        assert_eq!(
            hub.installations.lock().await[0]["desired"]["archiveDigest"],
            AGENT_DIGEST_V2
        );

        // Spoke pulls artifact, verifies health, and reports updated actual state to Hub.
        *hub.installations.lock().await = vec![installation_status_json(
            "acme-prod-01",
            "prod",
            "mdn-agents",
            "0.1.1",
            AGENT_DIGEST_V2,
            AGENT_DIGEST_V2,
            "healthy",
            None,
            None,
        )];

        // Retry succeeds and promotes the previously `promotion_failed` release!
        let second_run = execute_due_agent_release_promotions_with_lookup(&state, make_lookup())
            .await
            .expect("second run after spoke convergence");
        assert_eq!(second_run.promoted_count, 1);
        assert_eq!(second_run.skipped_count, 0);
        assert_eq!(
            second_run.results[0]["controller_execution"]["status"],
            "promoted"
        );
        let stored = state
            .list_all_agent_releases()
            .await
            .expect("list releases")
            .into_iter()
            .find(|r| r.id == release.id)
            .expect("promoted release");
        assert_eq!(stored.status, "promoted");

        server.abort();
    }

    #[tokio::test]
    async fn apollo_require_runtime_rollout_blocks_when_artifact_binding_missing() {
        let lookup = |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some("http://127.0.0.1:8090".to_string()),
            _ => None,
        };
        let release = sample_release(json!({
            "auto_approve": true,
            "apollo": {
                "require_runtime_rollout": true
            }
        }));
        let execution = execute_agent_release_controller(&lookup, &release, Utc::now())
            .await
            .expect("blocked execution");
        assert_eq!(execution["status"], "blocked");
        assert_eq!(execution["apollo_deployment_required"], true);
        assert_eq!(
            execution["apollo_blocked_reason"],
            "missing_apollo_artifact_digest"
        );
    }

    #[tokio::test]
    async fn apollo_hub_auth_error_fails_controller_without_promoting() {
        let hub = MockApolloHubState::new();
        let (hub_url, server) = spawn_mock_apollo_hub(hub).await;

        let lookup = move |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
            "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some("wrong-token-value".to_string()),
            _ => None,
        };
        let release = sample_release(json!({
            "apollo": {
                "solution": "mdn-agents",
                "solution_version": "0.1.1",
                "archive_digest": AGENT_DIGEST_V2,
                "installation_id": "acme-prod-01"
            }
        }));
        let err = execute_agent_release_controller(&lookup, &release, Utc::now())
            .await
            .expect_err("unauthorized hub call must return error");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("401"));

        server.abort();
    }

    #[tokio::test]
    async fn apollo_bound_promotion_correlates_change_request_plan_id_and_blocks_unknown_plan_id() {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "production",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                None,
            ));
        let pre_apply_plan_digest =
            "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        hub.change_requests.lock().await.push(json!({
            "id": "cr-prod-2026-01",
            "installationId": "acme-prod-01",
            "solution": "mdn-agents",
            "archiveDigest": AGENT_DIGEST_V2,
            "planDigest": pre_apply_plan_digest,
            "state": "approved"
        }));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let make_lookup = || {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                _ => None,
            }
        };

        // 1. Discovers `acme-prod-01` via `prod` <-> `production` stage alias and correlates pre-apply `planDigest` via CR
        let ok_exec = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "plan_id": pre_apply_plan_digest
                }
            })),
            Utc::now(),
        )
        .await
        .expect("cr plan correlation");
        assert_eq!(ok_exec["status"], "promoted");
        assert_eq!(ok_exec["apollo_installation_id"], "acme-prod-01");
        assert_eq!(ok_exec["apollo_plan_id"], pre_apply_plan_digest);

        // 2. Unknown plan_id that matches neither wave, solve planDigest, nor CR must block
        let blocked_exec = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "plan_id": "plan-does-not-exist"
                }
            })),
            Utc::now(),
        )
        .await
        .expect("unknown plan_id blocked");
        assert_eq!(blocked_exec["status"], "blocked");
        assert_eq!(
            blocked_exec["apollo_blocked_reason"],
            "plan_not_found_or_mismatched"
        );

        server.abort();
    }

    #[tokio::test]
    async fn apollo_bound_agent_pack_sync_desired_uses_overlay_endpoint_and_blocks_until_converged()
    {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents-packs",
            "0.2.0",
            "agent-pack",
            PACKS_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                Some(json!({
                    "mdn-agents": {
                        "version": "0.1.1",
                        "archiveDigest": AGENT_DIGEST_V2,
                        "kind": "agent"
                    },
                    "mdn-agents-packs": {
                        "version": "0.1.1",
                        "archiveDigest": PACKS_DIGEST_V1,
                        "kind": "agent-pack"
                    }
                })),
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let state = test_app_state();
        let release = seed_auto_approvable_release(
            &state,
            "prod",
            json!({
                "auto_approve": true,
                "apollo": {
                    "solution": "mdn-agents-packs",
                    "solution_version": "0.2.0",
                    "kind": "agent-pack",
                    "archive_digest": PACKS_DIGEST_V2,
                    "installation_id": "acme-prod-01",
                    "sync_desired": true
                }
            }),
        )
        .await;

        let make_lookup = || {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                _ => None,
            }
        };

        // First run: must bind addon hot-package via PUT /api/v1/installations/acme-prod-01/overlay
        // (preserving base mdn-agents desired digest) and block until spoke component readback converges.
        let first_run = execute_due_agent_release_promotions_with_lookup(&state, make_lookup())
            .await
            .expect("first agent-pack sync_desired run");
        assert_eq!(first_run.promoted_count, 0);
        assert_eq!(first_run.skipped_count, 1);
        assert_eq!(
            first_run.results[0]["controller_execution"]["apollo_blocked_reason"],
            "actual_digest_mismatch"
        );
        assert_eq!(
            first_run.results[0]["controller_execution"]["apollo_actual_digest"],
            PACKS_DIGEST_V1
        );
        let reqs = hub.requests.lock().await.clone();
        assert!(
            reqs.iter()
                .any(|(m, p)| { m == "PUT" && p == "/api/v1/installations/acme-prod-01/overlay" })
        );
        assert!(
            !reqs
                .iter()
                .any(|(m, p)| { m == "PUT" && p == "/api/v1/installations/acme-prod-01/desired" })
        );
        assert_eq!(
            hub.installations.lock().await[0]["desired"]["overlayDigest"],
            PACKS_DIGEST_V2
        );
        assert_eq!(
            hub.installations.lock().await[0]["desired"]["archiveDigest"],
            AGENT_DIGEST_V2
        );

        // Spoke hot-applies mdn-agents-packs and reports updated component readback.
        {
            let mut insts = hub.installations.lock().await;
            insts[0]["actual"]["overlayDigest"] = json!(PACKS_DIGEST_V2);
            insts[0]["actual"]["components"]["mdn-agents-packs"] = json!({
                "version": "0.2.0",
                "archiveDigest": PACKS_DIGEST_V2,
                "kind": "agent-pack"
            });
            insts[0]["components"]["mdn-agents-packs"] = json!({
                "version": "0.2.0",
                "archiveDigest": PACKS_DIGEST_V2,
                "kind": "agent-pack"
            });
        }

        // Retry promotes cleanly with pack_artifact rollout scope.
        let second_run = execute_due_agent_release_promotions_with_lookup(&state, make_lookup())
            .await
            .expect("second agent-pack run after convergence");
        assert_eq!(second_run.promoted_count, 1);
        assert_eq!(second_run.skipped_count, 0);
        let exec = &second_run.results[0]["controller_execution"];
        assert_eq!(exec["status"], "promoted");
        assert_eq!(exec["rollout_scope"], "pack_artifact");
        assert_eq!(exec["apollo_actual_digest"], PACKS_DIGEST_V2);
        let stored = state
            .list_all_agent_releases()
            .await
            .expect("list releases")
            .into_iter()
            .find(|r| r.id == release.id)
            .expect("promoted pack release");
        assert_eq!(stored.status, "promoted");

        server.abort();
    }

    async fn http_json_call(
        app: Router,
        method: &str,
        uri: &str,
        subject: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt as _;

        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("x-mdn-agents-subject", subject)
            .header("x-mdn-agents-roles", "admin");
        let req_body = if let Some(payload) = body {
            builder = builder.header("content-type", "application/json");
            Body::from(payload.to_string())
        } else {
            Body::empty()
        };
        let response = app
            .oneshot(builder.body(req_body).expect("valid http request"))
            .await
            .expect("router response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response body");
        let parsed = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes).to_string() }));
        (status, parsed)
    }

    async fn seed_agent_with_passing_eval(state: &AppState) -> (Uuid, Uuid) {
        if state.list_agents().await.expect("list agents").is_empty() {
            state.seed_demo_agent().await.expect("seed demo agent");
        }
        let agent = state
            .list_agents()
            .await
            .expect("list agents")
            .into_iter()
            .next()
            .expect("seeded agent");
        let dataset = state
            .create_eval_dataset(CreateEvalDataset {
                name: format!("apollo-http-eval-{}", Uuid::new_v4()),
                description: Some("HTTP release gate eval".to_string()),
            })
            .await
            .expect("create eval dataset");
        state
            .create_eval_case(
                dataset.id,
                CreateEvalCase {
                    input: json!({ "final_answer": "evidence approval audit" }),
                    expected: Some(json!({ "contains": ["evidence", "approval", "audit"] })),
                    grading_policy: json!({ "kind": "final_answer" }),
                },
            )
            .await
            .expect("create eval case");
        let run = state
            .create_eval_run(
                dataset.id,
                CreateEvalRun {
                    agent_id: agent.id,
                    ..Default::default()
                },
            )
            .await
            .expect("create eval run");
        (agent.id, run.id)
    }

    #[tokio::test]
    async fn apollo_security_env_floors_cannot_be_downgraded_by_release_payload() {
        // 1. MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true cannot be downgraded by behavior_only or require_runtime_rollout=false.
        for payload in [
            json!({ "apollo": { "rollout_scope": "behavior_only" } }),
            json!({ "apollo": { "require_runtime_rollout": false } }),
            json!({
                "apollo": {
                    "rollout_scope": "behavior_only",
                    "require_runtime_rollout": false
                }
            }),
            json!({
                "apollo": {
                    "rollout_scope": "runtime_artifact",
                    "require_runtime_rollout": false
                }
            }),
        ] {
            let binding = parse_apollo_policy_binding(&sample_release(payload.clone()));
            assert!(
                matches!(
                    classify_apollo_rollout(&binding, true),
                    ApolloRolloutClassification::Conflict {
                        blocked_reason: "conflicting_rollout_scope",
                        ..
                    }
                ),
                "server REQUIRE_RUNTIME_ROLLOUT=true must reject downgrade payload: {payload}"
            );
        }

        // behavior_only with any Apollo target/artifact field is also conflicting even when server default is false.
        let conflicting_target = parse_apollo_policy_binding(&sample_release(json!({
            "apollo": {
                "rollout_scope": "behavior_only",
                "installation_id": "acme-prod-01"
            }
        })));
        assert!(matches!(
            classify_apollo_rollout(&conflicting_target, false),
            ApolloRolloutClassification::Conflict {
                blocked_reason: "conflicting_rollout_scope",
                ..
            }
        ));

        // 2. MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE (explicit true OR default fail-closed true) cannot be downgraded by require_signature=false.
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            false,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                None,
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub).await;

        let release_with_downgrade = sample_release(json!({
            "apollo": {
                "solution": "mdn-agents",
                "solution_version": "0.1.1",
                "archive_digest": AGENT_DIGEST_V2,
                "installation_id": "acme-prod-01",
                "require_signature": false
            }
        }));

        // Default fail-closed (env unset) -> rejected
        let default_lookup = {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                _ => None,
            }
        };
        let default_exec =
            execute_agent_release_controller(&default_lookup, &release_with_downgrade, Utc::now())
                .await
                .expect("blocked execution under default fail-closed signature floor");
        assert_eq!(default_exec["status"], "blocked");
        assert_eq!(
            default_exec["apollo_blocked_reason"],
            "conflicting_signature_policy"
        );

        // Explicit MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE=true -> rejected
        let strict_lookup = {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                "MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE" => Some("true".to_string()),
                _ => None,
            }
        };
        let strict_exec =
            execute_agent_release_controller(&strict_lookup, &release_with_downgrade, Utc::now())
                .await
                .expect("blocked execution under explicit signature floor");
        assert_eq!(strict_exec["status"], "blocked");
        assert_eq!(
            strict_exec["apollo_blocked_reason"],
            "conflicting_signature_policy"
        );

        // Explicit MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE=false -> unsigned allowed, AND per-release require_signature=true still tightens upward!
        let relaxed_lookup = {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                "MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE" => Some("false".to_string()),
                _ => None,
            }
        };
        let relaxed_ok =
            execute_agent_release_controller(&relaxed_lookup, &release_with_downgrade, Utc::now())
                .await
                .expect(
                    "unsigned release allowed when server explicitly sets REQUIRE_SIGNATURE=false",
                );
        assert_eq!(relaxed_ok["status"], "promoted");

        let tightened_release = sample_release(json!({
            "apollo": {
                "solution": "mdn-agents",
                "solution_version": "0.1.1",
                "archive_digest": AGENT_DIGEST_V2,
                "installation_id": "acme-prod-01",
                "require_signature": true
            }
        }));
        let tightened_blocked =
            execute_agent_release_controller(&relaxed_lookup, &tightened_release, Utc::now())
                .await
                .expect("per-release require_signature=true still tightens upward");
        assert_eq!(tightened_blocked["status"], "blocked");
        assert_eq!(
            tightened_blocked["apollo_blocked_reason"],
            "release_unsigned"
        );

        server.abort();
    }

    #[tokio::test]
    async fn apollo_plan_scoped_change_request_matches_when_archive_digest_equals_plan_digest() {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                None,
            ));
        // Real MDN-Apollo (`fleet.mjs:840, 1390`) stores `archiveDigest = planDigest` on plan-scoped Change Requests!
        let multi_step_plan_digest =
            "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
        hub.change_requests.lock().await.push(json!({
            "id": "cr-plan-scoped-01",
            "installationId": "acme-prod-01",
            "solution": "mdn-agents",
            "archiveDigest": multi_step_plan_digest,
            "planDigest": multi_step_plan_digest,
            "state": "approved"
        }));
        let (hub_url, server) = spawn_mock_apollo_hub(hub).await;

        let make_lookup = || {
            let hub_url = hub_url.clone();
            move |key: &str| match key {
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
                "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
                "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
                _ => None,
            }
        };

        // Match by planDigest (when archiveDigest == planDigest != expected_digest)
        let by_plan_digest = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01",
                    "plan_id": multi_step_plan_digest
                }
            })),
            Utc::now(),
        )
        .await
        .expect("plan-scoped CR matched by planDigest");
        assert_eq!(by_plan_digest["status"], "promoted");
        assert_eq!(by_plan_digest["apollo_plan_id"], multi_step_plan_digest);

        // Match by CR id on the same plan-scoped CR
        let by_cr_id = execute_agent_release_controller(
            &make_lookup(),
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01",
                    "plan_id": "cr-plan-scoped-01"
                }
            })),
            Utc::now(),
        )
        .await
        .expect("plan-scoped CR matched by CR id");
        assert_eq!(by_cr_id["status"], "promoted");

        server.abort();
    }

    #[tokio::test]
    async fn apollo_agent_pack_create_wave_fails_closed_instead_of_poisoning_base_wave() {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents-packs",
            "0.2.0",
            "agent-pack",
            PACKS_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                Some(json!({
                    "mdn-agents": {
                        "version": "0.1.1",
                        "archiveDigest": AGENT_DIGEST_V2,
                        "kind": "agent"
                    },
                    "mdn-agents-packs": {
                        "version": "0.1.1",
                        "archiveDigest": PACKS_DIGEST_V1,
                        "kind": "agent-pack"
                    }
                })),
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let lookup = move |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
            "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
            _ => None,
        };

        // Apollo Hub waves (`tickWave`) overwrite base `desired_archive_digest` / `desired_solution_version`.
        // Creating a wave for an `agent-pack` / addon kind MUST fail closed with `addon_wave_not_supported`
        // and never call `POST /api/v1/waves` (or mutate overlay desired state before blocking).
        for apollo_payload in [
            json!({
                "solution": "mdn-agents-packs",
                "solution_version": "0.2.0",
                "kind": "agent-pack",
                "archive_digest": PACKS_DIGEST_V2,
                "installation_id": "acme-prod-01",
                "create_wave": true
            }),
            json!({
                "solution": "mdn-agents-packs",
                "solution_version": "0.2.0",
                "kind": "agent-pack",
                "archive_digest": PACKS_DIGEST_V2,
                "installation_id": "acme-prod-01",
                "wave_solution": "mdn-agents",
                "sync_desired": true,
                "create_wave": true
            }),
        ] {
            let exec = execute_agent_release_controller(
                &lookup,
                &sample_release(json!({ "apollo": apollo_payload.clone() })),
                Utc::now(),
            )
            .await
            .expect("agent-pack create_wave fail-closed execution");
            assert_eq!(exec["status"], "blocked", "payload: {apollo_payload}");
            assert_eq!(
                exec["apollo_blocked_reason"], "addon_wave_not_supported",
                "payload: {apollo_payload}, exec: {exec}"
            );
            assert!(
                exec["apollo_wave_id"].is_null(),
                "no wave id should be recorded when blocked: {exec}"
            );
            let reason = exec["reason"].as_str().unwrap_or_default();
            assert!(
                reason.contains("sync_desired") && reason.contains("/overlay"),
                "blocked reason should direct operators to sync_desired / overlay endpoint: {reason}"
            );
        }

        assert!(
            hub.wave_create_payloads.lock().await.is_empty(),
            "Apollo Hub POST /api/v1/waves must never be invoked for addon kinds"
        );
        let requests = hub.requests.lock().await.clone();
        assert!(
            !requests
                .iter()
                .any(|(method, path)| method == "PUT" && path.contains("/overlay")),
            "fail-closed wave policy check must happen before any Hub overlay mutation: {requests:?}"
        );

        server.abort();
    }

    #[tokio::test]
    async fn apollo_pack_aliases_and_pack_rollout_scope_reject_create_wave_fail_closed() {
        let pack_alias_digest = "5555555555555555555555555555555555555555555555555555555555555555";
        let agent_pack_alias_digest =
            "6666666666666666666666666666666666666666666666666666666666666666";
        let omitted_kind_digest =
            "7777777777777777777777777777777777777777777777777777777777777777";

        let hub = MockApolloHubState::new();
        {
            let mut releases = hub.releases.lock().await;
            releases.push(signed_apollo_release_json(
                "mdn-agents-packs",
                "0.3.0",
                "pack",
                pack_alias_digest,
                true,
                false,
            ));
            releases.push(signed_apollo_release_json(
                "mdn-agents-packs",
                "0.3.1",
                "agent_pack",
                agent_pack_alias_digest,
                true,
                false,
            ));
            let mut omitted_kind_release = signed_apollo_release_json(
                "mdn-agents-packs",
                "0.3.2",
                "solution",
                omitted_kind_digest,
                true,
                false,
            );
            omitted_kind_release
                .as_object_mut()
                .expect("release object")
                .remove("kind");
            releases.push(omitted_kind_release);
        }
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                None,
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let lookup = move |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
            "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
            _ => None,
        };

        for apollo_payload in [
            json!({
                "solution": "mdn-agents-packs",
                "solution_version": "0.3.0",
                "kind": "pack",
                "archive_digest": pack_alias_digest,
                "installation_id": "acme-prod-01",
                "create_wave": true
            }),
            json!({
                "solution": "mdn-agents-packs",
                "solution_version": "0.3.1",
                "kind": "agent_pack",
                "archive_digest": agent_pack_alias_digest,
                "installation_id": "acme-prod-01",
                "create_wave": true
            }),
            json!({
                "rollout_scope": "pack",
                "solution": "mdn-agents-packs",
                "solution_version": "0.3.2",
                "archive_digest": omitted_kind_digest,
                "installation_id": "acme-prod-01",
                "create_wave": true
            }),
            json!({
                "rollout_scope": "pack_artifact",
                "solution": "mdn-agents-packs",
                "solution_version": "0.3.2",
                "archive_digest": omitted_kind_digest,
                "installation_id": "acme-prod-01",
                "create_wave": true
            }),
        ] {
            let exec = execute_agent_release_controller(
                &lookup,
                &sample_release(json!({ "apollo": apollo_payload.clone() })),
                Utc::now(),
            )
            .await
            .expect("pack alias / rollout_scope create_wave fail-closed execution");
            assert_eq!(exec["status"], "blocked", "payload: {apollo_payload}");
            assert_eq!(
                exec["apollo_blocked_reason"], "addon_wave_not_supported",
                "payload: {apollo_payload}, exec: {exec}"
            );
            assert!(
                exec["apollo_wave_id"].is_null(),
                "no wave id should be recorded when blocked: {exec}"
            );
        }

        assert!(
            hub.wave_create_payloads.lock().await.is_empty(),
            "Apollo Hub POST /api/v1/waves must never be invoked for pack aliases or pack_artifact scope"
        );

        server.abort();
    }

    #[tokio::test]
    async fn apollo_cross_solution_wave_solution_is_rejected_fail_closed() {
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.2",
            "agent",
            AGENT_DIGEST_V2,
            true,
            false,
        ));
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents-packs",
            "0.2.0",
            "agent-pack",
            PACKS_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V1,
                AGENT_DIGEST_V1,
                "healthy",
                None,
                None,
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        let lookup = move |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
            "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
            _ => None,
        };

        // 1. Base solution release with cross-solution `wave_solution` + `create_wave: true` fails closed.
        let cross_base = execute_agent_release_controller(
            &lookup,
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.2",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01",
                    "wave_solution": "other-solution",
                    "create_wave": true
                }
            })),
            Utc::now(),
        )
        .await
        .expect("cross-solution base wave_solution blocked");
        assert_eq!(cross_base["status"], "blocked");
        assert_eq!(
            cross_base["apollo_blocked_reason"],
            "conflicting_wave_solution"
        );

        // 2. Addon release with cross-solution `wave_solution` even without `create_wave: true` fails closed.
        let cross_addon = execute_agent_release_controller(
            &lookup,
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents-packs",
                    "solution_version": "0.2.0",
                    "kind": "agent-pack",
                    "archive_digest": PACKS_DIGEST_V2,
                    "installation_id": "acme-prod-01",
                    "wave_solution": "mdn-agents",
                    "create_wave": false
                }
            })),
            Utc::now(),
        )
        .await
        .expect("cross-solution addon wave_solution blocked");
        assert_eq!(cross_addon["status"], "blocked");
        assert_eq!(
            cross_addon["apollo_blocked_reason"],
            "conflicting_wave_solution"
        );
        assert!(
            hub.wave_create_payloads.lock().await.is_empty(),
            "no waves may be created for cross-solution wave_solution"
        );

        // 3. Matching `wave_solution == hub_release.solution` on a non-addon release still creates the wave cleanly.
        let matching = execute_agent_release_controller(
            &lookup,
            &sample_release(json!({
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.2",
                    "archive_digest": AGENT_DIGEST_V2,
                    "installation_id": "acme-prod-01",
                    "wave_solution": "mdn-agents",
                    "create_wave": true
                }
            })),
            Utc::now(),
        )
        .await
        .expect("matching wave_solution creates wave");
        assert_eq!(matching["status"], "blocked");
        assert_eq!(matching["apollo_blocked_reason"], "actual_digest_mismatch");
        assert!(
            matching["apollo_wave_id"].as_str().is_some(),
            "matching wave_solution should create wave: {matching}"
        );
        let wave_payloads = hub.wave_create_payloads.lock().await.clone();
        assert_eq!(wave_payloads.len(), 1);
        assert_eq!(wave_payloads[0]["solution"], "mdn-agents");
        assert_eq!(wave_payloads[0]["archiveDigest"], AGENT_DIGEST_V2);

        server.abort();
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn http_release_requests_persist_typed_apollo_binding_and_reject_unknown_fields() {
        let _lock = crate::tests::env_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _dev_auth = crate::tests::EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
        let state = test_app_state();
        let (agent_id, eval_run_id) = seed_agent_with_passing_eval(&state).await;
        let app = crate::build_router(state.clone());

        // 1. Top-level `apollo` binding persists onto `automation_policy.apollo`
        let (status, created) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "prod",
                "min_score": 0.0,
                "approver_subject": "system",
                "auto_approve": true,
                "apollo": {
                    "solution": "mdn-agents",
                    "solution_version": "0.1.1",
                    "archive_digest": AGENT_DIGEST_V2,
                    "rollout_scope": "runtime_artifact",
                    "installation_id": "acme-prod-01"
                }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "top-level apollo failed: {created}");
        assert_eq!(created["automation_policy"]["auto_approve"], true);
        assert_eq!(
            created["automation_policy"]["apollo"]["solution"],
            "mdn-agents"
        );
        assert_eq!(
            created["automation_policy"]["apollo"]["archive_digest"],
            AGENT_DIGEST_V2
        );
        assert_eq!(
            created["automation_policy"]["apollo"]["rollout_scope"],
            "runtime_artifact"
        );

        // 2. Nested `automation_policy.apollo` also persists cleanly
        let (status, nested_created) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "staging",
                "min_score": 0.0,
                "approver_subject": "system",
                "automation_policy": {
                    "auto_approve": true,
                    "apollo": {
                        "solution": "mdn-agents",
                        "archive_digest": AGENT_DIGEST_V2
                    }
                }
            })),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "nested automation_policy.apollo failed: {nested_created}"
        );
        assert_eq!(nested_created["automation_policy"]["auto_approve"], true);
        assert_eq!(
            nested_created["automation_policy"]["apollo"]["archive_digest"],
            AGENT_DIGEST_V2
        );

        // 3. Unknown governance fields are rejected instead of silently dropped!
        let (unknown_top_status, _) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "prod",
                "unknown_governance_field": true
            })),
        )
        .await;
        assert_eq!(unknown_top_status, StatusCode::UNPROCESSABLE_ENTITY);

        let (unknown_apollo_status, _) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "prod",
                "apollo": {
                    "solution": "mdn-agents",
                    "unknown_apollo_flag": true
                }
            })),
        )
        .await;
        assert_eq!(unknown_apollo_status, StatusCode::UNPROCESSABLE_ENTITY);

        // 4. Conflicting top-level and nested apollo bindings return 400
        let (conflict_status, _) = http_json_call(
            app,
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "prod",
                "apollo": { "solution": "mdn-agents" },
                "automation_policy": { "apollo": { "solution": "other-solution" } }
            })),
        )
        .await;
        assert_eq!(conflict_status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn http_release_router_enforces_apollo_fail_closed_floors_and_propagates_approve_reason()
    {
        let _lock = crate::tests::env_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _dev_auth = crate::tests::EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
        let state = test_app_state();
        let (agent_id, eval_run_id) = seed_agent_with_passing_eval(&state).await;
        let app = crate::build_router(state.clone());

        // --- Part A: Runtime-bound HTTP release fails closed against unreachable Hub ---
        {
            let _g1 = crate::tests::EnvVarGuard::set(
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE",
                "apollo",
            );
            let _g2 = crate::tests::EnvVarGuard::set(
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_REQUIRED",
                "true",
            );
            let _g3 =
                crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", "http://127.0.0.1:1");
            let _g4 =
                crate::tests::EnvVarGuard::remove("MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT");

            let (req_status, req_body) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "system",
                    "auto_approve": true,
                    "apollo": {
                        "solution": "mdn-agents",
                        "solution_version": "0.1.1",
                        "archive_digest": AGENT_DIGEST_V2,
                        "rollout_scope": "runtime_artifact"
                    }
                })),
            )
            .await;
            assert_eq!(
                req_status,
                StatusCode::OK,
                "create request failed: {req_body}"
            );
            let _ = req_body["id"].as_str().expect("release id");

            let (run_status, run_body) = http_json_call(
                app.clone(),
                "POST",
                "/api/agents/releases/run-due",
                "release-operator",
                None,
            )
            .await;
            assert_eq!(run_status, StatusCode::OK);
            assert_eq!(run_body["promoted_count"], 0);
            assert_eq!(run_body["skipped_count"], 1);
            assert_eq!(run_body["results"][0]["reason"], "controller_failed");

            // Behavior-only release succeeds when server allows it (REQUIRE_RUNTIME_ROLLOUT unset/false),
            // even with unreachable Hub!
            let (beh_req_status, beh_req_body) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "staging",
                    "min_score": 0.0,
                    "approver_subject": "release-approver",
                    "apollo": {
                        "rollout_scope": "behavior_only"
                    }
                })),
            )
            .await;
            assert_eq!(beh_req_status, StatusCode::OK);
            let beh_release_id = beh_req_body["id"].as_str().expect("beh release id");
            let (beh_approve_status, beh_approved) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/releases/{beh_release_id}/approve"),
                "release-approver",
                None,
            )
            .await;
            assert_eq!(
                beh_approve_status,
                StatusCode::OK,
                "behavior_only should succeed when server allows it: {beh_approved}"
            );
            assert_eq!(beh_approved["status"], "promoted");
        }

        // --- Part B & C: Live Mock Apollo Hub with REQUIRE_RUNTIME_ROLLOUT=true and REQUIRE_SIGNATURE=true ---
        let state = test_app_state();
        let (agent_id, eval_run_id) = seed_agent_with_passing_eval(&state).await;
        let app = crate::build_router(state.clone());
        let hub = MockApolloHubState::new();
        hub.releases.lock().await.push(signed_apollo_release_json(
            "mdn-agents",
            "0.1.1",
            "agent",
            AGENT_DIGEST_V2,
            true,
            false,
        ));
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "unhealthy",
                Some("health_check_failed"),
                None,
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        {
            let _g1 = crate::tests::EnvVarGuard::set(
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE",
                "apollo",
            );
            let _g2 = crate::tests::EnvVarGuard::set(
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_REQUIRED",
                "true",
            );
            let _g3 = crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &hub_url);
            let _g4 =
                crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_TOKEN", TEST_APOLLO_TOKEN);
            let _g5 =
                crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT", "true");
            let _g6 = crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE", "true");

            // 1. Omitting `apollo` under REQUIRE_RUNTIME_ROLLOUT=true is IMMEDIATELY rejected at request time
            //    with `missing_apollo_artifact_digest` (no silent downgrade to behavior_config_only)!
            let (omitted_status, omitted_err) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "system",
                    "auto_approve": true
                })),
            )
            .await;
            assert_eq!(omitted_status, StatusCode::BAD_REQUEST, "{omitted_err}");
            assert!(
                omitted_err["error"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("missing_apollo_artifact_digest"),
                "expected missing_apollo_artifact_digest at request time, got: {omitted_err}"
            );

            // 2. Attempting `behavior_only` downgrade under REQUIRE_RUNTIME_ROLLOUT=true is IMMEDIATELY rejected
            //    at request time with 409 `conflicting_rollout_scope`!
            let (downgrade_status, downgrade_err) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "release-approver",
                    "apollo": {
                        "rollout_scope": "behavior_only"
                    }
                })),
            )
            .await;
            assert_eq!(downgrade_status, StatusCode::CONFLICT, "{downgrade_err}");
            let err_text = downgrade_err["error"].as_str().unwrap_or_default();
            assert!(
                err_text.contains("conflicting_rollout_scope")
                    && err_text.contains("MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true"),
                "request-time downgrade check must propagate Apollo downgrade reason: {downgrade_err}"
            );

            // 3. Attempting `require_signature: false` downgrade under REQUIRE_SIGNATURE=true is rejected via `/approve`!
            let (sig_req_status, sig_req) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "release-approver",
                    "apollo": {
                        "solution": "mdn-agents",
                        "solution_version": "0.1.1",
                        "archive_digest": AGENT_DIGEST_V2,
                        "installation_id": "acme-prod-01",
                        "require_signature": false
                    }
                })),
            )
            .await;
            assert_eq!(sig_req_status, StatusCode::OK);
            let sig_id = sig_req["id"].as_str().expect("sig id");
            let (sig_approve_status, sig_approve_err) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/releases/{sig_id}/approve"),
                "release-approver",
                None,
            )
            .await;
            assert_eq!(sig_approve_status, StatusCode::BAD_REQUEST);
            let sig_err_text = sig_approve_err["error"].as_str().unwrap_or_default();
            assert!(
                sig_err_text.contains("conflicting_signature_policy"),
                "manual approve must reject require_signature downgrade: {sig_approve_err}"
            );

            // 4. Unhealthy Hub installation blocks manual `/approve` AND propagates blocked reason into HTTP 400 and `decision_reason` (P2-2)!
            let (unhealthy_req_status, unhealthy_req) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "release-approver",
                    "apollo": {
                        "solution": "mdn-agents",
                        "solution_version": "0.1.1",
                        "archive_digest": AGENT_DIGEST_V2,
                        "installation_id": "acme-prod-01"
                    }
                })),
            )
            .await;
            assert_eq!(unhealthy_req_status, StatusCode::OK);
            let unhealthy_id = unhealthy_req["id"].as_str().expect("unhealthy id");
            let (unhealthy_approve_status, unhealthy_approve_err) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/releases/{unhealthy_id}/approve"),
                "release-approver",
                None,
            )
            .await;
            assert_eq!(unhealthy_approve_status, StatusCode::BAD_REQUEST);
            let unhealthy_err_text = unhealthy_approve_err["error"].as_str().unwrap_or_default();
            assert!(
                unhealthy_err_text.contains("health_check_failed")
                    || unhealthy_err_text.contains("installation_blocked"),
                "manual approve must propagate Apollo unhealthy/blocked reason: {unhealthy_approve_err}"
            );
            let unhealthy_uuid = Uuid::parse_str(unhealthy_id).expect("uuid");
            let failed_stored = state
                .list_all_agent_releases()
                .await
                .expect("list releases")
                .into_iter()
                .find(|r| r.id == unhealthy_uuid)
                .expect("stored failed release");
            assert_eq!(failed_stored.status, "promotion_failed");
            assert_eq!(
                failed_stored.decision_reason.as_deref(),
                Some(unhealthy_err_text)
            );

            // 5. Once Hub installation becomes healthy, BOTH HTTP `run-due` AND manual `/approve` promote cleanly under REQUIRE_RUNTIME_ROLLOUT=true!
            *hub.installations.lock().await = vec![installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                None,
            )];

            // Retry manual approve on the previously failed release
            let (retry_approve_status, retry_approved) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/releases/{unhealthy_id}/approve"),
                "release-approver",
                None,
            )
            .await;
            assert_eq!(
                retry_approve_status,
                StatusCode::OK,
                "manual approve should succeed once Hub readback is healthy: {retry_approved}"
            );
            assert_eq!(retry_approved["status"], "promoted");

            // And end-to-end HTTP `POST /release-requests` -> `POST /run-due` succeeds!
            let (auto_req_status, auto_req) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "system",
                    "auto_approve": true,
                    "apollo": {
                        "solution": "mdn-agents",
                        "solution_version": "0.1.1",
                        "archive_digest": AGENT_DIGEST_V2,
                        "installation_id": "acme-prod-01"
                    }
                })),
            )
            .await;
            assert_eq!(auto_req_status, StatusCode::OK);
            let auto_id = auto_req["id"].as_str().expect("auto id");
            let (auto_run_status, auto_run_body) = http_json_call(
                app,
                "POST",
                "/api/agents/releases/run-due",
                "release-operator",
                None,
            )
            .await;
            assert_eq!(auto_run_status, StatusCode::OK);
            assert_eq!(
                auto_run_body["promoted_count"], 1,
                "run-due body: {auto_run_body}"
            );
            let promoted_entry = auto_run_body["results"]
                .as_array()
                .expect("results")
                .iter()
                .find(|item| item["release_id"] == auto_id)
                .expect("auto release result");
            assert_eq!(promoted_entry["status"], "promoted");
            assert_eq!(
                promoted_entry["controller_execution"]["rollout_scope"],
                "runtime_artifact"
            );
        }

        server.abort();
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn http_release_router_blocks_partial_flag_only_apollo_payloads_fail_closed() {
        let _lock = crate::tests::env_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _dev_auth = crate::tests::EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
        let _g1 =
            crate::tests::EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE", "apollo");
        let _g2 =
            crate::tests::EnvVarGuard::set("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_REQUIRED", "true");
        let _g3 = crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", "http://127.0.0.1:1");
        let _g4 = crate::tests::EnvVarGuard::remove("MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT");

        let state = test_app_state();
        let (agent_id, eval_run_id) = seed_agent_with_passing_eval(&state).await;
        let app = crate::build_router(state.clone());

        let partial_apollo = json!({
            "verify_wave": true,
            "sync_desired": true,
            "channel": "release",
            "environment_installations": {
                "staging": "acme-stage-01"
            }
        });

        // 1. Partial flag-only `apollo` payload without `archive_digest` MUST fail closed immediately
        //    at `POST /release-requests` with `missing_apollo_artifact_digest` (never persisted as behavior_config_only).
        let (manual_req_status, manual_err) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "prod",
                "min_score": 0.0,
                "approver_subject": "release-approver",
                "apollo": partial_apollo.clone()
            })),
        )
        .await;
        assert_eq!(
            manual_req_status,
            StatusCode::BAD_REQUEST,
            "partial flag-only apollo payload must be rejected at request time: {manual_err}"
        );
        assert!(
            manual_err["error"]
                .as_str()
                .unwrap_or_default()
                .contains("missing_apollo_artifact_digest"),
            "expected missing_apollo_artifact_digest, got: {manual_err}"
        );

        // 2. Combining the partial payload with `rollout_scope: "behavior_only"` MUST conflict fail-closed at request time.
        let mut conflicting_apollo = partial_apollo;
        conflicting_apollo
            .as_object_mut()
            .expect("object")
            .insert("rollout_scope".to_string(), json!("behavior_only"));
        let (conflict_req_status, conflict_err) = http_json_call(
            app,
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "prod",
                "min_score": 0.0,
                "approver_subject": "release-approver",
                "apollo": conflicting_apollo
            })),
        )
        .await;
        assert_eq!(
            conflict_req_status,
            StatusCode::BAD_REQUEST,
            "{conflict_err}"
        );
        assert!(
            conflict_err["error"]
                .as_str()
                .unwrap_or_default()
                .contains("conflicting_rollout_scope"),
            "expected conflicting_rollout_scope, got: {conflict_err}"
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn http_release_router_enforces_require_signature_and_addon_wave_fail_closed() {
        let pack_alias_digest = "8888888888888888888888888888888888888888888888888888888888888888";
        let agent_pack_alias_digest =
            "9999999999999999999999999999999999999999999999999999999999999999";
        let omitted_kind_digest =
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

        let hub = MockApolloHubState::new();
        {
            let mut releases = hub.releases.lock().await;
            releases.push(signed_apollo_release_json(
                "mdn-agents-packs",
                "0.4.0",
                "pack",
                pack_alias_digest,
                true,
                false,
            ));
            releases.push(signed_apollo_release_json(
                "mdn-agents-packs",
                "0.4.1",
                "agent_pack",
                agent_pack_alias_digest,
                true,
                false,
            ));
            let mut omitted_kind_release = signed_apollo_release_json(
                "mdn-agents-packs",
                "0.4.2",
                "solution",
                omitted_kind_digest,
                true,
                false,
            );
            omitted_kind_release
                .as_object_mut()
                .expect("release object")
                .remove("kind");
            releases.push(omitted_kind_release);
        }
        hub.installations
            .lock()
            .await
            .push(installation_status_json(
                "acme-prod-01",
                "prod",
                "mdn-agents",
                "0.1.1",
                AGENT_DIGEST_V2,
                AGENT_DIGEST_V2,
                "healthy",
                None,
                None,
            ));
        let (hub_url, server) = spawn_mock_apollo_hub(hub.clone()).await;

        {
            let _lock = crate::tests::env_lock()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _dev_auth = crate::tests::EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
            let _g1 = crate::tests::EnvVarGuard::set(
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE",
                "apollo",
            );
            let _g2 = crate::tests::EnvVarGuard::set(
                "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_REQUIRED",
                "true",
            );
            let _g3 = crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_URL", &hub_url);
            let _g4 =
                crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_HUB_TOKEN", TEST_APOLLO_TOKEN);
            let _g5 =
                crate::tests::EnvVarGuard::remove("MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT");
            let _g6 = crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE", "true");

            let state = test_app_state();
            let (agent_id, eval_run_id) = seed_agent_with_passing_eval(&state).await;
            let app = crate::build_router(state.clone());

            // 1. Standalone `require_signature: true` without `archive_digest` MUST fail closed immediately
            //    with `missing_apollo_artifact_digest`.
            let (req_status, req_err) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "release-approver",
                    "apollo": { "require_signature": true }
                })),
            )
            .await;
            assert_eq!(req_status, StatusCode::BAD_REQUEST, "{req_err}");
            assert!(
                req_err["error"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("missing_apollo_artifact_digest"),
                "expected missing_apollo_artifact_digest, got: {req_err}"
            );

            // 2. `require_signature: false` WITH valid archive_digest under REQUIRE_SIGNATURE=true
            //    MUST fail closed on `/approve` with `conflicting_signature_policy`.
            let (sig_false_status, sig_false_req) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/release-requests"),
                "release-requester",
                Some(json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "release-approver",
                    "apollo": {
                        "solution": "mdn-agents",
                        "archive_digest": AGENT_DIGEST_V2,
                        "require_signature": false
                    }
                })),
            )
            .await;
            assert_eq!(sig_false_status, StatusCode::OK, "{sig_false_req}");
            let sig_false_id = sig_false_req["id"].as_str().expect("sig false id");
            let (sig_false_approve_status, sig_false_approve_err) = http_json_call(
                app.clone(),
                "POST",
                &format!("/api/agents/{agent_id}/releases/{sig_false_id}/approve"),
                "release-approver",
                None,
            )
            .await;
            assert_eq!(sig_false_approve_status, StatusCode::BAD_REQUEST);
            assert!(
                sig_false_approve_err["error"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("conflicting_signature_policy"),
                "expected conflicting_signature_policy, got: {sig_false_approve_err}"
            );

            // 3. Standalone `require_signature: false` (no archive_digest) under REQUIRE_SIGNATURE=false
            //    MUST still fail closed with `missing_apollo_artifact_digest`.
            {
                let _g_sig_off =
                    crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE", "false");
                let (sig_off_req_status, sig_off_req_err) = http_json_call(
                    app.clone(),
                    "POST",
                    &format!("/api/agents/{agent_id}/release-requests"),
                    "release-requester",
                    Some(json!({
                        "eval_run_id": eval_run_id,
                        "environment": "prod",
                        "min_score": 0.0,
                        "approver_subject": "release-approver",
                        "apollo": { "require_signature": false }
                    })),
                )
                .await;
                assert_eq!(sig_off_req_status, StatusCode::BAD_REQUEST);
                assert!(
                    sig_off_req_err["error"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("missing_apollo_artifact_digest"),
                    "expected missing_apollo_artifact_digest under REQUIRE_SIGNATURE=false, got: {sig_off_req_err}"
                );
            }

            // 4. `rollout_scope: "behavior_only"` combined with `require_signature: true|false`
            //    MUST fail closed at request time with `conflicting_rollout_scope`.
            for flag in [true, false] {
                let (conflict_status, conflict_err) = http_json_call(
                    app.clone(),
                    "POST",
                    &format!("/api/agents/{agent_id}/release-requests"),
                    "release-requester",
                    Some(json!({
                        "eval_run_id": eval_run_id,
                        "environment": "prod",
                        "min_score": 0.0,
                        "approver_subject": "release-approver",
                        "apollo": {
                            "rollout_scope": "behavior_only",
                            "require_signature": flag
                        }
                    })),
                )
                .await;
                assert_eq!(conflict_status, StatusCode::BAD_REQUEST);
                assert!(
                    conflict_err["error"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("conflicting_rollout_scope"),
                    "behavior_only + require_signature={flag} must conflict: {conflict_err}"
                );
            }

            // 5. Pure behavior-only releases (`apollo` omitted or `{"rollout_scope": "behavior_only"}`) still promote cleanly.
            for (label, maybe_apollo) in [
                ("omitted", None),
                (
                    "explicit_behavior_only",
                    Some(json!({ "rollout_scope": "behavior_only" })),
                ),
            ] {
                let mut body = json!({
                    "eval_run_id": eval_run_id,
                    "environment": "prod",
                    "min_score": 0.0,
                    "approver_subject": "release-approver"
                });
                if let Some(apollo_val) = maybe_apollo {
                    body.as_object_mut()
                        .expect("object")
                        .insert("apollo".to_string(), apollo_val);
                }
                let (beh_status, beh_req) = http_json_call(
                    app.clone(),
                    "POST",
                    &format!("/api/agents/{agent_id}/release-requests"),
                    "release-requester",
                    Some(body),
                )
                .await;
                assert_eq!(beh_status, StatusCode::OK, "{label}: {beh_req}");
                let beh_id = beh_req["id"].as_str().expect("behavior id");
                let (beh_approve_status, beh_approved) = http_json_call(
                    app.clone(),
                    "POST",
                    &format!("/api/agents/{agent_id}/releases/{beh_id}/approve"),
                    "release-approver",
                    None,
                )
                .await;
                assert_eq!(
                    beh_approve_status,
                    StatusCode::OK,
                    "{label} should promote cleanly: {beh_approved}"
                );
                assert_eq!(
                    beh_approved["status"], "promoted",
                    "{label}: {beh_approved}"
                );
            }

            // 6. `kind: "pack"`, `kind: "agent_pack"`, and `rollout_scope: "pack"` (with omitted Hub `kind`)
            //    plus `create_wave: true` MUST fail closed via HTTP `/approve` with `addon_wave_not_supported`.
            for apollo_payload in [
                json!({
                    "solution": "mdn-agents-packs",
                    "solution_version": "0.4.0",
                    "kind": "pack",
                    "archive_digest": pack_alias_digest,
                    "installation_id": "acme-prod-01",
                    "create_wave": true
                }),
                json!({
                    "solution": "mdn-agents-packs",
                    "solution_version": "0.4.1",
                    "kind": "agent_pack",
                    "archive_digest": agent_pack_alias_digest,
                    "installation_id": "acme-prod-01",
                    "create_wave": true
                }),
                json!({
                    "rollout_scope": "pack",
                    "solution": "mdn-agents-packs",
                    "solution_version": "0.4.2",
                    "archive_digest": omitted_kind_digest,
                    "installation_id": "acme-prod-01",
                    "create_wave": true
                }),
            ] {
                let (wave_req_status, wave_req) = http_json_call(
                    app.clone(),
                    "POST",
                    &format!("/api/agents/{agent_id}/release-requests"),
                    "release-requester",
                    Some(json!({
                        "eval_run_id": eval_run_id,
                        "environment": "prod",
                        "min_score": 0.0,
                        "approver_subject": "release-approver",
                        "apollo": apollo_payload.clone()
                    })),
                )
                .await;
                assert_eq!(wave_req_status, StatusCode::OK);
                let wave_id = wave_req["id"].as_str().expect("wave release id");
                let (wave_approve_status, wave_approve_err) = http_json_call(
                    app.clone(),
                    "POST",
                    &format!("/api/agents/{agent_id}/releases/{wave_id}/approve"),
                    "release-approver",
                    None,
                )
                .await;
                assert_eq!(
                    wave_approve_status,
                    StatusCode::BAD_REQUEST,
                    "pack/addon create_wave must fail closed: {apollo_payload} -> {wave_approve_err}"
                );
                assert!(
                    wave_approve_err["error"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("addon_wave_not_supported"),
                    "expected addon_wave_not_supported for {apollo_payload}, got: {wave_approve_err}"
                );
            }
        }

        assert!(
            hub.wave_create_payloads.lock().await.is_empty(),
            "Apollo Hub POST /api/v1/waves must never be invoked for pack/addon releases"
        );

        server.abort();
    }

    fn build_test_ustar_gz(entries: &[(&str, u8, &[u8])]) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;

        let mut tar = Vec::new();
        for (name, typeflag, data) in entries {
            let mut header = [0u8; 512];
            let name_bytes = name.as_bytes();
            header[..name_bytes.len().min(100)]
                .copy_from_slice(&name_bytes[..name_bytes.len().min(100)]);
            let mode = b"0000644\0";
            header[100..108].copy_from_slice(mode);
            header[108..116].copy_from_slice(b"0000000\0");
            header[116..124].copy_from_slice(b"0000000\0");
            let size_oct = format!("{:011o}\0", data.len());
            header[124..136].copy_from_slice(size_oct.as_bytes());
            header[136..148].copy_from_slice(b"00000000000\0");
            header[148..156].fill(b' ');
            header[156] = *typeflag;
            header[257..263].copy_from_slice(b"ustar\0");
            header[263..265].copy_from_slice(b"00");
            let sum: u32 = header.iter().map(|&b| b as u32).sum();
            let chk = format!("{sum:06o}\0 ");
            header[148..156].copy_from_slice(chk.as_bytes());
            tar.extend_from_slice(&header);
            tar.extend_from_slice(data);
            let rem = data.len() % 512;
            if rem != 0 {
                tar.extend(std::iter::repeat_n(0u8, 512 - rem));
            }
        }
        tar.extend(std::iter::repeat_n(0u8, 1024));
        let mut enc = GzEncoder::new(Vec::new(), Compression::best());
        enc.write_all(&tar).expect("write tar to gzip");
        enc.finish().expect("finish gzip")
    }

    #[test]
    fn evolve_archive_provenance_verifier_enforces_integrity_bounds_and_path_safety() {
        let expected_prov = ApolloEvolveProvenance {
            candidate_digest: "c".repeat(64),
            proposal_id: "prop-evolve-001".to_string(),
            eval_run_id: "eval-evolve-001".to_string(),
            holdout_eval_run_id: Some("holdout-001".to_string()),
            agent_version_id: Some("ver-001".to_string()),
            delivery_mode: "artifact_backed".to_string(),
        };

        // 1. Valid tar.gz containing `release.json` with canonical 6-key `evolve_provenance`.
        let valid_manifest = serde_json::to_vec(&json!({
            "solution": "mdn-agents",
            "solutionVersion": "2.1.0",
            "evolve_provenance": expected_prov,
        }))
        .unwrap();
        let valid_gz = build_test_ustar_gz(&[("release.json", b'0', &valid_manifest)]);
        let valid_digest = hex::encode(Sha256::digest(&valid_gz));
        let verified =
            verify_archive_bytes_evolve_provenance(&valid_gz, &valid_digest, &expected_prov)
                .expect("valid archive provenance should verify");
        assert_eq!(verified["manifest_file"], "release.json");

        // 2. Wrong archive SHA-256 fails closed.
        let wrong_sha_err =
            verify_archive_bytes_evolve_provenance(&valid_gz, &"0".repeat(64), &expected_prov)
                .expect_err("SHA-256 mismatch must fail closed");
        assert_eq!(wrong_sha_err.0, "archive_digest_mismatch");

        // 3. Mismatched candidate_digest inside release.json fails closed.
        let wrong_manifest = serde_json::to_vec(&json!({
            "solution": "mdn-agents",
            "evolve_provenance": {
                "candidate_digest": "d".repeat(64),
                "proposal_id": "prop-evolve-001",
                "eval_run_id": "eval-evolve-001",
                "delivery_mode": "artifact_backed",
            }
        }))
        .unwrap();
        let wrong_gz = build_test_ustar_gz(&[("release.json", b'0', &wrong_manifest)]);
        let wrong_gz_digest = hex::encode(Sha256::digest(&wrong_gz));
        let mismatch_err =
            verify_archive_bytes_evolve_provenance(&wrong_gz, &wrong_gz_digest, &expected_prov)
                .expect_err("candidate_digest mismatch must fail closed");
        assert_eq!(mismatch_err.0, "evolve_provenance_mismatch");

        // 4. Archive lacking any evolve_provenance fails closed.
        let no_prov_gz =
            build_test_ustar_gz(&[("release.json", b'0', br#"{"solution":"mdn-agents"}"#)]);
        let no_prov_digest = hex::encode(Sha256::digest(&no_prov_gz));
        let missing_err =
            verify_archive_bytes_evolve_provenance(&no_prov_gz, &no_prov_digest, &expected_prov)
                .expect_err("missing provenance must fail closed");
        assert_eq!(missing_err.0, "evolve_provenance_missing");

        // 5. Path traversal entry (`../release.json`) fails closed.
        let traversal_gz = build_test_ustar_gz(&[("../release.json", b'0', &valid_manifest)]);
        let traversal_digest = hex::encode(Sha256::digest(&traversal_gz));
        let trav_err = verify_archive_bytes_evolve_provenance(
            &traversal_gz,
            &traversal_digest,
            &expected_prov,
        )
        .expect_err("path traversal must fail closed");
        assert_eq!(trav_err.0, "archive_path_traversal");

        // 6. Symlink manifest entry (`typeflag = b'2'`) fails closed with `archive_unsafe_entry_type`.
        let symlink_gz = build_test_ustar_gz(&[("release.json", b'2', b"")]);
        let symlink_digest = hex::encode(Sha256::digest(&symlink_gz));
        let sym_err =
            verify_archive_bytes_evolve_provenance(&symlink_gz, &symlink_digest, &expected_prov)
                .expect_err("symlink manifest must fail closed");
        assert_eq!(sym_err.0, "archive_unsafe_entry_type");

        // 7. P1-1a: Multi-member gzip (Member 1 valid without EOF + Member 2 `../pwned.txt` + tampered manifest) fails closed!
        {
            use flate2::Compression;
            use flate2::write::GzEncoder;
            use std::io::Write;
            let build_raw_tar = |entries: &[(&str, u8, &[u8])], with_eof: bool| -> Vec<u8> {
                let mut tar = Vec::new();
                for (name, typeflag, data) in entries {
                    let mut header = [0u8; 512];
                    let nb = name.as_bytes();
                    header[..nb.len().min(100)].copy_from_slice(&nb[..nb.len().min(100)]);
                    header[100..108].copy_from_slice(b"0000644\0");
                    header[108..116].copy_from_slice(b"0000000\0");
                    header[116..124].copy_from_slice(b"0000000\0");
                    let size_oct = format!("{:011o}\0", data.len());
                    header[124..136].copy_from_slice(size_oct.as_bytes());
                    header[136..148].copy_from_slice(b"00000000000\0");
                    header[148..156].fill(b' ');
                    header[156] = *typeflag;
                    header[257..263].copy_from_slice(b"ustar\0");
                    header[263..265].copy_from_slice(b"00");
                    let sum: u32 = header.iter().map(|&b| b as u32).sum();
                    let chk = format!("{sum:06o}\0 ");
                    header[148..156].copy_from_slice(chk.as_bytes());
                    tar.extend_from_slice(&header);
                    tar.extend_from_slice(data);
                    let rem = data.len() % 512;
                    if rem != 0 {
                        tar.resize(tar.len() + (512 - rem), 0);
                    }
                }
                if with_eof {
                    tar.extend_from_slice(&[0u8; 1024]);
                }
                tar
            };
            let gz_member = |bytes: &[u8]| -> Vec<u8> {
                let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                enc.write_all(bytes).unwrap();
                enc.finish().unwrap()
            };
            // Case 1a-i: Member 1 without EOF + Member 2 with traversal
            let mut multi = gz_member(&build_raw_tar(
                &[("release.json", b'0', &valid_manifest)],
                false,
            ));
            multi.extend_from_slice(&gz_member(&build_raw_tar(
                &[("../pwned.txt", b'0', b"pwned")],
                true,
            )));
            let multi_digest = hex::encode(Sha256::digest(&multi));
            let multi_err =
                verify_archive_bytes_evolve_provenance(&multi, &multi_digest, &expected_prov)
                    .expect_err("multi-member gzip traversal must fail closed");
            assert_eq!(multi_err.0, "archive_path_traversal");

            // Case 1a-ii: Member 1 WITH EOF + Member 2 carrying extra tar payload
            let mut multi_after_eof = gz_member(&build_raw_tar(
                &[("release.json", b'0', &valid_manifest)],
                true,
            ));
            multi_after_eof.extend_from_slice(&gz_member(&build_raw_tar(
                &[("sneaky.txt", b'0', b"hidden")],
                true,
            )));
            let eof_digest = hex::encode(Sha256::digest(&multi_after_eof));
            let eof_err = verify_archive_bytes_evolve_provenance(
                &multi_after_eof,
                &eof_digest,
                &expected_prov,
            )
            .expect_err("non-zero bytes after EOF block must fail closed");
            assert_eq!(eof_err.0, "invalid_archive");

            // Case 1a-iii: Trailing non-gzip garbage after valid gzip member
            let mut trailing = valid_gz.clone();
            trailing.extend_from_slice(b"TRAILING_GARBAGE");
            let trail_digest = hex::encode(Sha256::digest(&trailing));
            let trail_err =
                verify_archive_bytes_evolve_provenance(&trailing, &trail_digest, &expected_prov)
                    .expect_err("trailing garbage bytes after gzip stream must fail closed");
            assert_eq!(trail_err.0, "invalid_archive");
        }

        // 8. P1-1b & P1-1c: PAX (`x`), GNU LongName (`L`), non-manifest symlink (`2`), hardlink (`1`), FIFO (`6`),
        //    and regular file with non-empty `linkname` ALL fail closed with `archive_unsafe_entry_type`!
        for (label, entries) in [
            (
                "pax_header",
                vec![
                    ("release.json", b'0', valid_manifest.as_slice()),
                    ("PaxHeaders/t1", b'x', b"20 path=../pwned\n"),
                ],
            ),
            (
                "gnu_longname",
                vec![
                    ("release.json", b'0', valid_manifest.as_slice()),
                    ("././@LongLink", b'L', b"../pwned\0"),
                ],
            ),
            (
                "non_manifest_symlink",
                vec![
                    ("release.json", b'0', valid_manifest.as_slice()),
                    ("bin/evil-symlink", b'2', b""),
                ],
            ),
            (
                "non_manifest_hardlink",
                vec![
                    ("release.json", b'0', valid_manifest.as_slice()),
                    ("bin/evil-hardlink", b'1', b""),
                ],
            ),
            (
                "fifo_node",
                vec![
                    ("release.json", b'0', valid_manifest.as_slice()),
                    ("dev/evil-fifo", b'6', b""),
                ],
            ),
        ] {
            let gz = build_test_ustar_gz(&entries);
            let digest = hex::encode(Sha256::digest(&gz));
            let err = verify_archive_bytes_evolve_provenance(&gz, &digest, &expected_prov)
                .expect_err(&format!("{label} must fail closed"));
            assert_eq!(err.0, "archive_unsafe_entry_type", "{label}: {err:?}");
        }
        // Non-empty linkname on regular file header[157..257] must also fail closed!
        {
            use flate2::Compression;
            use flate2::write::GzEncoder;
            use std::io::Write;
            let mut tar = Vec::new();
            let mut header = [0u8; 512];
            header[..12].copy_from_slice(b"release.json");
            header[100..108].copy_from_slice(b"0000644\0");
            header[108..116].copy_from_slice(b"0000000\0");
            header[116..124].copy_from_slice(b"0000000\0");
            let size_oct = format!("{:011o}\0", valid_manifest.len());
            header[124..136].copy_from_slice(size_oct.as_bytes());
            header[136..148].copy_from_slice(b"00000000000\0");
            header[148..156].fill(b' ');
            header[156] = b'0';
            header[157..168].copy_from_slice(b"/etc/passwd");
            header[257..263].copy_from_slice(b"ustar\0");
            header[263..265].copy_from_slice(b"00");
            let sum: u32 = header.iter().map(|&b| b as u32).sum();
            let chk = format!("{sum:06o}\0 ");
            header[148..156].copy_from_slice(chk.as_bytes());
            tar.extend_from_slice(&header);
            tar.extend_from_slice(&valid_manifest);
            let rem = valid_manifest.len() % 512;
            if rem != 0 {
                tar.resize(tar.len() + (512 - rem), 0);
            }
            tar.extend_from_slice(&[0u8; 1024]);
            let mut enc = GzEncoder::new(Vec::new(), Compression::default());
            enc.write_all(&tar).unwrap();
            let link_gz = enc.finish().unwrap();
            let link_digest = hex::encode(Sha256::digest(&link_gz));
            let err =
                verify_archive_bytes_evolve_provenance(&link_gz, &link_digest, &expected_prov)
                    .expect_err("non-empty linkname must fail closed");
            assert_eq!(err.0, "archive_unsafe_entry_type");
        }

        // 9. P1-1d: Canonical path normalization catches `././release.json` shadowing & duplicates!
        let valid_prov_only = serde_json::to_vec(&expected_prov).unwrap();
        let shadow_gz = build_test_ustar_gz(&[
            ("evolve-provenance.json", b'0', &valid_prov_only),
            ("././release.json", b'0', &wrong_manifest),
        ]);
        let shadow_digest = hex::encode(Sha256::digest(&shadow_gz));
        let shadow_err =
            verify_archive_bytes_evolve_provenance(&shadow_gz, &shadow_digest, &expected_prov)
                .expect_err("././release.json manifest shadowing must fail closed");
        assert_eq!(shadow_err.0, "evolve_provenance_mismatch");

        let dup_gz = build_test_ustar_gz(&[
            ("release.json", b'0', &valid_manifest),
            ("././release.json", b'0', &valid_manifest),
        ]);
        let dup_digest = hex::encode(Sha256::digest(&dup_gz));
        let dup_err = verify_archive_bytes_evolve_provenance(&dup_gz, &dup_digest, &expected_prov)
            .expect_err("duplicate canonical manifest path must fail closed");
        assert_eq!(dup_err.0, "archive_duplicate_entry");

        // 10. P2-4: Unsolicited optional `holdout_eval_run_id` / `agent_version_id` when expected is None fails closed!
        let mut expected_no_opt = expected_prov.clone();
        expected_no_opt.holdout_eval_run_id = None;
        expected_no_opt.agent_version_id = None;
        let injected_opt_manifest = serde_json::to_vec(&json!({
            "solution": "mdn-agents",
            "evolve_provenance": {
                "candidate_digest": expected_prov.candidate_digest,
                "proposal_id": "prop-evolve-001",
                "eval_run_id": "eval-evolve-001",
                "holdout_eval_run_id": "injected-holdout-id",
                "delivery_mode": "artifact_backed",
            }
        }))
        .unwrap();
        let injected_gz = build_test_ustar_gz(&[("release.json", b'0', &injected_opt_manifest)]);
        let injected_digest = hex::encode(Sha256::digest(&injected_gz));
        let injected_err = verify_archive_bytes_evolve_provenance(
            &injected_gz,
            &injected_digest,
            &expected_no_opt,
        )
        .expect_err("unsolicited optional provenance fields must fail closed");
        assert_eq!(injected_err.0, "evolve_provenance_mismatch");

        // 11. Round-2 P1-R2-1, P1-R2-2, P2-R2-1 regression vectors (1E-1J):
        {
            use flate2::Compression;
            use flate2::write::GzEncoder;
            use std::io::Write;

            type CustomTarEntry<'a> = (
                &'a str,
                &'a str,
                u8,
                &'a [u8; 6],
                &'a [u8; 2],
                Option<&'a [u8; 12]>,
                &'a [u8],
            );
            let build_custom_tar_gz = |entries: &[CustomTarEntry<'_>]| -> Vec<u8> {
                let mut tar = Vec::new();
                for (name, prefix, typeflag, magic, version, custom_size, data) in entries {
                    let mut header = [0u8; 512];
                    let nb = name.as_bytes();
                    header[..nb.len().min(100)].copy_from_slice(&nb[..nb.len().min(100)]);
                    let pb = prefix.as_bytes();
                    header[345..345 + pb.len().min(155)].copy_from_slice(&pb[..pb.len().min(155)]);
                    header[100..108].copy_from_slice(b"0000644\0");
                    header[108..116].copy_from_slice(b"0000000\0");
                    header[116..124].copy_from_slice(b"0000000\0");
                    if let Some(sz) = custom_size {
                        header[124..136].copy_from_slice(*sz);
                    } else {
                        let size_oct = format!("{:011o}\0", data.len());
                        header[124..136].copy_from_slice(size_oct.as_bytes());
                    }
                    header[136..148].copy_from_slice(b"00000000000\0");
                    header[148..156].fill(b' ');
                    header[156] = *typeflag;
                    header[257..263].copy_from_slice(*magic);
                    header[263..265].copy_from_slice(*version);
                    let sum: u32 = header.iter().map(|&b| b as u32).sum();
                    let chk = format!("{sum:06o}\0 ");
                    header[148..156].copy_from_slice(chk.as_bytes());
                    tar.extend_from_slice(&header);
                    tar.extend_from_slice(data);
                    let rem = data.len() % 512;
                    if rem != 0 {
                        tar.resize(tar.len() + (512 - rem), 0);
                    }
                }
                tar.extend_from_slice(&[0u8; 1024]);
                let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                enc.write_all(&tar).unwrap();
                enc.finish().unwrap()
            };

            let ustar_magic = b"ustar\0";
            let ustar_ver = b"00";

            // Positive control: valid POSIX USTAR with directory (`packs/`) + regular `release.json` passes!
            let dir_ok_gz = build_custom_tar_gz(&[
                ("packs/", "", b'5', ustar_magic, ustar_ver, None, b""),
                (
                    "release.json",
                    "",
                    b'0',
                    ustar_magic,
                    ustar_ver,
                    None,
                    &valid_manifest,
                ),
            ]);
            let dir_ok_digest = hex::encode(Sha256::digest(&dir_ok_gz));
            assert!(
                verify_archive_bytes_evolve_provenance(&dir_ok_gz, &dir_ok_digest, &expected_prov)
                    .is_ok()
            );

            // 1E: V7 magic with prefix="decoy" + name="release.json" -> rejected (`invalid_archive`)!
            let v7_gz = build_custom_tar_gz(&[
                (
                    "release.json",
                    "",
                    b'0',
                    ustar_magic,
                    ustar_ver,
                    None,
                    &valid_manifest,
                ),
                (
                    "release.json",
                    "decoy",
                    b'0',
                    b"\0\0\0\0\0\0",
                    b"\0\0",
                    None,
                    &wrong_manifest,
                ),
            ]);
            let v7_digest = hex::encode(Sha256::digest(&v7_gz));
            let v7_err = verify_archive_bytes_evolve_provenance(&v7_gz, &v7_digest, &expected_prov)
                .expect_err("V7 non-USTAR header must fail closed");
            assert_eq!(v7_err.0, "invalid_archive", "{v7_err:?}");

            // 1F: old-GNU magic (`"ustar "` + `" \0"`) with prefix="decoy" + name="release.json" -> rejected!
            let gnu_gz = build_custom_tar_gz(&[
                (
                    "release.json",
                    "",
                    b'0',
                    ustar_magic,
                    ustar_ver,
                    None,
                    &valid_manifest,
                ),
                (
                    "release.json",
                    "decoy",
                    b'0',
                    b"ustar ",
                    b" \0",
                    None,
                    &wrong_manifest,
                ),
            ]);
            let gnu_digest = hex::encode(Sha256::digest(&gnu_gz));
            let gnu_err =
                verify_archive_bytes_evolve_provenance(&gnu_gz, &gnu_digest, &expected_prov)
                    .expect_err("old-GNU non-USTAR header must fail closed");
            assert_eq!(gnu_err.0, "invalid_archive", "{gnu_err:?}");

            // 1G (V7): V7 magic with prefix="decoy" + name="/tmp/pwned-abs.txt" -> rejected!
            let v7_abs_gz = build_custom_tar_gz(&[
                (
                    "release.json",
                    "",
                    b'0',
                    ustar_magic,
                    ustar_ver,
                    None,
                    &valid_manifest,
                ),
                (
                    "/tmp/pwned-abs.txt",
                    "decoy",
                    b'0',
                    b"\0\0\0\0\0\0",
                    b"\0\0",
                    None,
                    b"pwned",
                ),
            ]);
            let v7_abs_digest = hex::encode(Sha256::digest(&v7_abs_gz));
            let v7_abs_err =
                verify_archive_bytes_evolve_provenance(&v7_abs_gz, &v7_abs_digest, &expected_prov)
                    .expect_err("V7 absolute name must fail closed");
            assert_eq!(v7_abs_err.0, "invalid_archive", "{v7_abs_err:?}");

            // 1G (USTAR): Valid USTAR with leading `/` on `name` OR `prefix` -> rejected (`archive_path_traversal`)!
            for (label, name, prefix) in [
                ("ustar_abs_name_with_prefix", "/tmp/pwned-abs.txt", "decoy"),
                ("ustar_abs_prefix", "benign.txt", "/decoy"),
            ] {
                let abs_gz = build_custom_tar_gz(&[
                    (
                        "release.json",
                        "",
                        b'0',
                        ustar_magic,
                        ustar_ver,
                        None,
                        &valid_manifest,
                    ),
                    (name, prefix, b'0', ustar_magic, ustar_ver, None, b"pwned"),
                ]);
                let abs_digest = hex::encode(Sha256::digest(&abs_gz));
                let err =
                    verify_archive_bytes_evolve_provenance(&abs_gz, &abs_digest, &expected_prov)
                        .expect_err(&format!("{label} must fail closed"));
                assert_eq!(err.0, "archive_path_traversal", "{label}: {err:?}");
            }

            // 1H & 1I: Octal size smuggling (`+`, `\n`, `-`, `\r`, `\t`, empty/space-only, post-NUL garbage) -> rejected (`invalid_archive`)!
            let smuggled_body = vec![0u8; 2048];
            for (label, bad_size) in [
                ("plus_sign_size", *b"+0000004000\0"),
                ("newline_size", *b"\n0000002000\0"),
                ("minus_sign_size", *b"-0000000000\0"),
                ("cr_size", *b"\r0000000000\0"),
                ("tab_size", *b"\t0000000000\0"),
                ("space_only_size", *b"           \0"),
                ("post_nul_garbage_size", *b"000\0BAD\0\0\0\0\0"),
            ] {
                let smuggle_gz = build_custom_tar_gz(&[
                    (
                        "release.json",
                        "",
                        b'0',
                        ustar_magic,
                        ustar_ver,
                        None,
                        &valid_manifest,
                    ),
                    (
                        "decoy.txt",
                        "",
                        b'0',
                        ustar_magic,
                        ustar_ver,
                        Some(&bad_size),
                        &smuggled_body,
                    ),
                ]);
                let smuggle_digest = hex::encode(Sha256::digest(&smuggle_gz));
                let err = verify_archive_bytes_evolve_provenance(
                    &smuggle_gz,
                    &smuggle_digest,
                    &expected_prov,
                )
                .expect_err(&format!("{label} must fail closed"));
                assert_eq!(err.0, "invalid_archive", "{label}: {err:?}");
            }

            // 1J: Regular file (`typeflag = '0'`) with trailing `/` (`"release.json/"`) -> rejected (`archive_unsafe_entry_type`)!
            let trailing_slash_gz = build_custom_tar_gz(&[(
                "release.json/",
                "",
                b'0',
                ustar_magic,
                ustar_ver,
                None,
                &valid_manifest,
            )]);
            let trailing_slash_digest = hex::encode(Sha256::digest(&trailing_slash_gz));
            let ts_err = verify_archive_bytes_evolve_provenance(
                &trailing_slash_gz,
                &trailing_slash_digest,
                &expected_prov,
            )
            .expect_err("regular file with trailing '/' must fail closed");
            assert_eq!(ts_err.0, "archive_unsafe_entry_type", "{ts_err:?}");
        }

        // 12. Gzip decompression bomb (> 64 MiB decompressed) fails closed.
        {
            use flate2::Compression;
            use flate2::write::GzEncoder;
            use std::io::Write;
            let mut enc = GzEncoder::new(Vec::new(), Compression::best());
            let chunk = vec![0u8; 1024 * 1024];
            for _ in 0..65 {
                enc.write_all(&chunk).unwrap();
            }
            let bomb_gz = enc.finish().unwrap();
            assert!(bomb_gz.len() < MAX_APOLLO_ARCHIVE_COMPRESSED_BYTES);
            let bomb_digest = hex::encode(Sha256::digest(&bomb_gz));
            let bomb_err =
                verify_archive_bytes_evolve_provenance(&bomb_gz, &bomb_digest, &expected_prov)
                    .expect_err("decompression bomb must fail closed");
            assert_eq!(bomb_err.0, "archive_decompressed_too_large");
        }
    }

    #[tokio::test]
    async fn apollo_artifact_delivery_spec_enforces_pr14_provenance_expected_digest_and_convergence()
     {
        let cand_hex = "e".repeat(64);
        let proposal_id = Uuid::new_v4().to_string();
        let eval_run_id = Uuid::new_v4().to_string();
        let expected_prov = ApolloEvolveProvenance {
            candidate_digest: cand_hex.clone(),
            proposal_id: proposal_id.clone(),
            eval_run_id: eval_run_id.clone(),
            holdout_eval_run_id: None,
            agent_version_id: Some(Uuid::new_v4().to_string()),
            delivery_mode: "artifact_backed".to_string(),
        };

        #[derive(Clone)]
        struct Pr14MockHub {
            releases: Arc<Mutex<Vec<Value>>>,
            installation: Arc<Mutex<Value>>,
            desired_payloads: Arc<Mutex<Vec<Value>>>,
            convergence_payloads: Arc<Mutex<Vec<Value>>>,
            convergence_response: Arc<Mutex<Value>>,
            artifact_override: Arc<Mutex<Option<Vec<u8>>>>,
        }

        let hub = Pr14MockHub {
            releases: Arc::new(Mutex::new(vec![json!({
                "archiveDigest": AGENT_DIGEST_V2,
                "solution": "mdn-agents",
                "solutionVersion": "2.1.0",
                "kind": "agent",
                "channel": "release",
                "signed": true,
                "recalled": false,
                "evolve_provenance": expected_prov,
                "signature": {
                    "format": "mdn-apollo-release-signature-v1",
                    "evolve_provenance": expected_prov,
                    "signature": { "algorithm": "ed25519", "keyId": "k1", "value": "c2ln" }
                }
            })])),
            installation: Arc::new(Mutex::new(json!({
                "installationId": "prod-inst-pr14",
                "customer": "acme",
                "stage": "production",
                "channel": "release",
                "desired": {
                    "solution": "mdn-agents",
                    "solutionVersion": "1.0.0",
                    "archiveDigest": AGENT_DIGEST_V1,
                    "recalled": false
                },
                "actual": {
                    "solution": "mdn-agents",
                    "solutionVersion": "1.0.0",
                    "archiveDigest": AGENT_DIGEST_V1
                },
                "active_candidate_digest": Value::Null,
                "active_proposal_id": Value::Null,
                "active_eval_run_id": Value::Null,
                "healthStatus": "healthy",
                "drift": "drifted",
                "blockedReason": Value::Null,
                "paused": false,
                "lastVerifiedAt": "2026-12-09T00:00:00Z"
            }))),
            desired_payloads: Arc::new(Mutex::new(Vec::new())),
            convergence_payloads: Arc::new(Mutex::new(Vec::new())),
            convergence_response: Arc::new(Mutex::new(json!({
                "matched": true,
                "reasons": [],
                "observed": { "active_candidate_digest": cand_hex }
            }))),
            artifact_override: Arc::new(Mutex::new(None)),
        };

        let router = Router::new()
            .route(
                "/api/v1/releases",
                get(|State(h): State<Pr14MockHub>| async move {
                    Json(Value::Array(h.releases.lock().await.clone()))
                }),
            )
            .route(
                "/api/v1/artifacts/{digest}",
                get(|State(h): State<Pr14MockHub>| async move {
                    if let Some(bytes) = h.artifact_override.lock().await.clone() {
                        (StatusCode::OK, bytes).into_response()
                    } else {
                        (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" })))
                            .into_response()
                    }
                }),
            )
            .route(
                "/api/v1/installations",
                get(|State(h): State<Pr14MockHub>| async move {
                    Json(json!([h.installation.lock().await.clone()]))
                }),
            )
            .route(
                "/api/v1/installations/{id}",
                get(|State(h): State<Pr14MockHub>| async move {
                    Json(h.installation.lock().await.clone())
                }),
            )
            .route(
                "/api/v1/installations/{id}/desired",
                put(
                    |State(h): State<Pr14MockHub>, Json(body): Json<Value>| async move {
                        h.desired_payloads.lock().await.push(body.clone());
                        let mut inst = h.installation.lock().await;
                        if let Some(d) = inst.get_mut("desired").and_then(Value::as_object_mut) {
                            if let Some(v) = body.get("desiredSolutionVersion") {
                                d.insert("solutionVersion".to_string(), v.clone());
                            }
                            if let Some(v) = body.get("desiredArchiveDigest") {
                                d.insert("archiveDigest".to_string(), v.clone());
                            }
                        }
                        Json(inst.clone())
                    },
                ),
            )
            .route(
                "/api/v1/solve",
                post(|| async {
                    Json(json!({ "planDigest": SOLVED_PLAN_DIGEST, "upToDate": true, "steps": [] }))
                }),
            )
            .route("/api/v1/waves", get(|| async { Json(json!([])) }))
            .route(
                "/api/v1/installations/{id}/verify-convergence",
                post(
                    |State(h): State<Pr14MockHub>, Json(body): Json<Value>| async move {
                        h.convergence_payloads.lock().await.push(body);
                        Json(h.convergence_response.lock().await.clone())
                    },
                ),
            )
            .with_state(hub.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });

        let hub_url = format!("http://{addr}");
        let lookup = move |key: &str| match key {
            "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE" => Some("apollo".to_string()),
            "MDN_AGENTS_APOLLO_HUB_URL" => Some(hub_url.clone()),
            "MDN_AGENTS_APOLLO_HUB_TOKEN" => Some(TEST_APOLLO_TOKEN.to_string()),
            "MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE" => Some("true".to_string()),
            _ => None,
        };

        let make_spec = || ApolloArtifactDeliverySpec {
            release_id: Uuid::new_v4(),
            subject_kind: "agent_release".to_string(),
            agent_id: Some(Uuid::new_v4()),
            agent_version_id: Some(Uuid::new_v4()),
            environment: "production".to_string(),
            delivery_mode: "artifact_backed".to_string(),
            candidate_digest: Some(format!("sha256:{cand_hex}")),
            apollo_archive_digest: Some(AGENT_DIGEST_V2.to_string()),
            evolve_provenance: Some(expected_prov.clone()),
            binding: ApolloPolicyBinding {
                rollout_scope: Some("runtime_artifact".to_string()),
                require_runtime_rollout: Some(true),
                solution: Some("mdn-agents".to_string()),
                solution_version: Some("2.1.0".to_string()),
                archive_digest: Some(AGENT_DIGEST_V2.to_string()),
                installation_id: Some("prod-inst-pr14".to_string()),
                sync_desired: Some(true),
                require_signature: Some(true),
                candidate_digest: Some(cand_hex.clone()),
                evolve_provenance: Some(expected_prov.clone()),
                ..ApolloPolicyBinding::default()
            },
        };

        // 1. Pre-convergence: pushes `expected_candidate_digest` in PUT /desired and blocks `actual_digest_mismatch`.
        let pre = execute_apollo_artifact_delivery_controller(&lookup, &make_spec(), Utc::now())
            .await
            .expect("controller result");
        assert_eq!(pre["status"], "blocked");
        assert_eq!(pre["apollo_blocked_reason"], "actual_digest_mismatch");
        let desired_sent = hub.desired_payloads.lock().await;
        assert_eq!(desired_sent.len(), 1);
        assert_eq!(desired_sent[0]["expected_candidate_digest"], cand_hex);
        drop(desired_sent);

        // 2. Archive updated on Spoke, but active_candidate_digest mismatches -> blocked fail-closed!
        *hub.installation.lock().await = json!({
            "installationId": "prod-inst-pr14",
            "customer": "acme",
            "stage": "production",
            "channel": "release",
            "desired": { "solution": "mdn-agents", "solutionVersion": "2.1.0", "archiveDigest": AGENT_DIGEST_V2, "recalled": false },
            "actual": { "solution": "mdn-agents", "solutionVersion": "2.1.0", "archiveDigest": AGENT_DIGEST_V2 },
            "active_candidate_digest": "f".repeat(64),
            "active_proposal_id": proposal_id,
            "active_eval_run_id": eval_run_id,
            "healthStatus": "healthy",
            "drift": "in_sync",
            "blockedReason": Value::Null,
            "paused": false,
            "lastVerifiedAt": "2026-12-09T00:01:00Z"
        });
        let wrong_active =
            execute_apollo_artifact_delivery_controller(&lookup, &make_spec(), Utc::now())
                .await
                .unwrap();
        assert_eq!(wrong_active["status"], "blocked");
        assert_eq!(
            wrong_active["apollo_blocked_reason"],
            "actual_candidate_digest_mismatch"
        );

        // 3. Matching active_* fields, but verify-convergence returns matched=false -> blocked fail-closed!
        *hub.installation.lock().await = json!({
            "installationId": "prod-inst-pr14",
            "customer": "acme",
            "stage": "production",
            "channel": "release",
            "desired": { "solution": "mdn-agents", "solutionVersion": "2.1.0", "archiveDigest": AGENT_DIGEST_V2, "recalled": false },
            "actual": { "solution": "mdn-agents", "solutionVersion": "2.1.0", "archiveDigest": AGENT_DIGEST_V2 },
            "active_candidate_digest": cand_hex,
            "active_proposal_id": proposal_id,
            "active_eval_run_id": eval_run_id,
            "healthStatus": "healthy",
            "drift": "in_sync",
            "blockedReason": Value::Null,
            "paused": false,
            "lastVerifiedAt": "2026-12-09T00:02:00Z"
        });
        *hub.convergence_response.lock().await = json!({
            "matched": false,
            "reasons": ["not_verified"]
        });
        let conv_fail =
            execute_apollo_artifact_delivery_controller(&lookup, &make_spec(), Utc::now())
                .await
                .unwrap();
        assert_eq!(conv_fail["status"], "blocked");
        assert_eq!(
            conv_fail["apollo_blocked_reason"],
            "apollo_convergence_not_verified"
        );

        // 4. verify-convergence returns matched=true & reasons=[] -> PROMOTED with full identity!
        *hub.convergence_response.lock().await = json!({
            "matched": true,
            "reasons": [],
            "observed": {
                "active_candidate_digest": cand_hex,
                "active_proposal_id": proposal_id,
                "active_eval_run_id": eval_run_id
            }
        });
        let ok = execute_apollo_artifact_delivery_controller(&lookup, &make_spec(), Utc::now())
            .await
            .unwrap();
        assert_eq!(ok["status"], "promoted", "expected promoted: {ok}");
        assert_eq!(ok["provenance_verified"], true);
        assert_eq!(ok["identity_verified"], true);
        assert_eq!(ok["active_candidate_digest"], cand_hex);
        assert_eq!(ok["active_proposal_id"], proposal_id);
        assert_eq!(ok["active_eval_run_id"], eval_run_id);
        assert_eq!(ok["convergence_verification"]["matched"], true);

        let conv_payloads = hub.convergence_payloads.lock().await;
        let last_conv = conv_payloads.last().expect("convergence call");
        assert_eq!(last_conv["expected_candidate_digest"], cand_hex);
        assert_eq!(last_conv["expected_proposal_id"], proposal_id);
        assert_eq!(last_conv["expected_eval_run_id"], eval_run_id);
        assert_eq!(last_conv["expected_archive_digest"], AGENT_DIGEST_V2);

        // 5. P1-2: Under REQUIRE_SIGNATURE=true, Hub release signed WITHOUT `evolve_provenance`
        //    (and omitting top-level `evolve_provenance`) MUST fail closed with `evolve_provenance_unsigned`
        //    EVEN WHEN `GET /api/v1/artifacts/{digest}` serves an unsigned tarball with matching `release.json`!
        let valid_tar_manifest = serde_json::to_vec(&json!({
            "solution": "mdn-agents",
            "evolve_provenance": expected_prov,
        }))
        .unwrap();
        let valid_tar_gz = build_test_ustar_gz(&[("release.json", b'0', &valid_tar_manifest)]);
        let valid_tar_digest = hex::encode(Sha256::digest(&valid_tar_gz));
        *hub.artifact_override.lock().await = Some(valid_tar_gz.clone());
        *hub.releases.lock().await = vec![json!({
            "archiveDigest": valid_tar_digest,
            "solution": "mdn-agents",
            "solutionVersion": "2.1.0",
            "kind": "agent",
            "channel": "release",
            "signed": true,
            "recalled": false,
            "signature": {
                "format": "mdn-apollo-release-signature-v1",
                "signature": { "algorithm": "ed25519", "keyId": "k1", "value": "c2ln" }
            }
        })];
        let mut unsigned_spec = make_spec();
        unsigned_spec.apollo_archive_digest = Some(valid_tar_digest.clone());
        unsigned_spec.binding.archive_digest = Some(valid_tar_digest.clone());
        let unsigned_res =
            execute_apollo_artifact_delivery_controller(&lookup, &unsigned_spec, Utc::now())
                .await
                .unwrap();
        assert_eq!(unsigned_res["status"], "blocked", "{unsigned_res}");
        assert_eq!(
            unsigned_res["apollo_blocked_reason"], "evolve_provenance_unsigned",
            "unsigned provenance must NOT fall back to archive manifest: {unsigned_res}"
        );

        // 6. P1-2: Malformed top-level `evolve_provenance` MUST fail closed with `invalid_evolve_provenance`
        //    even when `signature.evolve_provenance` parses validly!
        *hub.releases.lock().await = vec![json!({
            "archiveDigest": valid_tar_digest,
            "solution": "mdn-agents",
            "solutionVersion": "2.1.0",
            "kind": "agent",
            "channel": "release",
            "signed": true,
            "recalled": false,
            "evolve_provenance": { "candidate_digest": "NOT-VALID-HEX", "extra_field": true },
            "signature": {
                "format": "mdn-apollo-release-signature-v1",
                "evolve_provenance": expected_prov,
                "signature": { "algorithm": "ed25519", "keyId": "k1", "value": "c2ln" }
            }
        })];
        let malformed_top =
            execute_apollo_artifact_delivery_controller(&lookup, &unsigned_spec, Utc::now())
                .await
                .unwrap();
        assert_eq!(malformed_top["status"], "blocked", "{malformed_top}");
        assert_eq!(
            malformed_top["apollo_blocked_reason"],
            "invalid_evolve_provenance"
        );

        // 7. P1-2: Candidate-digest-only branch (`evolve_provenance = None`) MUST also enforce
        //    `evolve_provenance_unsigned` under REQUIRE_SIGNATURE=true AND archive manifest verification!
        let mut cand_only_spec = unsigned_spec.clone();
        cand_only_spec.evolve_provenance = None;
        cand_only_spec.binding.evolve_provenance = None;
        *hub.releases.lock().await = vec![json!({
            "archiveDigest": valid_tar_digest,
            "solution": "mdn-agents",
            "solutionVersion": "2.1.0",
            "kind": "agent",
            "channel": "release",
            "signed": true,
            "recalled": false,
            "evolve_provenance": expected_prov,
            "signature": {
                "format": "mdn-apollo-release-signature-v1",
                "signature": { "algorithm": "ed25519", "keyId": "k1", "value": "c2ln" }
            }
        })];
        let cand_unsigned =
            execute_apollo_artifact_delivery_controller(&lookup, &cand_only_spec, Utc::now())
                .await
                .unwrap();
        assert_eq!(cand_unsigned["status"], "blocked", "{cand_unsigned}");
        assert_eq!(
            cand_unsigned["apollo_blocked_reason"],
            "evolve_provenance_unsigned"
        );

        // Candidate-digest-only branch with signed Hub provenance STILL checks downloaded archive manifest!
        let bad_tar_gz = build_test_ustar_gz(&[("release.json", b'0', br#"{"solution":"mdn-agents","candidate_digest":"0000000000000000000000000000000000000000000000000000000000000000"}"#)]);
        let bad_tar_digest = hex::encode(Sha256::digest(&bad_tar_gz));
        *hub.artifact_override.lock().await = Some(bad_tar_gz);
        *hub.releases.lock().await = vec![json!({
            "archiveDigest": bad_tar_digest,
            "solution": "mdn-agents",
            "solutionVersion": "2.1.0",
            "kind": "agent",
            "channel": "release",
            "signed": true,
            "recalled": false,
            "evolve_provenance": expected_prov,
            "signature": {
                "format": "mdn-apollo-release-signature-v1",
                "evolve_provenance": expected_prov,
                "signature": { "algorithm": "ed25519", "keyId": "k1", "value": "c2ln" }
            }
        })];
        cand_only_spec.apollo_archive_digest = Some(bad_tar_digest.clone());
        cand_only_spec.binding.archive_digest = Some(bad_tar_digest);
        let cand_bad_archive =
            execute_apollo_artifact_delivery_controller(&lookup, &cand_only_spec, Utc::now())
                .await
                .unwrap();
        assert_eq!(cand_bad_archive["status"], "blocked", "{cand_bad_archive}");
        assert_eq!(
            cand_bad_archive["apollo_blocked_reason"],
            "evolve_provenance_mismatch"
        );

        server.abort();
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn apollo_require_runtime_rollout_blocks_silent_downgrade_without_controller() {
        let _lock = crate::tests::env_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _dev_auth = crate::tests::EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
        let _g_mode = crate::tests::EnvVarGuard::remove("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE");
        let _g_req =
            crate::tests::EnvVarGuard::remove("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_REQUIRED");
        let _g_url = crate::tests::EnvVarGuard::remove("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_URL");
        let _g_hub = crate::tests::EnvVarGuard::remove("MDN_AGENTS_APOLLO_HUB_URL");
        let _g_rollout_off =
            crate::tests::EnvVarGuard::remove("MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT");

        let state = test_app_state();
        let (agent_id, eval_run_id) = seed_agent_with_passing_eval(&state).await;
        let app = crate::build_router(state.clone());

        // Pre-create a legacy `behavior_config_only` release BEFORE REQUIRE_RUNTIME_ROLLOUT=true is enabled.
        let (pre_status, pre_req) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "production",
                "min_score": 0.0,
                "approver_subject": "release-approver"
            })),
        )
        .await;
        assert_eq!(pre_status, StatusCode::OK, "{pre_req}");
        let pre_id = pre_req["id"].as_str().expect("pre release id");

        let (pre_auto_status, pre_auto_req) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "production",
                "min_score": 0.0,
                "approver_subject": "system",
                "auto_approve": true
            })),
        )
        .await;
        assert_eq!(pre_auto_status, StatusCode::OK, "{pre_auto_req}");
        let pre_auto_id = pre_auto_req["id"].as_str().expect("pre auto id");

        // Now enable MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true with NO controller URL configured!
        let _g_rollout_on =
            crate::tests::EnvVarGuard::set("MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT", "true");

        // 1. POST /release-requests with runtime_artifact & require_runtime_rollout=true (missing archive_digest)
        //    MUST fail closed with 400 (never persisting behavior_config_only).
        let (bad_req_status, bad_req_err) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "production",
                "min_score": 0.0,
                "approver_subject": "release-approver",
                "apollo": {
                    "rollout_scope": "runtime_artifact",
                    "require_runtime_rollout": true,
                    "solution": "mdn-agents"
                }
            })),
        )
        .await;
        assert_eq!(bad_req_status, StatusCode::BAD_REQUEST, "{bad_req_err}");
        assert!(
            bad_req_err["error"]
                .as_str()
                .unwrap_or_default()
                .contains("missing_apollo_artifact_digest")
        );

        // 2. Manual `/approve` on pre-existing `behavior_config_only` release MUST fail closed with 409!
        let (approve_status, approve_err) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/releases/{pre_id}/approve"),
            "release-approver",
            None,
        )
        .await;
        assert_eq!(approve_status, StatusCode::CONFLICT, "{approve_err}");
        assert!(
            approve_err["error"]
                .as_str()
                .unwrap_or_default()
                .contains("artifact_backed_delivery_required"),
            "got: {approve_err}"
        );

        // 3. Scheduled `execute_due_agent_release_promotions` MUST also skip the legacy release fail-closed!
        let run = execute_due_agent_release_promotions(&state)
            .await
            .expect("run due");
        assert_eq!(run.promoted_count, 0, "{run:?}");
        let auto_entry = run
            .results
            .iter()
            .find(|item| item["release_id"] == pre_auto_id)
            .expect("pre_auto result");
        assert_eq!(auto_entry["status"], "skipped");
        assert_eq!(auto_entry["reason"], "artifact_backed_delivery_required");

        // 4. Valid `artifact_backed` release WITHOUT configured controller MUST fail closed on `/approve` AND `run-due`!
        let (art_status, art_req) = http_json_call(
            app.clone(),
            "POST",
            &format!("/api/agents/{agent_id}/release-requests"),
            "release-requester",
            Some(json!({
                "eval_run_id": eval_run_id,
                "environment": "production",
                "min_score": 0.0,
                "approver_subject": "release-approver",
                "apollo": {
                    "rollout_scope": "runtime_artifact",
                    "require_runtime_rollout": true,
                    "solution": "mdn-agents",
                    "archive_digest": AGENT_DIGEST_V2
                }
            })),
        )
        .await;
        assert_eq!(art_status, StatusCode::OK, "{art_req}");
        assert_eq!(art_req["delivery_mode"], "artifact_backed");
        let art_id = art_req["id"].as_str().expect("art id");
        let (art_approve_status, art_approve_err) = http_json_call(
            app,
            "POST",
            &format!("/api/agents/{agent_id}/releases/{art_id}/approve"),
            "release-approver",
            None,
        )
        .await;
        assert_eq!(
            art_approve_status,
            StatusCode::BAD_REQUEST,
            "{art_approve_err}"
        );
        assert!(
            art_approve_err["error"]
                .as_str()
                .unwrap_or_default()
                .contains("configured Apollo release controller")
        );
    }
}
