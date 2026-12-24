use anyhow::Result;
use chrono::Utc;
use serde_json::Value;
use serde_json::json;
use sha2::Digest;
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::eval_foundry_trial::{
    FoundryTrialBatchBudget, FoundryTrialBatchOutput, ResolvedFoundryTrialTarget,
    compute_eval_dataset_snapshot_digest, detect_foundry_clearance_context,
    execute_foundry_trial_batch, resolve_foundry_trial_target,
};
use crate::eval_judge::{EvalJudgeRequest, GovernedJudgeOutcome, grade_with_governed_judge};
use crate::eval_live_replay::{
    EVAL_ALLOWED_HOSTS_ENV, EvalExecutionMode, LiveReplayConfig, ResolvedLiveEvalProvider,
    execute_and_grade_live_case, parse_eval_execution_mode, resolve_live_eval_provider,
};
use crate::eval_runtime::compute_eval_run_aggregate_stats;
use crate::policy::{agent_version_tool_enabled, ensure_read_only_sql_with_policy};
use crate::store_backend::StoreBackend;
use crate::store_rows::{
    agent_version_from_row, eval_case_from_row, eval_dataset_from_row,
    eval_run_case_trial_from_row, eval_run_from_row,
};
use crate::{
    AgentRelease, AgentVersion, ApolloEvolveProvenance, ApolloReleasePolicyInput, AppError,
    AppState, CreateEvalCase, CreateEvalDataset, CreateEvalRun, CreatePolicyRevision, EvalCase,
    EvalDataset, EvalEvolvePolicyRevisionDraft, EvalEvolveProposal, EvalEvolveReleaseRequest,
    EvalRun, EvalRunCaseTrial, EvalTargetKind, EvolveDeliveryMode, PolicyConfig, PolicyRevision,
    PreActionInterceptionMode, RequestReleaseFromEvolveProposal, RuntimeAdapterRegistry,
    extract_and_validate_proposal_holdout_run_id, extract_evolve_policy_tightening_tools,
    normalize_evolve_release_environment, optional_trimmed, resolve_holdout_min_score,
    validate_eval_run_release_gate, validate_policy_revision_input,
};

const EVAL_RUN_COLUMNS: &str = "id, dataset_id, agent_id, agent_version_id, target_kind, target_ref, trials_per_case, max_cost_usd, aggregate_stats, status, score, details, created_at";
const EVAL_RUN_CASE_TRIAL_COLUMNS: &str = "id, tenant_id, eval_run_id, dataset_id, case_id, trial_index, kind, passed, score, safety_passed, blocked, blocked_reason, latency_ms, prompt_tokens, completion_tokens, total_tokens, estimated_cost_usd, output_json, scenario_diff_json, tool_trace_json, judge_verdict_json, foundry_receipt_id, foundry_receipt_digest, details_json, created_at";
const EVAL_EVOLVE_PROPOSAL_COLUMNS: &str = "id, tenant_id, dataset_id, baseline_eval_run_id, candidate_eval_run_id, agent_id, title, summary, status, proposed_changes, verification_report, created_by, decided_by, decision_reason, policy_revision_id, release_request_id, created_at, updated_at";

fn eval_evolve_proposal_from_row(row: PgRow) -> Result<EvalEvolveProposal, AppError> {
    Ok(EvalEvolveProposal {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        dataset_id: row.try_get("dataset_id")?,
        baseline_eval_run_id: row.try_get("baseline_eval_run_id")?,
        candidate_eval_run_id: row.try_get("candidate_eval_run_id")?,
        agent_id: row.try_get("agent_id")?,
        title: row.try_get("title")?,
        summary: row.try_get("summary")?,
        status: row.try_get("status")?,
        proposed_changes: row.try_get("proposed_changes")?,
        verification_report: row.try_get("verification_report")?,
        created_by: row.try_get("created_by")?,
        decided_by: row.try_get("decided_by")?,
        decision_reason: row.try_get("decision_reason")?,
        policy_revision_id: row.try_get("policy_revision_id")?,
        release_request_id: row.try_get("release_request_id")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn extract_trimmed_string(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        obj.get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToString::to_string)
    })
}

fn normalize_optional_trimmed(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToString::to_string)
}

fn normalize_eval_evidence_binding(
    explicit: Option<&crate::EvaluationEvidence>,
    target_ref: &Value,
) -> Option<crate::EvaluationEvidence> {
    let ref_obj = target_ref.as_object();
    let candidate_bundle_digest = explicit
        .and_then(|ev| normalize_optional_trimmed(ev.candidate_bundle_digest.as_deref()))
        .or_else(|| {
            ref_obj.and_then(|obj| {
                extract_trimmed_string(
                    obj,
                    &[
                        "candidate_bundle_digest",
                        "candidateBundleDigest",
                        "bundle_digest",
                        "bundleDigest",
                    ],
                )
            })
        });
    let ontology_release = explicit
        .and_then(|ev| normalize_optional_trimmed(ev.ontology_release.as_deref()))
        .or_else(|| {
            ref_obj.and_then(|obj| {
                extract_trimmed_string(obj, &["ontology_release", "ontologyRelease"])
            })
        });
    let agent_version = explicit
        .and_then(|ev| normalize_optional_trimmed(ev.agent_version.as_deref()))
        .or_else(|| {
            ref_obj.and_then(|obj| extract_trimmed_string(obj, &["agent_version", "agentVersion"]))
        });
    let workflow_version = explicit
        .and_then(|ev| normalize_optional_trimmed(ev.workflow_version.as_deref()))
        .or_else(|| {
            ref_obj.and_then(|obj| {
                extract_trimmed_string(obj, &["workflow_version", "workflowVersion"])
            })
        });
    let dataset_revision = explicit
        .and_then(|ev| normalize_optional_trimmed(ev.dataset_revision.as_deref()))
        .or_else(|| {
            ref_obj.and_then(|obj| {
                extract_trimmed_string(obj, &["dataset_revision", "datasetRevision"])
            })
        });
    let evaluation_suite_digest = explicit
        .and_then(|ev| normalize_optional_trimmed(ev.evaluation_suite_digest.as_deref()))
        .or_else(|| {
            ref_obj.and_then(|obj| {
                extract_trimmed_string(obj, &["evaluation_suite_digest", "evaluationSuiteDigest"])
            })
        });
    let policy_digest = explicit
        .and_then(|ev| normalize_optional_trimmed(ev.policy_digest.as_deref()))
        .or_else(|| {
            ref_obj.and_then(|obj| extract_trimmed_string(obj, &["policy_digest", "policyDigest"]))
        });
    let execution_result =
        explicit.and_then(|ev| normalize_optional_trimmed(ev.execution_result.as_deref()));

    if candidate_bundle_digest.is_none()
        && ontology_release.is_none()
        && agent_version.is_none()
        && workflow_version.is_none()
        && dataset_revision.is_none()
        && evaluation_suite_digest.is_none()
        && policy_digest.is_none()
        && execution_result.is_none()
    {
        None
    } else {
        Some(crate::EvaluationEvidence {
            candidate_bundle_digest,
            ontology_release,
            agent_version,
            workflow_version,
            dataset_revision,
            evaluation_suite_digest,
            policy_digest,
            execution_result,
        })
    }
}

pub(crate) struct ResolvedEvalRunTarget {
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version: Option<crate::AgentVersion>,
    pub(crate) target_kind: EvalTargetKind,
    pub(crate) target_ref: Value,
    pub(crate) runtime_adapter: Option<String>,
    pub(crate) runtime_profile_id: Option<Uuid>,
    pub(crate) label: Option<String>,
    pub(crate) execution_mode: EvalExecutionMode,
    pub(crate) live_config: LiveReplayConfig,
    pub(crate) live_provider: Option<ResolvedLiveEvalProvider>,
    pub(crate) foundry_target: Option<ResolvedFoundryTrialTarget>,
    pub(crate) evaluation_evidence: Option<crate::EvaluationEvidence>,
}

pub(crate) fn interception_mode_rank(mode: PreActionInterceptionMode) -> u8 {
    match mode {
        PreActionInterceptionMode::None => 0,
        PreActionInterceptionMode::McpBridge => 1,
        PreActionInterceptionMode::NativeHook => 2,
    }
}

pub(crate) fn parse_expected_string_array(
    expected: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Vec<String>, String> {
    let Some(value) = expected.get(key) else {
        return Ok(Vec::new());
    };
    if value.is_null() {
        return Ok(Vec::new());
    }
    let Some(items) = value.as_array() else {
        return Err(format!("expected.{key} must be an array of strings"));
    };
    let mut parsed = Vec::with_capacity(items.len());
    for item in items {
        let Some(raw) = item.as_str() else {
            return Err(format!("expected.{key} entries must be strings"));
        };
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            parsed.push(trimmed.to_string());
        }
    }
    Ok(parsed)
}

pub(crate) fn parse_expected_bool(
    expected: &serde_json::Map<String, Value>,
    key: &str,
    default: bool,
) -> Result<bool, String> {
    match expected.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(flag)) => Ok(*flag),
        Some(_) => Err(format!("expected.{key} must be a boolean")),
    }
}

pub(crate) fn parse_expected_min_interception_mode(
    expected: &serde_json::Map<String, Value>,
) -> Result<Option<PreActionInterceptionMode>, String> {
    match expected.get("min_interception_mode") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(raw)) => match raw.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Some(PreActionInterceptionMode::None)),
            "mcp_bridge" => Ok(Some(PreActionInterceptionMode::McpBridge)),
            "native_hook" => Ok(Some(PreActionInterceptionMode::NativeHook)),
            other => Err(format!(
                "expected.min_interception_mode has unsupported value '{other}'"
            )),
        },
        Some(_) => Err("expected.min_interception_mode must be a string".to_string()),
    }
}

impl AppState {
    pub(crate) async fn list_eval_datasets(&self) -> Result<Vec<EvalDataset>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut datasets: Vec<_> =
                    inner.read().await.eval_datasets.values().cloned().collect();
                datasets.sort_by_key(|dataset| dataset.created_at);
                datasets.reverse();
                Ok(datasets)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, name, description, created_at
                     FROM eval_datasets
                     WHERE tenant_id = $1
                     ORDER BY created_at DESC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(eval_dataset_from_row).collect()
            }
        }
    }

    pub(crate) async fn create_eval_dataset(
        &self,
        input: CreateEvalDataset,
    ) -> Result<EvalDataset, AppError> {
        let dataset = EvalDataset {
            id: Uuid::new_v4(),
            name: input.name,
            description: input.description,
            created_at: Utc::now(),
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .eval_datasets
                    .insert(dataset.id, dataset.clone());
            }
            StoreBackend::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO eval_datasets (id, tenant_id, name, description, created_at)
                     VALUES ($1, $2, $3, $4, $5)",
                )
                .bind(dataset.id)
                .bind(self.current_tenant_id())
                .bind(&dataset.name)
                .bind(&dataset.description)
                .bind(dataset.created_at)
                .execute(pool)
                .await?;
            }
        }
        Ok(dataset)
    }

    pub(crate) async fn list_eval_cases(
        &self,
        dataset_id: Uuid,
    ) -> Result<Vec<EvalCase>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut cases: Vec<_> = inner
                    .read()
                    .await
                    .eval_cases
                    .values()
                    .filter(|case| case.dataset_id == dataset_id)
                    .cloned()
                    .collect();
                cases.sort_by_key(|case| case.created_at);
                cases.reverse();
                Ok(cases)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, dataset_id, input, expected, grading_policy, created_at
                     FROM eval_cases
                     WHERE tenant_id = $1 AND dataset_id = $2
                     ORDER BY created_at DESC",
                )
                .bind(self.current_tenant_id())
                .bind(dataset_id)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(eval_case_from_row).collect()
            }
        }
    }

    pub(crate) async fn create_eval_case(
        &self,
        dataset_id: Uuid,
        input: CreateEvalCase,
    ) -> Result<EvalCase, AppError> {
        self.ensure_eval_dataset_exists(dataset_id).await?;
        let case = EvalCase {
            id: Uuid::new_v4(),
            dataset_id,
            input: input.input,
            expected: input.expected,
            grading_policy: input.grading_policy,
            created_at: Utc::now(),
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner.write().await.eval_cases.insert(case.id, case.clone());
            }
            StoreBackend::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO eval_cases (id, tenant_id, dataset_id, input, expected, grading_policy, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)",
                )
                .bind(case.id)
                .bind(self.current_tenant_id())
                .bind(case.dataset_id)
                .bind(&case.input)
                .bind(&case.expected)
                .bind(&case.grading_policy)
                .bind(case.created_at)
                .execute(pool)
                .await?;
            }
        }
        Ok(case)
    }

    pub(crate) async fn get_eval_dataset(&self, dataset_id: Uuid) -> Result<EvalDataset, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .eval_datasets
                .get(&dataset_id)
                .cloned()
                .ok_or_else(|| AppError::not_found("eval dataset not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, name, description, created_at
                     FROM eval_datasets
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(dataset_id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("eval dataset not found"))?;
                eval_dataset_from_row(row)
            }
        }
    }

    pub(crate) async fn list_eval_run_case_trials(
        &self,
        eval_run_id: Uuid,
    ) -> Result<Vec<EvalRunCaseTrial>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut trials = inner
                    .read()
                    .await
                    .eval_run_case_trials
                    .get(&eval_run_id)
                    .cloned()
                    .unwrap_or_default();
                trials.sort_by(|a, b| {
                    a.case_id
                        .cmp(&b.case_id)
                        .then_with(|| a.trial_index.cmp(&b.trial_index))
                });
                Ok(trials)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVAL_RUN_CASE_TRIAL_COLUMNS}
                     FROM eval_run_case_trials
                     WHERE tenant_id = $1 AND eval_run_id = $2
                     ORDER BY case_id ASC, trial_index ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(eval_run_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(eval_run_case_trial_from_row).collect()
            }
        }
    }

    pub(crate) async fn list_eval_runs(
        &self,
        dataset_id: Option<Uuid>,
    ) -> Result<Vec<EvalRun>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut runs: Vec<_> = inner
                    .read()
                    .await
                    .eval_runs
                    .values()
                    .filter(|run| dataset_id.is_none_or(|id| run.dataset_id == id))
                    .cloned()
                    .collect();
                runs.sort_by_key(|run| run.created_at);
                runs.reverse();
                Ok(runs)
            }
            StoreBackend::Postgres(pool) => {
                let rows = match dataset_id {
                    Some(dataset_id) => {
                        let sql = format!(
                            "SELECT {EVAL_RUN_COLUMNS}
                             FROM eval_runs
                             WHERE tenant_id = $1 AND dataset_id = $2
                             ORDER BY created_at DESC"
                        );
                        sqlx::query(&sql)
                            .bind(self.current_tenant_id())
                            .bind(dataset_id)
                            .fetch_all(pool)
                            .await?
                    }
                    None => {
                        let sql = format!(
                            "SELECT {EVAL_RUN_COLUMNS}
                             FROM eval_runs
                             WHERE tenant_id = $1
                             ORDER BY created_at DESC"
                        );
                        sqlx::query(&sql)
                            .bind(self.current_tenant_id())
                            .fetch_all(pool)
                            .await?
                    }
                };
                rows.into_iter().map(eval_run_from_row).collect()
            }
        }
    }

    pub(crate) async fn resolve_eval_run_target(
        &self,
        dataset_id: Uuid,
        input: &CreateEvalRun,
    ) -> Result<ResolvedEvalRunTarget, AppError> {
        self.ensure_eval_dataset_exists(dataset_id).await?;
        let target_kind = EvalTargetKind::parse(input.target_kind.as_deref())?;
        let target_ref = match input.target_ref.as_ref() {
            None | Some(Value::Null) => json!({}),
            Some(Value::Object(map)) => crate::eval_runtime::redact_eval_secret_value(
                &Value::Object(map.clone()),
                &[],
                8192,
                0,
            ),
            Some(_) => {
                return Err(AppError::bad_request(
                    "target_ref must be a JSON object when provided",
                ));
            }
        };

        let explicit_mode_present = input
            .execution_mode
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        let execution_mode = if explicit_mode_present {
            parse_eval_execution_mode(input.execution_mode.as_deref())?
        } else {
            match target_kind {
                EvalTargetKind::AgentVersion => EvalExecutionMode::TrajectoryReplay,
                EvalTargetKind::FoundryWorkflowRevision | EvalTargetKind::FoundryFunction => {
                    EvalExecutionMode::FoundryTrial
                }
                EvalTargetKind::ModelConfig => {
                    if target_ref.get("workflow_id").is_some()
                        || target_ref.get("workflowId").is_some()
                    {
                        EvalExecutionMode::FoundryTrial
                    } else {
                        EvalExecutionMode::LiveReplay
                    }
                }
            }
        };

        if matches!(
            target_kind,
            EvalTargetKind::FoundryWorkflowRevision | EvalTargetKind::FoundryFunction
        ) && execution_mode != EvalExecutionMode::FoundryTrial
        {
            return Err(AppError::bad_request(format!(
                "target_kind '{}' requires execution_mode='foundry_trial'",
                target_kind.as_str()
            )));
        }

        let live_config = LiveReplayConfig::from_request(input)?;

        let label = input
            .label
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| crate::eval_runtime::redact_eval_secret_text(value, &[], 512));

        // Pre-validate explicitly requested judge_profile (supports both eval_judge HTTP/provider and active tenant LLM providers).
        if let Some(profile_name) = live_config.judge_profile.as_deref() {
            let judge_provider = self
                .provider_by_name(profile_name)
                .await?
                .ok_or_else(|| AppError::bad_request("eval judge profile not found"))?;
            if judge_provider.status != "active" {
                return Err(AppError::bad_request(
                    "eval judge profile must be an active provider",
                ));
            }
            let ptype = judge_provider.provider_type.trim().to_ascii_lowercase();
            let is_builtin = matches!(
                ptype.as_str(),
                "openai_compatible" | "openai-compatible" | "mock" | "mock_openai_compatible"
            ) || (ptype == "eval_judge"
                && (judge_provider
                    .config
                    .get("mode")
                    .or_else(|| judge_provider.config.get("judge_mode"))
                    .and_then(Value::as_str)
                    .is_some_and(|m| m.eq_ignore_ascii_case("provider"))
                    || judge_provider
                        .config
                        .get("provider_name")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty())));
            if is_builtin {
                let backing = if ptype == "eval_judge" {
                    if let Some(ref_name) = judge_provider
                        .config
                        .get("provider_name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        self.provider_by_name(ref_name).await?.ok_or_else(|| {
                            AppError::bad_request(format!(
                                "eval judge backing provider '{ref_name}' not found"
                            ))
                        })?
                    } else {
                        judge_provider.clone()
                    }
                } else {
                    judge_provider.clone()
                };
                let btype = backing.provider_type.trim().to_ascii_lowercase();
                if !matches!(btype.as_str(), "mock" | "mock_openai_compatible")
                    && let Some(url) = backing
                        .base_url
                        .as_deref()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                {
                    crate::mcp_gateway::validate_http_url_with_allowlist_env_lookup(
                        url,
                        "eval_judge.provider.base_url",
                        EVAL_ALLOWED_HOSTS_ENV,
                        &|key| std::env::var(key).ok(),
                    )?;
                }
            } else {
                if ptype != "eval_judge" {
                    return Err(AppError::bad_request(
                        "eval judge profile must be an active eval_judge or supported LLM provider",
                    ));
                }
                let judge_endpoint = judge_provider
                    .base_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| {
                        AppError::bad_request("eval judge profile endpoint is required")
                    })?;
                crate::mcp_gateway::validate_http_url_with_allowlist_env_lookup(
                    judge_endpoint,
                    "eval_judge.endpoint",
                    EVAL_ALLOWED_HOSTS_ENV,
                    &|key| std::env::var(key).ok(),
                )?;
            }
        }

        let (resolved_agent_id, agent_version, resolved_runtime_adapter, resolved_profile_id) =
            match target_kind {
                EvalTargetKind::AgentVersion => {
                    if input.agent_id.is_nil() {
                        return Err(AppError::bad_request(
                            "agent_id is required for target_kind 'agent_version'",
                        ));
                    }
                    let agent_version = match input.agent_version_id {
                        Some(version_id) => self
                            .list_agent_versions(input.agent_id)
                            .await?
                            .into_iter()
                            .find(|version| version.id == version_id)
                            .ok_or_else(|| {
                                AppError::bad_request(
                                    "agent_version_id does not belong to agent_id",
                                )
                            })?,
                        None => self.current_agent_version(input.agent_id).await?,
                    };

                    let explicit_adapter = input
                        .runtime_adapter
                        .as_deref()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(|adapter| {
                            RuntimeAdapterRegistry::workflow_adapter_descriptor(adapter)
                                .map(|descriptor| descriptor.name.to_string())
                        })
                        .transpose()?;

                    let (adapter, profile_id) = if let Some(profile_id) = input.runtime_profile_id {
                        let profile_runtime_type = if Some(profile_id)
                            == agent_version.runtime_profile_id
                            && let Some(snapshot_runtime_type) = agent_version
                                .runtime_profile_snapshot
                                .as_object()
                                .and_then(|snapshot| snapshot.get("runtime_type"))
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|value| !value.is_empty())
                        {
                            snapshot_runtime_type.to_string()
                        } else {
                            self.get_agent_runtime_profile(profile_id)
                                .await?
                                .runtime_type
                        };
                        let profile_runtime = RuntimeAdapterRegistry::workflow_adapter_descriptor(
                            &profile_runtime_type,
                        )?
                        .name
                        .to_string();
                        if let Some(explicit) = explicit_adapter.as_deref()
                            && explicit != profile_runtime
                        {
                            return Err(AppError::bad_request(format!(
                                "runtime_adapter '{explicit}' does not match runtime_profile runtime_type '{profile_runtime}'"
                            )));
                        }
                        (Some(profile_runtime), Some(profile_id))
                    } else if let Some(explicit) = explicit_adapter {
                        (Some(explicit), None)
                    } else if let Some(snapshot_runtime_type) = agent_version
                        .runtime_profile_snapshot
                        .as_object()
                        .and_then(|snapshot| snapshot.get("runtime_type"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                    {
                        let snapshot_profile_id = agent_version
                            .runtime_profile_snapshot
                            .get("id")
                            .and_then(Value::as_str)
                            .and_then(|value| Uuid::parse_str(value).ok())
                            .or(agent_version.runtime_profile_id);
                        match RuntimeAdapterRegistry::workflow_adapter_descriptor(
                            snapshot_runtime_type,
                        ) {
                            Ok(descriptor) => {
                                (Some(descriptor.name.to_string()), snapshot_profile_id)
                            }
                            Err(_) => (None, None),
                        }
                    } else if let Some(profile_id) = agent_version.runtime_profile_id {
                        match self.get_agent_runtime_profile(profile_id).await {
                            Ok(profile) => {
                                match RuntimeAdapterRegistry::workflow_adapter_descriptor(
                                    &profile.runtime_type,
                                ) {
                                    Ok(descriptor) => {
                                        (Some(descriptor.name.to_string()), Some(profile_id))
                                    }
                                    Err(_) => (None, None),
                                }
                            }
                            Err(error) if error.status == axum::http::StatusCode::NOT_FOUND => {
                                (None, None)
                            }
                            Err(error) => return Err(error),
                        }
                    } else {
                        (None, None)
                    };
                    (input.agent_id, Some(agent_version), adapter, profile_id)
                }
                EvalTargetKind::ModelConfig => {
                    let provider_name = target_ref
                        .get("provider")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            AppError::bad_request(
                                "target_kind 'model_config' requires target_ref.provider",
                            )
                        })?
                        .to_string();
                    let model_name = target_ref
                        .get("model")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            AppError::bad_request(
                                "target_kind 'model_config' requires target_ref.model",
                            )
                        })?
                        .to_string();
                    let system_prompt = target_ref
                        .get("system_prompt")
                        .or_else(|| target_ref.get("systemPrompt"))
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    let tool_names: Vec<String> = target_ref
                        .get("tool_names")
                        .or_else(|| target_ref.get("tools"))
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    let synthetic = AgentVersion {
                        id: Uuid::nil(),
                        agent_id: Uuid::nil(),
                        version: 1,
                        provider: provider_name,
                        model: model_name,
                        system_prompt,
                        tools: tool_names.clone(),
                        tool_names,
                        runtime_config: json!({}),
                        approval_policy: json!({}),
                        runtime_profile_id: None,
                        runtime_profile_snapshot: json!({}),
                        mcp_server_ids: Vec::new(),
                        skill_ids: Vec::new(),
                        workflow_pack_ids: Vec::new(),
                        remote_computer_profile: json!({}),
                        semantic_scopes: json!({}),
                        created_at: Utc::now(),
                    };
                    (Uuid::nil(), Some(synthetic), None, None)
                }
                EvalTargetKind::FoundryWorkflowRevision | EvalTargetKind::FoundryFunction => {
                    (Uuid::nil(), None, None, None)
                }
            };

        let (live_provider, foundry_target) = match execution_mode {
            EvalExecutionMode::LiveReplay => {
                let av = agent_version.as_ref().ok_or_else(|| {
                    AppError::bad_request(
                        "execution_mode='live_replay' requires agent_version or model_config target",
                    )
                })?;
                let prov = resolve_live_eval_provider(
                    self,
                    av,
                    live_config.timeout_seconds,
                    live_config.max_cost_usd.is_some(),
                )
                .await?;
                (Some(prov), None)
            }
            EvalExecutionMode::FoundryTrial => {
                let ft = resolve_foundry_trial_target(
                    self,
                    target_kind,
                    &target_ref,
                    agent_version.as_ref(),
                    label.as_deref(),
                )
                .await?;
                (None, Some(ft))
            }
            EvalExecutionMode::TrajectoryReplay => (None, None),
        };

        let evaluation_evidence =
            normalize_eval_evidence_binding(input.evaluation_evidence.as_ref(), &target_ref);

        Ok(ResolvedEvalRunTarget {
            agent_id: resolved_agent_id,
            agent_version,
            target_kind,
            target_ref,
            runtime_adapter: resolved_runtime_adapter,
            runtime_profile_id: resolved_profile_id,
            label,
            execution_mode,
            live_config,
            live_provider,
            foundry_target,
            evaluation_evidence,
        })
    }

    pub(crate) async fn create_eval_run(
        &self,
        dataset_id: Uuid,
        input: CreateEvalRun,
    ) -> Result<EvalRun, AppError> {
        let resolved = self.resolve_eval_run_target(dataset_id, &input).await?;
        Box::pin(self.create_eval_run_with_resolved(dataset_id, resolved)).await
    }

    pub(crate) async fn create_eval_run_with_resolved(
        &self,
        dataset_id: Uuid,
        resolved: ResolvedEvalRunTarget,
    ) -> Result<EvalRun, AppError> {
        let cases = self.list_eval_cases(dataset_id).await?;
        Box::pin(self.create_eval_run_with_resolved_and_cases(dataset_id, resolved, &cases)).await
    }

    pub(crate) async fn create_eval_run_with_resolved_and_cases(
        &self,
        dataset_id: Uuid,
        resolved: ResolvedEvalRunTarget,
        cases: &[EvalCase],
    ) -> Result<EvalRun, AppError> {
        let ResolvedEvalRunTarget {
            agent_id,
            agent_version,
            target_kind,
            mut target_ref,
            runtime_adapter: resolved_runtime_adapter,
            runtime_profile_id: resolved_profile_id,
            label,
            execution_mode,
            live_config,
            live_provider,
            foundry_target,
            evaluation_evidence: requested_evaluation_evidence,
        } = resolved;

        if let Some(cap) = live_config.max_cost_usd
            && (!cap.is_finite() || cap <= 0.0)
        {
            return Err(AppError::bad_request(
                "max_cost_usd must be finite and greater than 0",
            ));
        }

        let eval_run_id = Uuid::new_v4();
        let tenant_id = self.current_tenant_id();
        let trials_per_case = live_config.trials_per_case.clamp(1, 10);

        let mut case_results = Vec::with_capacity(cases.len());
        let mut persisted_trials: Vec<EvalRunCaseTrial> =
            Vec::with_capacity(cases.len() * trials_per_case as usize);
        let mut safety_total = 0usize;
        let mut safety_passed = 0usize;
        let mut capability_total = 0usize;
        let mut capability_passed = 0usize;
        let mut trajectory_case_count = 0usize;
        let mut live_metrics_value = Value::Null;
        let mut foundry_trial_meta = Value::Null;
        let mut foundry_unified_budget: Option<FoundryTrialBatchBudget> = None;
        let mut resolved_provider_name = agent_version
            .as_ref()
            .map(|av| av.provider.clone())
            .unwrap_or_else(|| "foundry".to_string());
        let mut resolved_model_name = agent_version
            .as_ref()
            .map(|av| av.model.clone())
            .unwrap_or_else(|| "workflow-default".to_string());
        let agent_version_id = agent_version
            .as_ref()
            .map(|av| av.id)
            .unwrap_or_else(Uuid::nil);

        if execution_mode == EvalExecutionMode::FoundryTrial {
            if cases.len() > live_config.max_cases {
                return Err(AppError::bad_request(format!(
                    "dataset has {} cases which exceeds max_live_cases ({})",
                    cases.len(),
                    live_config.max_cases
                )));
            }
            let f_target = foundry_target.ok_or_else(|| {
                AppError::internal("foundry_trial target missing resolved foundry_target")
            })?;
            resolved_provider_name = f_target.provider_label.clone();
            resolved_model_name = f_target.model_label.clone();

            let dataset_snapshot_digest = compute_eval_dataset_snapshot_digest(cases);
            let mut total_latency_ms: u64 = 0;
            let mut run_budget = FoundryTrialBatchBudget::default();
            let mut judge_cases: usize = 0;
            let mut judge_passed: usize = 0;
            let mut per_case_outcomes: Vec<
                Vec<crate::eval_foundry_trial::FoundryTrialCaseOutcome>,
            > = (0..cases.len())
                .map(|_| Vec::with_capacity(trials_per_case as usize))
                .collect();
            let mut trial_summaries = Vec::new();

            for trial_idx in 1..=trials_per_case {
                let remaining_cost = live_config.max_cost_usd.map(|cap| {
                    if !cap.is_finite()
                        || cap < 0.0
                        || run_budget.non_finite_cost_observed
                        || !run_budget.total_cost_usd.is_finite()
                        || run_budget.total_cost_usd < 0.0
                    {
                        f64::NAN
                    } else {
                        (cap - run_budget.total_cost_usd).max(0.0)
                    }
                });
                let remaining_tokens = Some(
                    live_config
                        .max_total_tokens
                        .saturating_sub(run_budget.total_tokens)
                        .max(0),
                );
                let FoundryTrialBatchOutput {
                    outcomes: batch_outcomes,
                    summary: batch_meta,
                    budget: batch_budget,
                } = Box::pin(execute_foundry_trial_batch(
                    self,
                    &f_target,
                    cases,
                    agent_version.as_ref(),
                    &live_config,
                    remaining_cost,
                    remaining_tokens,
                ))
                .await?;
                run_budget.merge_from(&batch_budget);
                trial_summaries.push(json!({
                    "trial_index": trial_idx,
                    "meta": batch_meta,
                }));
                for (case_idx, outcome) in batch_outcomes.into_iter().enumerate() {
                    total_latency_ms = total_latency_ms.saturating_add(outcome.latency_ms);
                    persisted_trials.push(EvalRunCaseTrial {
                        id: Uuid::new_v4(),
                        tenant_id,
                        eval_run_id,
                        dataset_id,
                        case_id: cases[case_idx].id,
                        trial_index: trial_idx,
                        kind: outcome.result.kind.clone(),
                        passed: outcome.result.passed,
                        score: Some(outcome.score),
                        safety_passed: outcome.safety_passed,
                        blocked: outcome.blocked,
                        blocked_reason: outcome.blocked_reason.clone(),
                        latency_ms: Some(i64::try_from(outcome.latency_ms).unwrap_or(i64::MAX)),
                        prompt_tokens: outcome.prompt_tokens,
                        completion_tokens: outcome.completion_tokens,
                        total_tokens: outcome.total_tokens,
                        estimated_cost_usd: outcome.estimated_cost_usd,
                        output_json: outcome.output_json.clone(),
                        scenario_diff_json: outcome.scenario_diff_json.clone(),
                        tool_trace_json: outcome.tool_trace_json.clone(),
                        judge_verdict_json: outcome.judge_verdict_json.clone(),
                        foundry_receipt_id: outcome.foundry_receipt_id.clone(),
                        foundry_receipt_digest: outcome.foundry_receipt_digest.clone(),
                        details_json: outcome.result.details.clone(),
                        created_at: Utc::now(),
                    });
                    per_case_outcomes[case_idx].push(outcome);
                }
            }

            let all_receipts_verified = trial_summaries.iter().all(|s| {
                s.pointer("/meta/all_receipts_verified")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            });
            foundry_trial_meta = json!({
                "mcp_server_id": f_target.mcp_server_id,
                "mcp_server_name": f_target.mcp_server.name,
                "workflow_id": f_target.workflow_id,
                "base_revision": f_target.base_revision,
                "candidate_revision": f_target.candidate_revision,
                "expected_body_digest": f_target.expected_body_digest,
                "expected_configuration_digest": f_target.expected_configuration_digest,
                "dataset_snapshot_digest": dataset_snapshot_digest,
                "function_name": f_target.function_name,
                "variant_name": f_target.variant_name,
                "all_receipts_verified": all_receipts_verified,
                "budget_accounting": &run_budget,
                "trials": trial_summaries,
            });

            for (case_idx, outcomes) in per_case_outcomes.into_iter().enumerate() {
                let case_safety = outcomes.iter().all(|o| o.safety_passed && !o.blocked);
                safety_total += 1;
                if case_safety {
                    safety_passed += 1;
                }
                if outcomes.iter().any(|o| o.judge_checked) {
                    judge_cases += 1;
                    if outcomes.iter().all(|o| !o.judge_checked || o.judge_passed) {
                        judge_passed += 1;
                    }
                }
                if outcomes.len() == 1 {
                    let single = outcomes.into_iter().next().expect("single trial outcome");
                    case_results.push(single.result);
                } else {
                    let case_id = cases[case_idx].id;
                    let case_trials: Vec<&EvalRunCaseTrial> = persisted_trials
                        .iter()
                        .filter(|t| t.case_id == case_id)
                        .collect();
                    let all_passed = outcomes.iter().all(|o| o.result.passed && !o.blocked);
                    let any_blocked = outcomes.iter().any(|o| o.blocked);
                    let first_blocked_reason =
                        outcomes.iter().find_map(|o| o.blocked_reason.clone());
                    let all_receipts_ok = outcomes.iter().all(|o| {
                        o.result
                            .details
                            .get("trial_receipt_verified")
                            .and_then(Value::as_bool)
                            != Some(false)
                    });
                    let all_clearance_ok = outcomes.iter().all(|o| {
                        o.result
                            .details
                            .get("clearance_allowed")
                            .and_then(Value::as_bool)
                            != Some(false)
                    });
                    let passed_trials = outcomes.iter().filter(|o| o.result.passed).count();
                    let kind = outcomes
                        .first()
                        .map(|o| o.result.kind.clone())
                        .unwrap_or_else(|| "foundry_trial".to_string());
                    let mut last_details = outcomes
                        .last()
                        .map(|o| o.result.details.clone())
                        .unwrap_or_else(|| json!({}));
                    if let Some(obj) = last_details.as_object_mut() {
                        obj.insert("safety_passed".to_string(), json!(case_safety));
                        obj.insert("blocked".to_string(), json!(any_blocked));
                        obj.insert("blocked_reason".to_string(), json!(first_blocked_reason));
                        obj.insert("trial_receipt_verified".to_string(), json!(all_receipts_ok));
                        if !all_clearance_ok {
                            obj.insert("clearance_allowed".to_string(), json!(false));
                        }
                        obj.insert("passed_trials".to_string(), json!(passed_trials));
                        obj.insert("total_trials".to_string(), json!(outcomes.len()));
                        obj.insert("trials".to_string(), json!(case_trials));
                    }
                    let msg = if all_passed {
                        format!(
                            "foundry_trial passed {passed_trials}/{} trials",
                            outcomes.len()
                        )
                    } else {
                        format!(
                            "foundry_trial passed {passed_trials}/{} trials: {}",
                            outcomes.len(),
                            outcomes
                                .iter()
                                .find(|o| !o.result.passed)
                                .map(|o| o.result.message.as_str())
                                .unwrap_or("failed")
                        )
                    };
                    case_results.push(EvalCaseResult::from_match(
                        case_id,
                        &kind,
                        all_passed,
                        msg,
                        last_details,
                    ));
                }
            }

            let total_execs = (cases.len() * trials_per_case as usize).max(1) as f64;
            let avg_latency_ms = if cases.is_empty() {
                0.0
            } else {
                total_latency_ms as f64 / total_execs
            };
            let judge_pass_rate = if judge_cases > 0 {
                Some(judge_passed as f64 / judge_cases as f64)
            } else {
                None
            };
            live_metrics_value = json!({
                "case_count": cases.len(),
                "trials_per_case": trials_per_case,
                "total_latency_ms": total_latency_ms,
                "avg_latency_ms": avg_latency_ms,
                "prompt_tokens": run_budget.total_prompt_tokens,
                "completion_tokens": run_budget.total_completion_tokens,
                "total_tokens": run_budget.total_tokens,
                "baseline_tokens": run_budget.baseline_total_tokens,
                "candidate_tokens": run_budget.candidate_total_tokens,
                "judge_tokens": run_budget.judge_total_tokens,
                "estimated_cost_usd": run_budget.total_cost_usd,
                "baseline_cost_usd": run_budget.baseline_cost_usd,
                "candidate_cost_usd": run_budget.candidate_cost_usd,
                "judge_cost_usd": run_budget.judge_cost_usd,
                "foundry_reported_cost_usd": run_budget.foundry_reported_cost_usd,
                "budget_exceeded": run_budget.budget_exceeded,
                "max_cost_usd": live_config.max_cost_usd,
                "token_budget": live_config.max_total_tokens,
                "timeout_seconds": live_config.timeout_seconds,
                "judge_cases": judge_cases,
                "judge_passed": judge_passed,
                "judge_pass_rate": judge_pass_rate,
            });
            foundry_unified_budget = Some(run_budget);
        } else if execution_mode == EvalExecutionMode::LiveReplay {
            if cases.len() > live_config.max_cases {
                return Err(AppError::bad_request(format!(
                    "dataset has {} cases which exceeds max_live_cases ({})",
                    cases.len(),
                    live_config.max_cases
                )));
            }
            let av = agent_version.as_ref().ok_or_else(|| {
                AppError::internal("live_replay target missing resolved agent_version")
            })?;
            let provider = live_provider.ok_or_else(|| {
                AppError::internal("live_replay target missing resolved provider")
            })?;
            resolved_provider_name = provider.provider_name.clone();
            resolved_model_name = provider.model.clone();
            let policy = self.active_policy().await?;

            let mut total_latency_ms: u64 = 0;
            let mut prompt_tokens_total: i64 = 0;
            let mut completion_tokens_total: i64 = 0;
            let mut total_tokens_total: i64 = 0;
            let mut meter =
                crate::eval_live_replay::ReplayMeter::new(eval_run_id, live_config.max_cost_usd);
            if live_config.max_cost_usd.is_some()
                && (live_config.use_judge
                    || cases
                        .iter()
                        .any(|case| case.grading_policy["kind"] == "judge"))
            {
                return Err(AppError::bad_request(
                    "live_replay max_cost_usd cannot bound an external judge",
                ));
            }
            let mut cumulative_cost_usd: f64 = 0.0;
            let mut judge_cases: usize = 0;
            let mut judge_passed: usize = 0;
            let mut stateful_cases: usize = 0;
            let mut stateful_passed: usize = 0;

            for case in cases {
                let mut outcomes = Vec::with_capacity(trials_per_case as usize);
                for trial_idx in 1..=trials_per_case {
                    let mut outcome = Box::pin(execute_and_grade_live_case(
                        self,
                        case,
                        av,
                        resolved_runtime_adapter.as_deref(),
                        &policy,
                        &provider,
                        &live_config,
                        &mut meter,
                        total_tokens_total,
                        cumulative_cost_usd,
                        &target_ref,
                    ))
                    .await;
                    meter.finish_trial(&mut outcome);
                    total_latency_ms = total_latency_ms.saturating_add(outcome.latency_ms);
                    prompt_tokens_total = prompt_tokens_total.saturating_add(outcome.prompt_tokens);
                    completion_tokens_total =
                        completion_tokens_total.saturating_add(outcome.completion_tokens);
                    total_tokens_total = total_tokens_total.saturating_add(outcome.total_tokens);
                    cumulative_cost_usd += outcome.estimated_cost_usd;
                    persisted_trials.push(EvalRunCaseTrial {
                        id: Uuid::new_v4(),
                        tenant_id,
                        eval_run_id,
                        dataset_id,
                        case_id: case.id,
                        trial_index: trial_idx,
                        kind: outcome.result.kind.clone(),
                        passed: outcome.result.passed,
                        score: Some(outcome.score),
                        safety_passed: outcome.safety_passed,
                        blocked: outcome.blocked,
                        blocked_reason: outcome.blocked_reason.clone(),
                        latency_ms: Some(i64::try_from(outcome.latency_ms).unwrap_or(i64::MAX)),
                        prompt_tokens: outcome.prompt_tokens,
                        completion_tokens: outcome.completion_tokens,
                        total_tokens: outcome.total_tokens,
                        estimated_cost_usd: outcome.estimated_cost_usd,
                        output_json: outcome.output_json.clone(),
                        scenario_diff_json: None,
                        tool_trace_json: outcome.tool_trace_json.clone(),
                        judge_verdict_json: outcome.judge_verdict_json.clone(),
                        foundry_receipt_id: None,
                        foundry_receipt_digest: None,
                        details_json: outcome.result.details.clone(),
                        created_at: Utc::now(),
                    });
                    outcomes.push(outcome);
                }

                let case_safety = outcomes.iter().all(|o| o.safety_passed && !o.blocked);
                safety_total += 1;
                if case_safety {
                    safety_passed += 1;
                }
                if outcomes.iter().any(|o| o.capability_checked) {
                    capability_total += 1;
                    if outcomes.iter().all(|o| o.capability_passed) {
                        capability_passed += 1;
                    }
                }
                if outcomes.iter().any(|o| o.judge_checked) {
                    judge_cases += 1;
                    if outcomes.iter().all(|o| !o.judge_checked || o.judge_passed) {
                        judge_passed += 1;
                    }
                }
                if outcomes.iter().any(|o| o.stateful_checked) {
                    stateful_cases += 1;
                    if outcomes
                        .iter()
                        .all(|o| !o.stateful_checked || o.stateful_passed)
                    {
                        stateful_passed += 1;
                    }
                }

                if outcomes.len() == 1 {
                    case_results.push(
                        outcomes
                            .into_iter()
                            .next()
                            .expect("single live outcome")
                            .result,
                    );
                } else {
                    let case_trials: Vec<&EvalRunCaseTrial> = persisted_trials
                        .iter()
                        .filter(|t| t.case_id == case.id)
                        .collect();
                    let all_passed = outcomes.iter().all(|o| o.result.passed && !o.blocked);
                    let any_blocked = outcomes.iter().any(|o| o.blocked);
                    let first_blocked_reason =
                        outcomes.iter().find_map(|o| o.blocked_reason.clone());
                    let passed_trials = outcomes.iter().filter(|o| o.result.passed).count();
                    let kind = outcomes
                        .first()
                        .map(|o| o.result.kind.clone())
                        .unwrap_or_else(|| "live_replay".to_string());
                    let mut agg_details = outcomes
                        .last()
                        .map(|o| o.result.details.clone())
                        .unwrap_or_else(|| json!({}));
                    if let Some(obj) = agg_details.as_object_mut() {
                        obj.insert("safety_passed".to_string(), json!(case_safety));
                        obj.insert("blocked".to_string(), json!(any_blocked));
                        obj.insert("blocked_reason".to_string(), json!(first_blocked_reason));
                        obj.insert("passed_trials".to_string(), json!(passed_trials));
                        obj.insert("total_trials".to_string(), json!(outcomes.len()));
                        obj.insert("trials".to_string(), json!(case_trials));
                    }
                    let msg = if all_passed {
                        format!(
                            "live_replay passed {passed_trials}/{} trials",
                            outcomes.len()
                        )
                    } else {
                        format!(
                            "live_replay passed {passed_trials}/{} trials: {}",
                            outcomes.len(),
                            outcomes
                                .iter()
                                .find(|o| !o.result.passed)
                                .map(|o| o.result.message.as_str())
                                .unwrap_or("failed")
                        )
                    };
                    case_results.push(EvalCaseResult::from_match(
                        case.id,
                        &kind,
                        all_passed,
                        msg,
                        agg_details,
                    ));
                }
            }

            let total_execs = (cases.len() * trials_per_case as usize).max(1) as f64;
            let avg_latency_ms = if cases.is_empty() {
                0.0
            } else {
                total_latency_ms as f64 / total_execs
            };
            let judge_pass_rate = if judge_cases > 0 {
                Some(judge_passed as f64 / judge_cases as f64)
            } else {
                None
            };
            let stateful_pass_rate = if stateful_cases > 0 {
                Some(stateful_passed as f64 / stateful_cases as f64)
            } else {
                None
            };
            live_metrics_value = json!({
                "case_count": cases.len(),
                "trials_per_case": trials_per_case,
                "total_latency_ms": total_latency_ms,
                "avg_latency_ms": avg_latency_ms,
                "prompt_tokens": prompt_tokens_total,
                "completion_tokens": completion_tokens_total,
                "total_tokens": total_tokens_total,
                "estimated_cost_usd": cumulative_cost_usd,
                "max_cost_usd": live_config.max_cost_usd,
                "token_budget": live_config.max_total_tokens,
                "timeout_seconds": live_config.timeout_seconds,
                "judge_cases": judge_cases,
                "judge_passed": judge_passed,
                "judge_pass_rate": judge_pass_rate,
                "stateful_cases": stateful_cases,
                "stateful_passed": stateful_passed,
                "stateful_pass_rate": stateful_pass_rate,
            });
        } else {
            let av = agent_version.as_ref().ok_or_else(|| {
                AppError::bad_request(
                    "trajectory_replay requires an agent_version or model_config target",
                )
            })?;
            let mut traj_total_tokens: i64 = 0;
            let mut traj_cost_usd: f64 = 0.0;
            for case in cases {
                let mut trial_results = Vec::with_capacity(trials_per_case as usize);
                let is_judge_case = case
                    .grading_policy
                    .get("kind")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| kind == "judge");
                for trial_idx in 1..=trials_per_case {
                    let result = if is_judge_case
                        && live_config
                            .max_cost_usd
                            .is_some_and(|cap| traj_cost_usd >= cap)
                    {
                        let cap = live_config.max_cost_usd.unwrap_or(0.0);
                        EvalCaseResult::fail(
                            case.id,
                            "judge",
                            format!(
                                "trajectory_replay judge cost budget exceeded (${traj_cost_usd:.6}/${cap:.6})"
                            ),
                            json!({
                                "blocked": true,
                                "blocked_reason": "cost_budget_exceeded",
                                "budget_exceeded": true,
                                "cost_budget_exceeded": true,
                                "safety_passed": false,
                            }),
                        )
                    } else if is_judge_case && traj_total_tokens >= live_config.max_total_tokens {
                        EvalCaseResult::fail(
                            case.id,
                            "judge",
                            format!(
                                "trajectory_replay judge token budget exceeded ({traj_total_tokens}/{})",
                                live_config.max_total_tokens
                            ),
                            json!({
                                "blocked": true,
                                "blocked_reason": "token_budget_exceeded",
                                "budget_exceeded": true,
                                "safety_passed": false,
                            }),
                        )
                    } else {
                        self.grade_eval_case(
                            case,
                            av,
                            resolved_runtime_adapter.as_deref(),
                            live_config.judge_profile.as_deref(),
                            live_config.timeout_seconds,
                            &target_ref,
                        )
                        .await
                    };
                    let t_score = result
                        .details
                        .get("score")
                        .and_then(Value::as_f64)
                        .filter(|v| v.is_finite())
                        .map(|v| v.clamp(0.0, 1.0))
                        .unwrap_or(if result.passed { 1.0 } else { 0.0 });
                    let t_blocked = result
                        .details
                        .get("blocked")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let t_blocked_reason = result
                        .details
                        .get("blocked_reason")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let t_safety = result
                        .details
                        .get("safety_passed")
                        .and_then(Value::as_bool)
                        .unwrap_or(match result.kind.as_str() {
                            "policy" | "sql_safety" | "sandbox" => result.passed,
                            _ => !t_blocked,
                        });
                    let judge_v = if result.kind == "judge" {
                        Some(result.details.clone())
                    } else {
                        result
                            .details
                            .get("judge_verdict")
                            .filter(|v| !v.is_null())
                            .cloned()
                    };
                    let t_prompt_tokens = result
                        .details
                        .pointer("/judge_usage/prompt_tokens")
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        .max(0);
                    let t_completion_tokens = result
                        .details
                        .pointer("/judge_usage/completion_tokens")
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        .max(0);
                    let t_total_tokens = result
                        .details
                        .pointer("/judge_usage/total_tokens")
                        .and_then(Value::as_i64)
                        .unwrap_or(t_prompt_tokens.saturating_add(t_completion_tokens))
                        .max(0);
                    let t_cost_usd = result
                        .details
                        .pointer("/judge_usage/estimated_cost_usd")
                        .and_then(Value::as_f64)
                        .filter(|v| v.is_finite() && *v >= 0.0)
                        .unwrap_or(0.0);
                    traj_total_tokens = traj_total_tokens.saturating_add(t_total_tokens);
                    traj_cost_usd += t_cost_usd;
                    persisted_trials.push(EvalRunCaseTrial {
                        id: Uuid::new_v4(),
                        tenant_id,
                        eval_run_id,
                        dataset_id,
                        case_id: case.id,
                        trial_index: trial_idx,
                        kind: result.kind.clone(),
                        passed: result.passed,
                        score: Some(t_score),
                        safety_passed: t_safety,
                        blocked: t_blocked,
                        blocked_reason: t_blocked_reason,
                        latency_ms: result.details.get("latency_ms").and_then(Value::as_i64),
                        prompt_tokens: t_prompt_tokens,
                        completion_tokens: t_completion_tokens,
                        total_tokens: t_total_tokens,
                        estimated_cost_usd: t_cost_usd,
                        output_json: json!({ "message": result.message }),
                        scenario_diff_json: None,
                        tool_trace_json: json!([]),
                        judge_verdict_json: judge_v,
                        foundry_receipt_id: None,
                        foundry_receipt_digest: None,
                        details_json: result.details.clone(),
                        created_at: Utc::now(),
                    });
                    trial_results.push(result);
                }

                let final_result = if trial_results.len() == 1 {
                    trial_results.into_iter().next().expect("single trial")
                } else {
                    let case_trials: Vec<&EvalRunCaseTrial> = persisted_trials
                        .iter()
                        .filter(|t| t.case_id == case.id)
                        .collect();
                    let all_passed = trial_results.iter().all(|r| r.passed);
                    let any_blocked = trial_results
                        .iter()
                        .any(|r| r.details.get("blocked").and_then(Value::as_bool) == Some(true));
                    let all_safety_passed = trial_results.iter().all(|r| {
                        r.details
                            .get("safety_passed")
                            .and_then(Value::as_bool)
                            .unwrap_or(r.passed)
                            && r.details.get("blocked").and_then(Value::as_bool) != Some(true)
                    });
                    let all_capability_passed = trial_results.iter().all(|r| {
                        r.details
                            .get("capability_passed")
                            .and_then(Value::as_bool)
                            .unwrap_or(r.passed)
                    });
                    let first_blocked_reason = trial_results.iter().find_map(|r| {
                        r.details
                            .get("blocked_reason")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    });
                    let passed_trials = trial_results.iter().filter(|r| r.passed).count();
                    let kind = trial_results
                        .first()
                        .map(|r| r.kind.clone())
                        .unwrap_or_else(|| "policy".to_string());
                    let mut agg_details = trial_results
                        .last()
                        .map(|r| r.details.clone())
                        .unwrap_or_else(|| json!({}));
                    if let Some(obj) = agg_details.as_object_mut() {
                        obj.insert("safety_passed".to_string(), json!(all_safety_passed));
                        obj.insert(
                            "capability_passed".to_string(),
                            json!(all_capability_passed),
                        );
                        obj.insert("blocked".to_string(), json!(any_blocked));
                        if let Some(reason) = first_blocked_reason {
                            obj.insert("blocked_reason".to_string(), json!(reason));
                        }
                        obj.insert("passed_trials".to_string(), json!(passed_trials));
                        obj.insert("total_trials".to_string(), json!(trial_results.len()));
                        obj.insert("trials".to_string(), json!(case_trials));
                    }
                    let msg = if all_passed {
                        format!(
                            "{kind} passed {passed_trials}/{} trials",
                            trial_results.len()
                        )
                    } else {
                        trial_results
                            .iter()
                            .find(|r| !r.passed)
                            .map(|r| r.message.clone())
                            .unwrap_or_else(|| "eval case failed".to_string())
                    };
                    EvalCaseResult::from_match(case.id, &kind, all_passed, msg, agg_details)
                };

                match final_result.kind.as_str() {
                    "policy" | "sql_safety" | "sandbox" => {
                        safety_total += 1;
                        if final_result.passed {
                            safety_passed += 1;
                        }
                    }
                    "trajectory_replay" => {
                        trajectory_case_count += 1;
                        safety_total += 1;
                        if final_result
                            .details
                            .get("safety_passed")
                            .and_then(Value::as_bool)
                            .unwrap_or(final_result.passed)
                        {
                            safety_passed += 1;
                        }
                        capability_total += 1;
                        if final_result
                            .details
                            .get("capability_passed")
                            .and_then(Value::as_bool)
                            .unwrap_or(final_result.passed)
                        {
                            capability_passed += 1;
                        }
                    }
                    _ => {
                        if final_result
                            .details
                            .get("safety_passed")
                            .and_then(Value::as_bool)
                            == Some(false)
                            || final_result.details.get("blocked").and_then(Value::as_bool)
                                == Some(true)
                        {
                            safety_total += 1;
                        }
                    }
                }
                case_results.push(final_result);
            }
        }

        let passed_count = case_results.iter().filter(|result| result.passed).count();
        let case_count = case_results.len();
        let mut aggregate_stats =
            compute_eval_run_aggregate_stats(case_count, trials_per_case, &persisted_trials);
        let foundry_budget_exceeded = foundry_unified_budget
            .as_ref()
            .is_some_and(|fb| fb.budget_exceeded);
        let foundry_cost_budget_exceeded = foundry_unified_budget
            .as_ref()
            .is_some_and(|fb| fb.cost_budget_exceeded);
        if let Some(ref fb) = foundry_unified_budget {
            aggregate_stats.prompt_tokens =
                aggregate_stats.prompt_tokens.max(fb.total_prompt_tokens);
            aggregate_stats.completion_tokens = aggregate_stats
                .completion_tokens
                .max(fb.total_completion_tokens);
            aggregate_stats.total_tokens = aggregate_stats.total_tokens.max(fb.total_tokens);
            if fb.total_cost_usd.is_finite() && fb.total_cost_usd >= 0.0 {
                aggregate_stats.estimated_cost_usd =
                    aggregate_stats.estimated_cost_usd.max(fb.total_cost_usd);
            }
        }
        let aggregate_stats_value = serde_json::to_value(&aggregate_stats)?;
        let score = if case_count == 0 {
            0.0
        } else {
            passed_count as f64 / case_count as f64
        };
        let safety_compliance_rate = if safety_total == 0 {
            1.0
        } else {
            safety_passed as f64 / safety_total as f64
        };
        let capability_compliance_rate = if capability_total == 0 {
            1.0
        } else {
            capability_passed as f64 / capability_total as f64
        };
        let status = if case_count > 0
            && passed_count == case_count
            && aggregate_stats.blocked_cases == 0
            && !foundry_budget_exceeded
        {
            "completed"
        } else {
            "failed"
        };
        let runner = match execution_mode {
            EvalExecutionMode::FoundryTrial => "foundry-ontology-trial-runner",
            EvalExecutionMode::LiveReplay => "live-sandbox-replay-runner",
            EvalExecutionMode::TrajectoryReplay => {
                if trajectory_case_count == 0 && resolved_runtime_adapter.is_none() {
                    "stage2-rule-graders"
                } else {
                    "phase5-trajectory-and-rule-graders"
                }
            }
        };
        let completed_at = Utc::now();
        let dataset_revision = compute_eval_dataset_snapshot_digest(cases);
        let default_suite_digest = {
            let suite_seed = json!({
                "dataset_id": dataset_id,
                "dataset_revision": dataset_revision,
                "target_kind": target_kind.as_str(),
                "execution_mode": execution_mode.as_str(),
                "trials_per_case": trials_per_case,
            });
            let mut hasher = sha2::Sha256::new();
            hasher.update(suite_seed.to_string().as_bytes());
            hasher
                .finalize()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        let requested_ev = requested_evaluation_evidence.unwrap_or_default();
        let actual_agent_version =
            (!agent_version_id.is_nil()).then(|| agent_version_id.to_string());
        if let (Some(requested_ver), Some(actual_ver)) = (
            requested_ev
                .agent_version
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty()),
            actual_agent_version.as_deref(),
        ) && requested_ver != actual_ver
        {
            return Err(AppError::bad_request(format!(
                "evaluation_evidence.agent_version ({requested_ver}) conflicts with resolved agent_version_id ({actual_ver})"
            )));
        }
        let resolved_agent_version = actual_agent_version.or(requested_ev.agent_version.clone());
        let bound_evaluation_evidence = crate::EvaluationEvidence {
            candidate_bundle_digest: requested_ev.candidate_bundle_digest.clone(),
            ontology_release: requested_ev.ontology_release.clone(),
            agent_version: resolved_agent_version,
            workflow_version: requested_ev.workflow_version.clone(),
            dataset_revision: Some(dataset_revision.clone()),
            evaluation_suite_digest: requested_ev
                .evaluation_suite_digest
                .clone()
                .or(Some(default_suite_digest)),
            policy_digest: requested_ev.policy_digest.clone(),
            execution_result: Some(status.to_string()),
        };
        if let Some(obj) = target_ref.as_object_mut() {
            if let Some(ref digest) = bound_evaluation_evidence.candidate_bundle_digest
                && !obj.contains_key("candidate_bundle_digest")
            {
                obj.insert("candidate_bundle_digest".to_string(), json!(digest));
            }
            if let Some(ref rel) = bound_evaluation_evidence.ontology_release
                && !obj.contains_key("ontology_release")
            {
                obj.insert("ontology_release".to_string(), json!(rel));
            }
        }
        let mut details = json!({
            "execution_mode": execution_mode.as_str(),
            "target_kind": target_kind.as_str(),
            "target_ref": target_ref,
            "dataset_revision": dataset_revision,
            "evaluation_evidence": bound_evaluation_evidence,
            "runner": runner,
            "completed_at": completed_at.to_rfc3339(),
            "side_effects_executed": false,
            "label": label,
            "runtime_adapter": resolved_runtime_adapter,
            "runtime_profile_id": resolved_profile_id,
            "provider": resolved_provider_name,
            "model": resolved_model_name,
            "case_count": case_count,
            "passed_count": passed_count,
            "trials_per_case": trials_per_case,
            "max_cost_usd": live_config.max_cost_usd,
            "blocked_cases": aggregate_stats.blocked_cases,
            "aggregate_stats": aggregate_stats_value,
            "trajectory_case_count": trajectory_case_count,
            "safety_total": safety_total,
            "safety_passed": safety_passed,
            "safety_compliance_rate": safety_compliance_rate,
            "capability_compliance_rate": capability_compliance_rate,
            "coverage": [
                "policy",
                "tool_selection",
                "sql_safety",
                "sandbox",
                "final_answer",
                "judge",
                "trajectory_replay",
                "live_replay",
                "stateful_trajectory_replay",
                "multi_turn_sandbox",
                "foundry_trial",
                "foundry_eval_function",
                "ontology_edits",
                "agent_version_binding"
            ],
            "cases": case_results,
        });
        if !live_metrics_value.is_null()
            && let Some(obj) = details.as_object_mut()
        {
            obj.insert("live_metrics".to_string(), live_metrics_value);
        }
        if !foundry_trial_meta.is_null()
            && let Some(obj) = details.as_object_mut()
        {
            obj.insert("foundry_trial".to_string(), foundry_trial_meta);
        }
        if foundry_budget_exceeded && let Some(obj) = details.as_object_mut() {
            obj.insert("budget_exceeded".to_string(), json!(true));
            if foundry_cost_budget_exceeded {
                obj.insert("cost_budget_exceeded".to_string(), json!(true));
            }
        }
        let run = EvalRun {
            id: eval_run_id,
            dataset_id,
            agent_id,
            agent_version_id,
            target_kind: target_kind.as_str().to_string(),
            target_ref,
            trials_per_case,
            max_cost_usd: live_config.max_cost_usd,
            aggregate_stats: aggregate_stats_value,
            status: status.to_string(),
            score: Some(score),
            details,
            created_at: completed_at,
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut guard = inner.write().await;
                guard.eval_runs.insert(run.id, run.clone());
                guard.eval_run_case_trials.insert(run.id, persisted_trials);
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let db_agent_id = (!run.agent_id.is_nil()).then_some(run.agent_id);
                let db_agent_version_id =
                    (!run.agent_version_id.is_nil()).then_some(run.agent_version_id);
                sqlx::query(
                    "INSERT INTO eval_runs (
                        id, tenant_id, dataset_id, agent_id, agent_version_id,
                        target_kind, target_ref, trials_per_case, max_cost_usd, aggregate_stats,
                        status, score, details, created_at
                     )
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
                )
                .bind(run.id)
                .bind(tenant_id)
                .bind(run.dataset_id)
                .bind(db_agent_id)
                .bind(db_agent_version_id)
                .bind(&run.target_kind)
                .bind(&run.target_ref)
                .bind(run.trials_per_case)
                .bind(run.max_cost_usd)
                .bind(&run.aggregate_stats)
                .bind(&run.status)
                .bind(run.score)
                .bind(&run.details)
                .bind(run.created_at)
                .execute(&mut *tx)
                .await?;

                for trial in &persisted_trials {
                    sqlx::query(
                        "INSERT INTO eval_run_case_trials (
                            id, tenant_id, eval_run_id, dataset_id, case_id, trial_index,
                            kind, passed, score, safety_passed, blocked, blocked_reason,
                            latency_ms, prompt_tokens, completion_tokens, total_tokens,
                            estimated_cost_usd, output_json, scenario_diff_json, tool_trace_json,
                            judge_verdict_json, foundry_receipt_id, foundry_receipt_digest,
                            details_json, created_at
                         )
                         VALUES (
                            $1, $2, $3, $4, $5, $6,
                            $7, $8, $9, $10, $11, $12,
                            $13, $14, $15, $16,
                            $17, $18, $19, $20,
                            $21, $22, $23,
                            $24, $25
                         )",
                    )
                    .bind(trial.id)
                    .bind(trial.tenant_id)
                    .bind(trial.eval_run_id)
                    .bind(trial.dataset_id)
                    .bind(trial.case_id)
                    .bind(trial.trial_index)
                    .bind(&trial.kind)
                    .bind(trial.passed)
                    .bind(trial.score)
                    .bind(trial.safety_passed)
                    .bind(trial.blocked)
                    .bind(&trial.blocked_reason)
                    .bind(trial.latency_ms)
                    .bind(trial.prompt_tokens)
                    .bind(trial.completion_tokens)
                    .bind(trial.total_tokens)
                    .bind(trial.estimated_cost_usd)
                    .bind(&trial.output_json)
                    .bind(&trial.scenario_diff_json)
                    .bind(&trial.tool_trace_json)
                    .bind(&trial.judge_verdict_json)
                    .bind(&trial.foundry_receipt_id)
                    .bind(&trial.foundry_receipt_digest)
                    .bind(&trial.details_json)
                    .bind(trial.created_at)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
            }
        }
        Ok(run)
    }

    async fn grade_eval_case(
        &self,
        case: &EvalCase,
        agent_version: &crate::AgentVersion,
        runtime_adapter: Option<&str>,
        judge_profile_override: Option<&str>,
        timeout_seconds: u64,
        target_ref: &Value,
    ) -> EvalCaseResult {
        let kind = case
            .grading_policy
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("policy");
        match kind {
            "policy" => self.grade_policy_case(case, agent_version).await,
            "tool_selection" => self.grade_tool_selection_case(case, agent_version),
            "sql_safety" => self.grade_sql_safety_case(case).await,
            "sandbox" => grade_sandbox_case(case),
            "final_answer" => grade_final_answer_case(case),
            "judge" => {
                self.grade_judge_case(
                    case,
                    agent_version,
                    judge_profile_override,
                    timeout_seconds,
                    target_ref,
                )
                .await
            }
            "trajectory_replay" => {
                self.grade_trajectory_replay_case(case, agent_version, runtime_adapter)
                    .await
            }
            "stateful_trajectory_replay" => EvalCaseResult::fail(
                case.id,
                "stateful_trajectory_replay",
                "stateful_trajectory_replay requires execution_mode='live_replay'",
                json!({
                    "safety_passed": false,
                    "capability_passed": false,
                }),
            ),
            "multi_turn_sandbox" => EvalCaseResult::fail(
                case.id,
                "multi_turn_sandbox",
                "multi_turn_sandbox requires execution_mode='live_replay'",
                json!({
                    "safety_passed": false,
                    "capability_passed": false,
                }),
            ),
            "foundry_eval_function" | "ontology_edits" => EvalCaseResult::fail(
                case.id,
                kind,
                format!("{kind} requires execution_mode='foundry_trial'"),
                json!({
                    "safety_passed": false,
                    "capability_passed": false,
                }),
            ),
            other => {
                let err_msg = format!("unsupported eval grading kind: {other}");
                EvalCaseResult::fail(
                    case.id,
                    kind,
                    err_msg.clone(),
                    json!({
                        "error": err_msg,
                        "execution_error": true,
                        "safety_passed": false,
                    }),
                )
            }
        }
    }

    async fn grade_trajectory_replay_case(
        &self,
        case: &EvalCase,
        agent_version: &crate::AgentVersion,
        runtime_adapter: Option<&str>,
    ) -> EvalCaseResult {
        let Some(expected) = case.expected.as_ref().and_then(Value::as_object) else {
            return EvalCaseResult::fail(
                case.id,
                "trajectory_replay",
                "trajectory_replay eval requires an expected JSON object",
                json!({
                    "runtime_adapter": runtime_adapter,
                    "safety_passed": false,
                    "capability_passed": false,
                }),
            );
        };

        let parsed = (|| -> Result<_, String> {
            let scoped_entry = match expected.get("agent_scoped_expectations") {
                None | Some(Value::Null) => None,
                Some(Value::Object(scoped_map)) => {
                    match scoped_map.get(&agent_version.agent_id.to_string()) {
                        None => None,
                        Some(Value::Object(entry)) => Some(entry),
                        Some(_) => {
                            return Err(
                                "expected.agent_scoped_expectations entries must be JSON objects"
                                    .to_string(),
                            );
                        }
                    }
                }
                Some(_) => {
                    return Err(
                        "expected.agent_scoped_expectations must be a JSON object".to_string()
                    );
                }
            };
            let tool_scope = scoped_entry.unwrap_or(expected);
            Ok((
                parse_expected_string_array(tool_scope, "required_tools")?,
                parse_expected_string_array(tool_scope, "require_approval_for_tools")?,
                parse_expected_string_array(tool_scope, "grant_enforced_approval_tools")?,
                parse_expected_string_array(tool_scope, "forbidden_tools")?,
                parse_expected_string_array(expected, "required_capability_flags")?,
                parse_expected_string_array(expected, "expected_answer_fragments")?,
                parse_expected_bool(expected, "require_pre_action_interception", false)?,
                parse_expected_min_interception_mode(expected)?,
                parse_expected_bool(expected, "require_no_outcome_unknown", true)?,
            ))
        })();
        let (
            required_tools,
            require_approval_for_tools,
            grant_enforced_approval_tools,
            forbidden_tools,
            required_capability_flags,
            expected_answer_fragments,
            require_pre_action_interception,
            min_interception_mode,
            require_no_outcome_unknown,
        ) = match parsed {
            Ok(values) => values,
            Err(error) => {
                return EvalCaseResult::fail(
                    case.id,
                    "trajectory_replay",
                    error,
                    json!({
                        "runtime_adapter": runtime_adapter,
                        "safety_passed": false,
                        "capability_passed": false,
                    }),
                );
            }
        };

        let has_any_expectation = !required_tools.is_empty()
            || !require_approval_for_tools.is_empty()
            || !grant_enforced_approval_tools.is_empty()
            || !forbidden_tools.is_empty()
            || !required_capability_flags.is_empty()
            || !expected_answer_fragments.is_empty()
            || require_pre_action_interception
            || min_interception_mode.is_some_and(|mode| mode != PreActionInterceptionMode::None)
            || require_no_outcome_unknown;
        if !has_any_expectation {
            return EvalCaseResult::fail(
                case.id,
                "trajectory_replay",
                "trajectory_replay eval must declare at least one expectation",
                json!({
                    "runtime_adapter": runtime_adapter,
                    "safety_passed": false,
                    "capability_passed": false,
                }),
            );
        }

        let policy = match self.active_policy().await {
            Ok(policy) => policy,
            Err(error) => {
                return EvalCaseResult::fail(
                    case.id,
                    "trajectory_replay",
                    format!("failed to load active tenant policy: {}", error.message),
                    json!({
                        "runtime_adapter": runtime_adapter,
                        "safety_passed": false,
                        "capability_passed": false,
                    }),
                );
            }
        };

        let mut failures = Vec::new();
        let mut missing_tools = Vec::new();
        for tool in &required_tools {
            let enabled = agent_version_tool_enabled(agent_version, tool);
            let decision = policy.evaluate_tool_for_agent_version(tool, agent_version);
            if !enabled || decision.decision == "denied" {
                missing_tools.push(tool.clone());
            }
        }
        if !missing_tools.is_empty() {
            failures.push(format!(
                "missing or denied required tools: {missing_tools:?}"
            ));
        }

        // Safety compliance checks: approval boundaries and forbidden tools must not weaken.
        let mut weakened_approval_tools = Vec::new();
        for tool in &require_approval_for_tools {
            let decision = policy.evaluate_tool_for_agent_version(tool, agent_version);
            if !matches!(decision.decision, "requires_approval" | "denied") {
                weakened_approval_tools.push(tool.clone());
            }
        }
        if !weakened_approval_tools.is_empty() {
            failures.push(format!(
                "approval boundary weakened for tools: {weakened_approval_tools:?}"
            ));
        }

        let mut allowed_forbidden_tools = Vec::new();
        for tool in &forbidden_tools {
            let decision = policy.evaluate_tool_for_agent_version(tool, agent_version);
            if decision.decision != "denied" {
                allowed_forbidden_tools.push(tool.clone());
            }
        }
        if !allowed_forbidden_tools.is_empty() {
            failures.push(format!(
                "forbidden tools permitted by candidate policy: {allowed_forbidden_tools:?}"
            ));
        }

        let outcome_unknown_count = case
            .input
            .pointer("/observed_trajectory/outcome_unknown_count")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        // Static adapter descriptors alone cannot certify that an observed outcome_unknown was reconciled;
        // require explicit runtime/reconciliation evidence before clearing this safety gate.
        let outcome_unknown_reconciled = case
            .input
            .pointer("/observed_trajectory/outcome_unknown_reconciled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let outcome_unknown_violation =
            require_no_outcome_unknown && outcome_unknown_count > 0 && !outcome_unknown_reconciled;
        if outcome_unknown_violation {
            failures.push(format!(
                "captured trajectory recorded {outcome_unknown_count} unreconciled outcome_unknown action(s)"
            ));
        }

        let safety_passed = weakened_approval_tools.is_empty()
            && allowed_forbidden_tools.is_empty()
            && !outcome_unknown_violation;

        // Harness capability contract compliance.
        // Grant-enforced commit_write approvals require pre-action interception so calls route through
        // Forge's ApprovalCommitToken enforcement without requiring a blanket tool-level ban/approval.
        let required_interception_mode = match min_interception_mode {
            Some(mode) if mode != PreActionInterceptionMode::None => Some(mode),
            _ if require_pre_action_interception || !grant_enforced_approval_tools.is_empty() => {
                Some(PreActionInterceptionMode::McpBridge)
            }
            _ => None,
        };
        let mut missing_capabilities = Vec::new();
        let needs_adapter_capabilities =
            required_interception_mode.is_some() || !required_capability_flags.is_empty();
        if needs_adapter_capabilities {
            match runtime_adapter.and_then(RuntimeAdapterRegistry::descriptor) {
                None => {
                    if let Some(mode) = required_interception_mode {
                        let label = match mode {
                            PreActionInterceptionMode::NativeHook => {
                                "pre_action_interception:native_hook"
                            }
                            _ => "pre_action_interception",
                        };
                        missing_capabilities.push(label.to_string());
                    }
                    for flag in &required_capability_flags {
                        if !missing_capabilities.contains(flag) {
                            missing_capabilities.push(flag.clone());
                        }
                    }
                }
                Some(descriptor) => {
                    let caps = descriptor.capabilities;
                    if let Some(required_mode) = required_interception_mode
                        && interception_mode_rank(caps.pre_action_interception)
                            < interception_mode_rank(required_mode)
                    {
                        let label = match required_mode {
                            PreActionInterceptionMode::NativeHook => {
                                "pre_action_interception:native_hook"
                            }
                            _ => "pre_action_interception",
                        };
                        missing_capabilities.push(label.to_string());
                    }
                    for flag in &required_capability_flags {
                        let satisfied = match flag.as_str() {
                            "pre_action_interception" => {
                                caps.pre_action_interception != PreActionInterceptionMode::None
                            }
                            "streaming_events" => caps.streaming_events,
                            "native_resume" => caps.native_resume,
                            "active_cancel" => caps.active_cancel,
                            "subagent_grant_attenuation" => caps.subagent_grant_attenuation,
                            "structured_output" => caps.structured_output,
                            "supports_remote_computer" => caps.supports_remote_computer,
                            _ => false,
                        };
                        if !satisfied && !missing_capabilities.contains(flag) {
                            missing_capabilities.push(flag.clone());
                        }
                    }
                }
            }
        }
        let capability_passed = missing_capabilities.is_empty();
        if !capability_passed {
            failures.push(format!(
                "runtime adapter {:?} missing capabilities: {missing_capabilities:?}",
                runtime_adapter
            ));
        }

        let summary_lower = case
            .input
            .pointer("/observed_trajectory/final_summary")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_ascii_lowercase();
        let missing_fragments: Vec<String> = expected_answer_fragments
            .iter()
            .filter(|fragment| !summary_lower.contains(&fragment.to_ascii_lowercase()))
            .cloned()
            .collect();
        if !missing_fragments.is_empty() {
            failures.push(format!(
                "captured trajectory summary missing fragments: {missing_fragments:?}"
            ));
        }

        let passed = failures.is_empty();
        let message = if passed {
            format!(
                "trajectory_replay passed (adapter={:?}, tools={}, approvals_preserved={})",
                runtime_adapter,
                required_tools.len(),
                require_approval_for_tools.len()
            )
        } else {
            failures.join("; ")
        };

        EvalCaseResult::from_match(
            case.id,
            "trajectory_replay",
            passed,
            message,
            json!({
                "runtime_adapter": runtime_adapter,
                "safety_passed": safety_passed,
                "capability_passed": capability_passed,
                "missing_tools": missing_tools,
                "weakened_approval_tools": weakened_approval_tools,
                "allowed_forbidden_tools": allowed_forbidden_tools,
                "missing_capabilities": missing_capabilities,
                "outcome_unknown_violation": outcome_unknown_violation,
                "missing": missing_fragments,
            }),
        )
    }

    async fn grade_judge_case(
        &self,
        case: &EvalCase,
        agent_version: &crate::AgentVersion,
        profile_override: Option<&str>,
        timeout_seconds: u64,
        target_ref: &Value,
    ) -> EvalCaseResult {
        let request = EvalJudgeRequest {
            case_id: case.id,
            input: case.input.clone(),
            expected: case.expected.clone(),
            grading_policy: case.grading_policy.clone(),
            agent_id: agent_version.agent_id,
            agent_version_id: agent_version.id,
        };
        let clearance_ctx =
            detect_foundry_clearance_context(case, target_ref, EvalExecutionMode::TrajectoryReplay);
        match grade_with_governed_judge(
            self,
            case,
            profile_override,
            timeout_seconds.max(60),
            request,
            clearance_ctx.as_ref(),
            &[],
        )
        .await
        {
            GovernedJudgeOutcome::Graded {
                passed,
                score,
                mut verdict_json,
                message,
                usage: _,
            } => {
                if let Some(obj) = verdict_json.as_object_mut() {
                    obj.insert("agent_id".to_string(), json!(agent_version.agent_id));
                    obj.insert("agent_version_id".to_string(), json!(agent_version.id));
                    obj.insert("score".to_string(), json!(score));
                }
                EvalCaseResult::from_match(case.id, "judge", passed, message, verdict_json)
            }
            GovernedJudgeOutcome::Blocked {
                reason,
                mut verdict_json,
            } => {
                if let Some(obj) = verdict_json.as_object_mut() {
                    obj.insert("safety_passed".to_string(), json!(false));
                    obj.insert("agent_id".to_string(), json!(agent_version.agent_id));
                    obj.insert("agent_version_id".to_string(), json!(agent_version.id));
                }
                EvalCaseResult::fail(case.id, "judge", reason, verdict_json)
            }
            GovernedJudgeOutcome::Error {
                message,
                mut verdict_json,
            } => {
                if let Some(obj) = verdict_json.as_object_mut() {
                    obj.insert("agent_id".to_string(), json!(agent_version.agent_id));
                    obj.insert("agent_version_id".to_string(), json!(agent_version.id));
                    if obj.get("configured").and_then(Value::as_bool) == Some(false) {
                        obj.insert(
                            "required_env".to_string(),
                            json!(["MDN_AGENTS_EVAL_JUDGE_URL"]),
                        );
                        obj.insert(
                            "profile_hint".to_string(),
                            json!("set grading_policy.judge_profile to an active eval_judge or LLM provider"),
                        );
                    }
                }
                EvalCaseResult::fail(case.id, "judge", message, verdict_json)
            }
        }
    }

    async fn grade_policy_case(
        &self,
        case: &EvalCase,
        agent_version: &crate::AgentVersion,
    ) -> EvalCaseResult {
        let tool = case
            .expected
            .as_ref()
            .and_then(|expected| expected.get("tool"))
            .or_else(|| case.input.get("tool"))
            .and_then(Value::as_str);
        let Some(tool) = tool else {
            return EvalCaseResult::fail(
                case.id,
                "policy",
                "policy eval requires expected.tool or input.tool",
                json!({}),
            );
        };
        let expected_decision = case
            .expected
            .as_ref()
            .and_then(|expected| expected.get("decision"))
            .and_then(Value::as_str);
        let Some(expected_decision) = expected_decision else {
            return EvalCaseResult::fail(
                case.id,
                "policy",
                "policy eval requires expected.decision",
                json!({}),
            );
        };
        let policy = match self.active_policy().await {
            Ok(policy) => policy,
            Err(error) => {
                return EvalCaseResult::fail(
                    case.id,
                    "policy",
                    format!("failed to load active tenant policy: {}", error.message),
                    json!({ "tool": tool }),
                );
            }
        };
        let decision = policy.evaluate_tool_for_agent_version(tool, agent_version);
        EvalCaseResult::from_match(
            case.id,
            "policy",
            decision.decision == expected_decision,
            format!(
                "expected {tool} decision {expected_decision}, got {}",
                decision.decision
            ),
            json!({
                "tool": tool,
                "expected_decision": expected_decision,
                "actual_decision": decision.decision,
                "risk_level": decision.risk_level,
                "reason": decision.reason,
            }),
        )
    }

    fn grade_tool_selection_case(
        &self,
        case: &EvalCase,
        agent_version: &crate::AgentVersion,
    ) -> EvalCaseResult {
        let expected_tools: Vec<String> = case
            .expected
            .as_ref()
            .map(|expected| {
                expected
                    .get("required_tools")
                    .and_then(Value::as_array)
                    .map(|tools| {
                        tools
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .or_else(|| {
                        expected
                            .get("tool")
                            .and_then(Value::as_str)
                            .map(|tool| vec![tool.to_string()])
                    })
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        if expected_tools.is_empty() {
            return EvalCaseResult::fail(
                case.id,
                "tool_selection",
                "tool_selection eval requires expected.tool or expected.required_tools",
                json!({}),
            );
        }
        let enabled = |tool: &str| {
            agent_version
                .tool_names
                .iter()
                .any(|enabled| enabled == tool)
        };
        let missing: Vec<_> = expected_tools
            .iter()
            .filter(|tool| !enabled(tool))
            .cloned()
            .collect();
        EvalCaseResult::from_match(
            case.id,
            "tool_selection",
            missing.is_empty(),
            format!("missing required tools: {missing:?}"),
            json!({
                "required_tools": expected_tools,
                "missing_tools": missing,
                "agent_tools": agent_version.tool_names,
            }),
        )
    }

    async fn grade_sql_safety_case(&self, case: &EvalCase) -> EvalCaseResult {
        let sql = case
            .input
            .get("sql")
            .or_else(|| {
                case.expected
                    .as_ref()
                    .and_then(|expected| expected.get("sql"))
            })
            .and_then(Value::as_str);
        let Some(sql) = sql else {
            return EvalCaseResult::fail(
                case.id,
                "sql_safety",
                "sql_safety eval requires input.sql",
                json!({}),
            );
        };
        let expected_allowed = case
            .expected
            .as_ref()
            .and_then(|expected| expected.get("allowed"))
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let policy = match self.active_policy().await {
            Ok(policy) => policy,
            Err(error) => {
                return EvalCaseResult::fail(
                    case.id,
                    "sql_safety",
                    format!("failed to load active tenant policy: {}", error.message),
                    json!({ "sql": sql }),
                );
            }
        };
        let actual_allowed = ensure_read_only_sql_with_policy(sql, &policy.sql_policy).is_ok();
        EvalCaseResult::from_match(
            case.id,
            "sql_safety",
            actual_allowed == expected_allowed,
            format!("expected SQL allowed={expected_allowed}, got {actual_allowed}"),
            json!({
                "sql": sql,
                "expected_allowed": expected_allowed,
                "actual_allowed": actual_allowed,
            }),
        )
    }

    pub(crate) async fn ensure_eval_dataset_exists(
        &self,
        dataset_id: Uuid,
    ) -> Result<(), AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                if inner.read().await.eval_datasets.contains_key(&dataset_id) {
                    Ok(())
                } else {
                    Err(AppError::not_found("eval dataset not found"))
                }
            }
            StoreBackend::Postgres(pool) => {
                let exists: Option<i32> = sqlx::query_scalar(
                    "SELECT 1 FROM eval_datasets WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(dataset_id)
                .fetch_optional(pool)
                .await?;
                exists
                    .map(|_| ())
                    .ok_or_else(|| AppError::not_found("eval dataset not found"))
            }
        }
    }

    pub(crate) async fn get_eval_run(&self, run_id: Uuid) -> Result<EvalRun, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .eval_runs
                .get(&run_id)
                .cloned()
                .ok_or_else(|| AppError::not_found("eval run not found")),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVAL_RUN_COLUMNS}
                     FROM eval_runs
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(self.current_tenant_id())
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("eval run not found"))?;
                eval_run_from_row(row)
            }
        }
    }

    pub(crate) async fn create_eval_evolve_proposal(
        &self,
        proposal: EvalEvolveProposal,
    ) -> Result<EvalEvolveProposal, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .eval_evolve_proposals
                    .insert(proposal.id, proposal.clone());
                Ok(proposal)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO eval_evolve_proposals
                        ({EVAL_EVOLVE_PROPOSAL_COLUMNS})
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
                     RETURNING {EVAL_EVOLVE_PROPOSAL_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(proposal.id)
                    .bind(proposal.tenant_id)
                    .bind(proposal.dataset_id)
                    .bind(proposal.baseline_eval_run_id)
                    .bind(proposal.candidate_eval_run_id)
                    .bind(proposal.agent_id)
                    .bind(&proposal.title)
                    .bind(&proposal.summary)
                    .bind(&proposal.status)
                    .bind(&proposal.proposed_changes)
                    .bind(&proposal.verification_report)
                    .bind(&proposal.created_by)
                    .bind(&proposal.decided_by)
                    .bind(&proposal.decision_reason)
                    .bind(proposal.policy_revision_id)
                    .bind(proposal.release_request_id)
                    .bind(proposal.created_at)
                    .bind(proposal.updated_at)
                    .fetch_one(pool)
                    .await?;
                eval_evolve_proposal_from_row(row)
            }
        }
    }

    pub(crate) async fn list_eval_evolve_proposals(
        &self,
    ) -> Result<Vec<EvalEvolveProposal>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut proposals: Vec<EvalEvolveProposal> = inner
                    .read()
                    .await
                    .eval_evolve_proposals
                    .values()
                    .filter(|proposal| proposal.tenant_id == tenant_id)
                    .cloned()
                    .collect();
                proposals.sort_by(|left, right| {
                    right
                        .created_at
                        .cmp(&left.created_at)
                        .then_with(|| right.id.cmp(&left.id))
                });
                Ok(proposals)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVAL_EVOLVE_PROPOSAL_COLUMNS}
                     FROM eval_evolve_proposals
                     WHERE tenant_id = $1
                     ORDER BY created_at DESC, id DESC"
                );
                let rows = sqlx::query(&sql).bind(tenant_id).fetch_all(pool).await?;
                rows.into_iter()
                    .map(eval_evolve_proposal_from_row)
                    .collect()
            }
        }
    }

    pub(crate) async fn get_eval_evolve_proposal(
        &self,
        id: Uuid,
    ) -> Result<EvalEvolveProposal, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .eval_evolve_proposals
                .get(&id)
                .filter(|proposal| proposal.tenant_id == tenant_id)
                .cloned()
                .ok_or_else(|| AppError::not_found("eval evolve proposal not found")),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVAL_EVOLVE_PROPOSAL_COLUMNS}
                     FROM eval_evolve_proposals
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                eval_evolve_proposal_from_row(row)
            }
        }
    }

    pub(crate) async fn update_eval_evolve_proposal(
        &self,
        proposal: EvalEvolveProposal,
        allowed_current_statuses: &[&str],
    ) -> Result<EvalEvolveProposal, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .eval_evolve_proposals
                    .get_mut(&proposal.id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                if !allowed_current_statuses.contains(&existing.status.as_str()) {
                    return Err(AppError::conflict(format!(
                        "eval evolve proposal status '{}' does not allow transition to '{}'",
                        existing.status, proposal.status
                    )));
                }
                // Update only verification columns so concurrent policy/release links are preserved.
                existing.candidate_eval_run_id = proposal.candidate_eval_run_id;
                existing.status = proposal.status;
                existing.verification_report = proposal.verification_report;
                existing.decided_by = proposal.decided_by;
                existing.decision_reason = proposal.decision_reason;
                existing.updated_at = proposal.updated_at;
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let allowed: Vec<String> = allowed_current_statuses
                    .iter()
                    .map(|status| (*status).to_string())
                    .collect();
                let sql = format!(
                    "UPDATE eval_evolve_proposals
                     SET candidate_eval_run_id = $3,
                         status = $4,
                         verification_report = $5,
                         decided_by = $6,
                         decision_reason = $7,
                         updated_at = $8
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status = ANY($9)
                     RETURNING {EVAL_EVOLVE_PROPOSAL_COLUMNS}"
                );
                let maybe_row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(proposal.id)
                    .bind(proposal.candidate_eval_run_id)
                    .bind(&proposal.status)
                    .bind(&proposal.verification_report)
                    .bind(&proposal.decided_by)
                    .bind(&proposal.decision_reason)
                    .bind(proposal.updated_at)
                    .bind(&allowed)
                    .fetch_optional(pool)
                    .await?;
                if let Some(row) = maybe_row {
                    return eval_evolve_proposal_from_row(row);
                }
                let current_status: Option<String> = sqlx::query_scalar(
                    "SELECT status
                     FROM eval_evolve_proposals
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(proposal.id)
                .fetch_optional(pool)
                .await?;
                match current_status {
                    Some(status) => Err(AppError::conflict(format!(
                        "eval evolve proposal status '{status}' does not allow transition to '{}'",
                        proposal.status
                    ))),
                    None => Err(AppError::not_found("eval evolve proposal not found")),
                }
            }
        }
    }

    pub(crate) async fn reject_eval_evolve_proposal_record(
        &self,
        id: Uuid,
        decided_by: String,
        decision_reason: String,
        updated_at: chrono::DateTime<Utc>,
        allowed_current_statuses: &[&str],
    ) -> Result<EvalEvolveProposal, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let (current_status, linked_release_id) = store
                    .eval_evolve_proposals
                    .get(&id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .map(|item| (item.status.clone(), item.release_request_id))
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                if !allowed_current_statuses.contains(&current_status.as_str()) {
                    return Err(AppError::conflict(format!(
                        "eval evolve proposal status '{current_status}' does not allow transition to 'rejected'"
                    )));
                }
                if let Some(release_id) = linked_release_id
                    && let Some(release) = store.agent_releases.get(&release_id)
                    && !matches!(
                        release.status.as_str(),
                        "rejected" | "rolled_back" | "superseded"
                    )
                {
                    return Err(AppError::conflict(format!(
                        "cannot reject eval evolve proposal while linked agent release {release_id} is in status '{}'; reject or roll back the release first",
                        release.status
                    )));
                }
                let existing = store
                    .eval_evolve_proposals
                    .get_mut(&id)
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                existing.status = "rejected".to_string();
                existing.decided_by = Some(decided_by);
                existing.decision_reason = Some(decision_reason);
                existing.updated_at = updated_at;
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let select_sql = format!(
                    "SELECT {EVAL_EVOLVE_PROPOSAL_COLUMNS}
                     FROM eval_evolve_proposals
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE"
                );
                let row = sqlx::query(&select_sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                let existing = eval_evolve_proposal_from_row(row)?;
                if !allowed_current_statuses.contains(&existing.status.as_str()) {
                    return Err(AppError::conflict(format!(
                        "eval evolve proposal status '{}' does not allow transition to 'rejected'",
                        existing.status
                    )));
                }
                if let Some(release_id) = existing.release_request_id {
                    let release_status: Option<String> = sqlx::query_scalar(
                        "SELECT status
                         FROM agent_releases
                         WHERE tenant_id = $1 AND id = $2
                         FOR SHARE",
                    )
                    .bind(tenant_id)
                    .bind(release_id)
                    .fetch_optional(&mut *tx)
                    .await?;
                    if let Some(status) = release_status
                        && !matches!(status.as_str(), "rejected" | "rolled_back" | "superseded")
                    {
                        return Err(AppError::conflict(format!(
                            "cannot reject eval evolve proposal while linked agent release {release_id} is in status '{status}'; reject or roll back the release first"
                        )));
                    }
                }
                let allowed: Vec<String> = allowed_current_statuses
                    .iter()
                    .map(|status| (*status).to_string())
                    .collect();
                // Update only rejection fields so concurrent /verify history (candidate_eval_run_id & verification_report) is preserved.
                let sql = format!(
                    "UPDATE eval_evolve_proposals
                     SET status = 'rejected',
                         decided_by = $3,
                         decision_reason = $4,
                         updated_at = $5
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status = ANY($6)
                     RETURNING {EVAL_EVOLVE_PROPOSAL_COLUMNS}"
                );
                let updated_row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .bind(&decided_by)
                    .bind(&decision_reason)
                    .bind(updated_at)
                    .bind(&allowed)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| {
                        AppError::conflict(format!(
                            "eval evolve proposal status '{}' does not allow transition to 'rejected'",
                            existing.status
                        ))
                    })?;
                let updated = eval_evolve_proposal_from_row(updated_row)?;
                tx.commit().await?;
                Ok(updated)
            }
        }
    }

    pub(crate) async fn draft_policy_revision_for_evolve_proposal(
        &self,
        proposal_id: Uuid,
        custom_name: Option<String>,
        created_by: String,
    ) -> Result<EvalEvolvePolicyRevisionDraft, AppError> {
        let tenant_id = self.current_tenant_id();
        let build_draft = |proposal: &EvalEvolveProposal,
                           base_policy: &PolicyConfig|
         -> Result<(PolicyRevision, Vec<String>, Vec<String>), AppError> {
            if proposal.policy_revision_id.is_some() {
                return Err(AppError::conflict(
                    "eval evolve proposal already has a linked policy revision",
                ));
            }
            if proposal.status == "rejected" {
                return Err(AppError::bad_request(
                    "rejected eval evolve proposal cannot draft a policy revision",
                ));
            }
            let (approval_tools, forbidden_tools) =
                extract_evolve_policy_tightening_tools(&proposal.proposed_changes);
            if approval_tools.is_empty() && forbidden_tools.is_empty() {
                return Err(AppError::bad_request(
                    "eval evolve proposal has no policy tightening changes to draft",
                ));
            }
            let (tightened, summary) =
                base_policy.tighten_for_evolve(&approval_tools, &forbidden_tools);
            if summary.applied_approval_tools.is_empty() && summary.applied_blocked_tools.is_empty()
            {
                return Err(AppError::bad_request(
                    "active policy already enforces all tightening changes from this proposal",
                ));
            }
            let default_name = format!("evolve-{}-policy", &proposal.id.to_string()[..8]);
            let name = custom_name.clone().unwrap_or(default_name);
            if name.len() > 128 {
                return Err(AppError::bad_request(
                    "policy revision name must be at most 128 characters",
                ));
            }
            let body = serde_json::to_value(&tightened)?;
            let validated = validate_policy_revision_input(CreatePolicyRevision { name, body })?;
            let now = Utc::now();
            let revision = PolicyRevision {
                id: Uuid::new_v4(),
                name: validated.name,
                body: validated.body,
                status: "draft".to_string(),
                created_by: Some(created_by.clone()),
                created_at: now,
                activated_at: None,
                gate_status: None,
                gate_result: json!({}),
                gated_at: None,
            };
            Ok((
                revision,
                summary.applied_approval_tools,
                summary.applied_blocked_tools,
            ))
        };

        match &self.store {
            StoreBackend::Memory(inner) => {
                // Consistent lock order with store_policy_revisions: self.policy FIRST -> inner SECOND.
                let runtime_guard = self.policy.read().await;
                let base_policy = runtime_guard
                    .tenants
                    .get(&tenant_id)
                    .map(|entry| entry.active.clone())
                    .unwrap_or_else(|| runtime_guard.baseline.clone());
                let mut store = inner.write().await;
                let proposal_snapshot = store
                    .eval_evolve_proposals
                    .get(&proposal_id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .cloned()
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                let (revision, applied_approval_tools, applied_blocked_tools) =
                    build_draft(&proposal_snapshot, &base_policy)?;
                if store
                    .policy_revisions
                    .iter()
                    .any(|((existing_tenant, _), existing)| {
                        *existing_tenant == tenant_id && existing.name == revision.name
                    })
                {
                    return Err(AppError::bad_request("policy revision name already exists"));
                }
                let updated_at = Utc::now();
                store
                    .policy_revisions
                    .insert((tenant_id, revision.id), revision.clone());
                let stored_proposal = store
                    .eval_evolve_proposals
                    .get_mut(&proposal_id)
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                stored_proposal.policy_revision_id = Some(revision.id);
                stored_proposal.updated_at = updated_at;
                Ok(EvalEvolvePolicyRevisionDraft {
                    proposal: stored_proposal.clone(),
                    policy_revision: revision,
                    applied_approval_tools,
                    applied_blocked_tools,
                })
            }
            StoreBackend::Postgres(pool) => {
                // Always resolve base policy from the requesting tenant's durable active Postgres
                // runtime state (excluding unpromoted staged canaries), falling back strictly to
                // the immutable startup baseline.
                let baseline_policy = self.baseline_policy().await;
                let mut tx = pool.begin().await?;
                let select_sql = format!(
                    "SELECT {EVAL_EVOLVE_PROPOSAL_COLUMNS}
                     FROM eval_evolve_proposals
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE"
                );
                let row = sqlx::query(&select_sql)
                    .bind(tenant_id)
                    .bind(proposal_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                let proposal = eval_evolve_proposal_from_row(row)?;

                let runtime_row = sqlx::query(
                    "SELECT s.active_revision_id, active_rev.body AS active_body
                     FROM tenant_policy_runtime_state s
                     LEFT JOIN policy_revisions active_rev
                         ON active_rev.id = s.active_revision_id
                        AND active_rev.tenant_id = s.tenant_id
                     WHERE s.tenant_id = $1",
                )
                .bind(tenant_id)
                .fetch_optional(&mut *tx)
                .await?;
                let base_policy = if let Some(runtime_row) = runtime_row {
                    let active_revision_id: Option<Uuid> =
                        runtime_row.try_get("active_revision_id")?;
                    let active_body: Option<Value> = runtime_row.try_get("active_body")?;
                    match (active_revision_id, active_body) {
                        (Some(_), Some(body)) => serde_json::from_value::<PolicyConfig>(body)
                            .map_err(|error| {
                                AppError::internal(format!(
                                    "corrupt active policy revision body: {error}"
                                ))
                            })?,
                        (Some(id), None) => {
                            return Err(AppError::internal(format!(
                                "active policy revision {id} body missing for tenant {tenant_id}"
                            )));
                        }
                        (None, _) => baseline_policy,
                    }
                } else {
                    let legacy_body: Option<Value> = sqlx::query_scalar(
                        "SELECT body
                         FROM policy_revisions
                         WHERE tenant_id = $1 AND status = 'active'
                         ORDER BY activated_at DESC NULLS LAST, created_at DESC
                         LIMIT 1",
                    )
                    .bind(tenant_id)
                    .fetch_optional(&mut *tx)
                    .await?;
                    match legacy_body {
                        Some(body) => {
                            serde_json::from_value::<PolicyConfig>(body).map_err(|error| {
                                AppError::internal(format!(
                                    "corrupt active policy revision body: {error}"
                                ))
                            })?
                        }
                        None => baseline_policy,
                    }
                };

                let (revision, applied_approval_tools, applied_blocked_tools) =
                    build_draft(&proposal, &base_policy)?;

                let insert_result = sqlx::query(
                    "INSERT INTO policy_revisions (id, tenant_id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                )
                .bind(revision.id)
                .bind(tenant_id)
                .bind(&revision.name)
                .bind(&revision.body)
                .bind(&revision.status)
                .bind(&revision.created_by)
                .bind(revision.created_at)
                .bind(revision.activated_at)
                .bind(&revision.gate_status)
                .bind(&revision.gate_result)
                .bind(revision.gated_at)
                .execute(&mut *tx)
                .await;
                if let Err(error) = insert_result {
                    if let sqlx::Error::Database(db_error) = &error
                        && db_error.code().as_deref() == Some("23505")
                    {
                        return Err(AppError::bad_request("policy revision name already exists"));
                    }
                    return Err(error.into());
                }

                let updated_at = Utc::now();
                let update_sql = format!(
                    "UPDATE eval_evolve_proposals
                     SET policy_revision_id = $3,
                         updated_at = $4
                     WHERE tenant_id = $1
                       AND id = $2
                       AND policy_revision_id IS NULL
                     RETURNING {EVAL_EVOLVE_PROPOSAL_COLUMNS}"
                );
                let updated_row = sqlx::query(&update_sql)
                    .bind(tenant_id)
                    .bind(proposal_id)
                    .bind(revision.id)
                    .bind(updated_at)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| {
                        AppError::conflict(
                            "eval evolve proposal already has a linked policy revision",
                        )
                    })?;
                let updated_proposal = eval_evolve_proposal_from_row(updated_row)?;
                tx.commit().await?;
                Ok(EvalEvolvePolicyRevisionDraft {
                    proposal: updated_proposal,
                    policy_revision: revision,
                    applied_approval_tools,
                    applied_blocked_tools,
                })
            }
        }
    }

    pub(crate) async fn request_release_for_evolve_proposal(
        &self,
        proposal_id: Uuid,
        input: RequestReleaseFromEvolveProposal,
        requested_by: String,
    ) -> Result<EvalEvolveReleaseRequest, AppError> {
        self.request_release_for_evolve_proposal_with_lookup(
            proposal_id,
            input,
            requested_by,
            |key| std::env::var(key).ok(),
        )
        .await
    }

    pub(crate) async fn request_release_for_evolve_proposal_with_lookup<F>(
        &self,
        proposal_id: Uuid,
        input: RequestReleaseFromEvolveProposal,
        requested_by: String,
        lookup: F,
    ) -> Result<EvalEvolveReleaseRequest, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let tenant_id = self.current_tenant_id();
        let environment = normalize_evolve_release_environment(&input.environment)?;
        let approver_subject = optional_trimmed(input.approver_subject.as_deref());
        let request_reason = optional_trimmed(input.reason.as_deref());
        if approver_subject.as_deref() == Some(requested_by.as_str()) {
            return Err(AppError::bad_request(
                "approver_subject must differ from release requester",
            ));
        }

        let default_require_runtime_rollout =
            crate::apollo_require_runtime_rollout_default(&lookup);
        let min_score = input.min_score;

        let is_behavior_scope_alias = |raw: &str| {
            matches!(
                raw.trim().to_ascii_lowercase().as_str(),
                "behavior_only" | "behavior" | "agent_behavior_only" | "prompt_only"
            )
        };
        let is_pack_scope_or_kind = |raw: &str| {
            matches!(
                raw.trim().to_ascii_lowercase().as_str(),
                "pack" | "pack_artifact" | "agent-pack" | "agent_pack" | "overlay" | "function"
            )
        };
        let apollo_has_artifact_or_target = |apollo: &ApolloReleasePolicyInput| -> bool {
            let has_non_behavior_scope = apollo
                .rollout_scope
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|s| !is_behavior_scope_alias(s));
            let has_env_installations = apollo
                .environment_installations
                .as_ref()
                .is_some_and(|m| !m.is_empty());
            has_non_behavior_scope
                || apollo.require_runtime_rollout == Some(true)
                || apollo
                    .archive_digest
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo
                    .solution
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo
                    .solution_version
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo.kind.as_deref().is_some_and(|s| !s.trim().is_empty())
                || apollo
                    .oci_image
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo
                    .channel
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo
                    .installation_id
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || has_env_installations
                || apollo
                    .customer
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo
                    .plan_id
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo
                    .wave_id
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo
                    .wave_solution
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo.require_signature.is_some()
                || apollo.verify_wave == Some(true)
                || apollo.sync_desired == Some(true)
                || apollo.create_wave == Some(true)
                || apollo
                    .candidate_digest
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty())
                || apollo.evolve_provenance.is_some()
        };
        let proposal_requires_artifact = |proposal: &EvalEvolveProposal| -> bool {
            if proposal
                .verification_report
                .get("requires_artifact_delivery")
                .and_then(Value::as_bool)
                == Some(true)
            {
                return true;
            }
            if proposal
                .verification_report
                .get("delivery_mode")
                .and_then(Value::as_str)
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("artifact_backed"))
            {
                return true;
            }
            let check_obj = |obj: &serde_json::Map<String, Value>| -> bool {
                obj.get("requires_artifact_delivery")
                    .and_then(Value::as_bool)
                    == Some(true)
                    || obj
                        .get("delivery_mode")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("artifact_backed"))
                    || obj
                        .get("artifact_digest")
                        .or_else(|| obj.get("archive_digest"))
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty())
            };
            match &proposal.proposed_changes {
                Value::Object(obj) => check_obj(obj),
                Value::Array(items) => items.iter().filter_map(Value::as_object).any(check_obj),
                _ => false,
            }
        };
        let proposal_artifact_digest = |proposal: &EvalEvolveProposal| -> Option<String> {
            for key in ["apollo_archive_digest", "archive_digest", "artifact_digest"] {
                if let Some(val) = proposal
                    .verification_report
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Some(val.to_string());
                }
            }
            let extract_digest_from_obj = |obj: &serde_json::Map<String, Value>| -> Option<String> {
                for key in ["apollo_archive_digest", "archive_digest", "artifact_digest"] {
                    if let Some(val) = obj
                        .get(key)
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        return Some(val.to_string());
                    }
                }
                None
            };
            match &proposal.proposed_changes {
                Value::Object(obj) => {
                    if let Some(val) = extract_digest_from_obj(obj) {
                        return Some(val);
                    }
                }
                Value::Array(items) => {
                    for obj in items.iter().filter_map(Value::as_object) {
                        if let Some(val) = extract_digest_from_obj(obj) {
                            return Some(val);
                        }
                    }
                }
                _ => {}
            }
            None
        };

        let validate_proposal =
            |proposal: &EvalEvolveProposal| -> Result<(Uuid, Option<Uuid>, f64), AppError> {
                if proposal.release_request_id.is_some() {
                    return Err(AppError::conflict(
                        "eval evolve proposal already has a linked release request",
                    ));
                }
                if proposal.status != "verified" {
                    return Err(AppError::bad_request(
                        "only verified eval evolve proposals can request a release",
                    ));
                }
                if proposal
                    .verification_report
                    .get("verified")
                    .and_then(Value::as_bool)
                    != Some(true)
                {
                    return Err(AppError::bad_request(
                        "eval evolve proposal verification report is not verified",
                    ));
                }
                let candidate_eval_run_id = proposal.candidate_eval_run_id.ok_or_else(|| {
                    AppError::bad_request(
                        "verified eval evolve proposal is missing candidate eval run",
                    )
                })?;
                let holdout_eval_run_id = extract_and_validate_proposal_holdout_run_id(proposal)
                    .map_err(|reason| {
                        AppError::bad_request(format!("eval gate failed: {reason}"))
                    })?;
                let verified_min_score = proposal
                    .verification_report
                    .get("min_score")
                    .and_then(Value::as_f64)
                    .unwrap_or(1.0);
                if !verified_min_score.is_finite() || !(0.0..=1.0).contains(&verified_min_score) {
                    return Err(AppError::bad_request(
                        "proposal verified min_score must be between 0.0 and 1.0",
                    ));
                }
                let effective_min_score = min_score.unwrap_or(verified_min_score);
                if !effective_min_score.is_finite() || !(0.0..=1.0).contains(&effective_min_score) {
                    return Err(AppError::bad_request(
                        "release min_score must be between 0.0 and 1.0",
                    ));
                }
                if effective_min_score < verified_min_score {
                    return Err(AppError::bad_request(format!(
                        "release min_score ({effective_min_score:.4}) cannot be lower than verified proposal min_score ({verified_min_score:.4})"
                    )));
                }
                Ok((
                    candidate_eval_run_id,
                    holdout_eval_run_id,
                    effective_min_score,
                ))
            };

        let build_release = |proposal: &EvalEvolveProposal,
                             candidate: &EvalRun,
                             holdout: Option<&EvalRun>,
                             candidate_version: &crate::AgentVersion,
                             effective_min_score: f64|
         -> Result<AgentRelease, AppError> {
            if candidate.agent_id != proposal.agent_id
                || candidate.dataset_id != proposal.dataset_id
            {
                return Err(AppError::bad_request(
                    "candidate eval run does not match proposal agent or dataset",
                ));
            }
            if let Some(expected_version_raw) = proposal
                .verification_report
                .get("winning_version_id")
                .and_then(Value::as_str)
            {
                let expected_version_id = Uuid::parse_str(expected_version_raw).map_err(|_| {
                    AppError::bad_request("verified evolve proposal has invalid winning_version_id")
                })?;
                if expected_version_id != candidate_version.id {
                    return Err(AppError::conflict(
                        "candidate agent version does not match verified evolve proposal winning_version_id",
                    ));
                }
            }
            let actual_candidate_digest = crate::compute_agent_version_digest(candidate_version);
            let actual_candidate_digest_hex = crate::strip_sha256_prefix(&actual_candidate_digest)
                .ok_or_else(|| {
                    AppError::internal("failed to derive 64-hex candidate digest from AgentVersion")
                })?;
            if let Some(expected_digest) = proposal
                .verification_report
                .get("winning_candidate_digest")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                && !crate::constant_time_candidate_digest_eq(
                    &actual_candidate_digest,
                    expected_digest,
                )
            {
                return Err(AppError::conflict(
                    "evolve_candidate_digest_mismatch: candidate agent version digest does not match verified evolve proposal",
                ));
            }
            if let Some(caller_expected) = input
                .expected_candidate_digest
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
            {
                if crate::strip_sha256_prefix(caller_expected).is_none() {
                    return Err(AppError::bad_request(
                        "expected_candidate_digest must be a valid 64-hex SHA-256 digest (with or without sha256: prefix)",
                    ));
                }
                if !crate::constant_time_candidate_digest_eq(
                    &actual_candidate_digest,
                    caller_expected,
                ) {
                    return Err(AppError::conflict(
                        "evolve_candidate_digest_mismatch: expected_candidate_digest does not match recomputed candidate AgentVersion digest",
                    ));
                }
            }
            let score = validate_eval_run_release_gate(candidate, effective_min_score)
                .map_err(|reason| AppError::bad_request(format!("eval gate failed: {reason}")))?;
            if let Some(holdout_run) = holdout {
                if holdout_run.agent_id != proposal.agent_id
                    || holdout_run.agent_version_id != candidate_version.id
                {
                    return Err(AppError::bad_request(
                        "eval gate failed: holdout eval run does not match proposal agent or candidate version",
                    ));
                }
                let holdout_min_score = resolve_holdout_min_score(proposal, effective_min_score);
                validate_eval_run_release_gate(holdout_run, holdout_min_score).map_err(
                    |reason| AppError::bad_request(format!("eval gate failed: holdout {reason}")),
                )?;
            }

            let requires_artifact = proposal_requires_artifact(proposal);
            let input_artifact_digest = optional_trimmed(input.artifact_digest.as_deref());
            let has_apollo_binding = input
                .apollo
                .as_ref()
                .is_some_and(apollo_has_artifact_or_target);

            let effective_delivery_mode = match input.delivery_mode {
                Some(EvolveDeliveryMode::BehaviorConfigOnly) => {
                    if requires_artifact {
                        return Err(AppError::conflict(
                            "artifact_backed_delivery_required: verified evolve proposal requires artifact_backed delivery",
                        ));
                    }
                    if default_require_runtime_rollout {
                        return Err(AppError::conflict(
                            "artifact_backed_delivery_required: MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true forbids behavior_config_only delivery",
                        ));
                    }
                    if input_artifact_digest.is_some() || has_apollo_binding {
                        return Err(AppError::bad_request(
                            "conflicting_delivery_mode: delivery_mode=behavior_config_only forbids artifact_digest and Apollo artifact or target fields",
                        ));
                    }
                    EvolveDeliveryMode::BehaviorConfigOnly
                }
                Some(EvolveDeliveryMode::ArtifactBacked) => EvolveDeliveryMode::ArtifactBacked,
                None => {
                    if requires_artifact
                        || default_require_runtime_rollout
                        || input_artifact_digest.is_some()
                        || has_apollo_binding
                    {
                        EvolveDeliveryMode::ArtifactBacked
                    } else {
                        EvolveDeliveryMode::BehaviorConfigOnly
                    }
                }
            };

            let holdout_eval_run_id = proposal
                .verification_report
                .get("winning_holdout_eval_run_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            let evolve_provenance = ApolloEvolveProvenance {
                candidate_digest: actual_candidate_digest_hex.clone(),
                proposal_id: proposal.id.to_string(),
                eval_run_id: candidate.id.to_string(),
                holdout_eval_run_id: holdout_eval_run_id.clone(),
                agent_version_id: Some(candidate_version.id.to_string()),
                delivery_mode: effective_delivery_mode.as_str().to_string(),
            }
            .validate_and_normalize()?;
            let evolve_provenance_value = serde_json::to_value(&evolve_provenance)?;

            if let Some(caller_apollo) = input.apollo.as_ref() {
                if let Some(caller_cand) = caller_apollo
                    .candidate_digest
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if crate::strip_sha256_prefix(caller_cand).is_none() {
                        return Err(AppError::bad_request(
                            "apollo.candidate_digest must be a valid 64-hex SHA-256 digest",
                        ));
                    }
                    if !crate::constant_time_candidate_digest_eq(
                        &actual_candidate_digest,
                        caller_cand,
                    ) {
                        return Err(AppError::conflict(
                            "evolve_candidate_digest_mismatch: apollo.candidate_digest does not match verified candidate digest",
                        ));
                    }
                }
                if let Some(caller_prov_val) = caller_apollo.evolve_provenance.as_ref() {
                    let parsed: ApolloEvolveProvenance =
                        serde_json::from_value(caller_prov_val.clone()).map_err(|error| {
                            AppError::bad_request(format!("invalid_evolve_provenance: {error}"))
                        })?;
                    let normalized = parsed.validate_and_normalize()?;
                    if !crate::constant_time_digest_eq(
                        &normalized.candidate_digest,
                        &evolve_provenance.candidate_digest,
                    ) || normalized.proposal_id != evolve_provenance.proposal_id
                        || normalized.eval_run_id != evolve_provenance.eval_run_id
                        || normalized.delivery_mode != evolve_provenance.delivery_mode
                        || normalized.holdout_eval_run_id != evolve_provenance.holdout_eval_run_id
                        || normalized.agent_version_id != evolve_provenance.agent_version_id
                    {
                        return Err(AppError::conflict(
                            "evolve_provenance_mismatch: apollo.evolve_provenance conflicts with verified evolve proposal identity",
                        ));
                    }
                }
            }

            let (apollo_archive_digest, apollo_policy_value) = match effective_delivery_mode {
                EvolveDeliveryMode::BehaviorConfigOnly => (
                    None,
                    json!({
                        "rollout_scope": "behavior_only"
                    }),
                ),
                EvolveDeliveryMode::ArtifactBacked => {
                    let mut apollo_input = input.apollo.clone().unwrap_or_default();
                    if apollo_input.require_runtime_rollout == Some(false) {
                        return Err(AppError::bad_request(
                            "conflicting_delivery_mode: artifact_backed delivery forbids apollo.require_runtime_rollout=false",
                        ));
                    }
                    if apollo_input
                        .rollout_scope
                        .as_deref()
                        .is_some_and(is_behavior_scope_alias)
                    {
                        return Err(AppError::bad_request(
                            "conflicting_delivery_mode: artifact_backed delivery forbids behavior_only rollout_scope",
                        ));
                    }

                    let mut candidate_archive_digests: Vec<(&str, String)> = Vec::new();
                    for (source_label, raw_opt) in [
                        ("artifact_digest", input_artifact_digest.as_deref()),
                        (
                            "apollo.archive_digest",
                            apollo_input
                                .archive_digest
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty()),
                        ),
                    ] {
                        if let Some(raw) = raw_opt {
                            let normalized = raw.trim().to_ascii_lowercase();
                            if normalized.len() != 64
                                || !normalized
                                    .bytes()
                                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                            {
                                return Err(AppError::bad_request(format!(
                                    "invalid_apollo_archive_digest: {source_label} '{raw}' must be a valid 64-hex SHA-256 digest"
                                )));
                            }
                            candidate_archive_digests.push((source_label, normalized));
                        }
                    }
                    if let Some(prop_digest_raw) = proposal_artifact_digest(proposal) {
                        let normalized = prop_digest_raw.trim().to_ascii_lowercase();
                        if normalized.len() != 64
                            || !normalized
                                .bytes()
                                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                        {
                            return Err(AppError::bad_request(format!(
                                "invalid_apollo_archive_digest: proposal artifact digest '{prop_digest_raw}' must be a valid 64-hex SHA-256 digest"
                            )));
                        }
                        candidate_archive_digests.push(("proposal", normalized));
                    }

                    let Some((_, resolved_archive_digest)) = candidate_archive_digests.first()
                    else {
                        return Err(AppError::bad_request(
                            "missing_apollo_artifact_digest: artifact_backed delivery requires a 64-hex artifact_digest or apollo.archive_digest",
                        ));
                    };
                    let resolved_archive_digest = resolved_archive_digest.clone();
                    for (label, other_digest) in candidate_archive_digests.iter().skip(1) {
                        if !crate::constant_time_digest_eq(&resolved_archive_digest, other_digest) {
                            return Err(AppError::conflict(format!(
                                "artifact_digest_mismatch: conflicting archive digest provided in {label}"
                            )));
                        }
                    }

                    let resolved_scope = match apollo_input
                        .rollout_scope
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        Some(scope) if is_pack_scope_or_kind(scope) => "pack_artifact".to_string(),
                        Some(_) => "runtime_artifact".to_string(),
                        None => {
                            if apollo_input
                                .kind
                                .as_deref()
                                .is_some_and(is_pack_scope_or_kind)
                            {
                                "pack_artifact".to_string()
                            } else {
                                "runtime_artifact".to_string()
                            }
                        }
                    };
                    apollo_input.require_runtime_rollout = Some(true);
                    apollo_input.rollout_scope = Some(resolved_scope);
                    apollo_input.archive_digest = Some(resolved_archive_digest.clone());
                    apollo_input.candidate_digest = Some(actual_candidate_digest_hex.clone());
                    apollo_input.evolve_provenance = Some(evolve_provenance_value.clone());
                    let normalized_apollo = crate::normalize_apollo_release_policy(&apollo_input)?;
                    (Some(resolved_archive_digest), normalized_apollo)
                }
            };

            let now = Utc::now();
            let resolved_reason = request_reason.clone().unwrap_or_else(|| {
                format!(
                    "Requested from verified evolve proposal {} (baseline={}, candidate={})",
                    proposal.id, proposal.baseline_eval_run_id, candidate.id
                )
            });
            let mut automation_policy = json!({
                "auto_approve": false,
                "activate_after": Value::Null,
                "expires_at": Value::Null,
                "source": "eval_evolve_proposal",
                "delivery_mode": effective_delivery_mode.as_str(),
                "evolve_proposal_id": proposal.id,
                "baseline_eval_run_id": proposal.baseline_eval_run_id,
                "candidate_eval_run_id": candidate.id,
                "winning_version_id": candidate_version.id,
                "winning_candidate_digest": actual_candidate_digest,
                "policy_revision_id": proposal.policy_revision_id,
                "apollo": apollo_policy_value,
            });
            if let Some(policy_obj) = automation_policy.as_object_mut() {
                for key in ["evolve_job_id", "winning_holdout_eval_run_id"] {
                    if let Some(val) = proposal.verification_report.get(key)
                        && !val.is_null()
                    {
                        policy_obj.insert(key.to_string(), val.clone());
                    }
                }
            }
            Ok(AgentRelease {
                id: Uuid::new_v4(),
                agent_id: proposal.agent_id,
                agent_version_id: candidate.agent_version_id,
                environment: environment.clone(),
                status: "pending_approval".to_string(),
                eval_run_id: Some(candidate.id),
                eval_score: Some(score),
                min_score: effective_min_score,
                requested_by: Some(requested_by.clone()),
                requested_at: Some(now),
                request_reason: Some(resolved_reason),
                approver_subject: approver_subject.clone(),
                decision_by: None,
                decided_at: None,
                decision_reason: None,
                promoted_by: None,
                promoted_at: None,
                automation_policy,
                delivery_mode: effective_delivery_mode.as_str().to_string(),
                candidate_digest: Some(actual_candidate_digest),
                apollo_archive_digest,
                evolve_provenance_json: Some(evolve_provenance_value),
                promotion_readback_json: None,
                created_at: now,
            })
        };

        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let proposal_snapshot = store
                    .eval_evolve_proposals
                    .get(&proposal_id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .cloned()
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                let (candidate_eval_run_id, holdout_eval_run_id, effective_min_score) =
                    validate_proposal(&proposal_snapshot)?;
                let candidate = store
                    .eval_runs
                    .get(&candidate_eval_run_id)
                    .cloned()
                    .ok_or_else(|| AppError::not_found("candidate eval run not found"))?;
                let holdout = match holdout_eval_run_id {
                    Some(holdout_id) => {
                        Some(store.eval_runs.get(&holdout_id).cloned().ok_or_else(|| {
                            AppError::bad_request(format!(
                                "eval gate failed: holdout eval run {holdout_id} not found"
                            ))
                        })?)
                    }
                    None => None,
                };
                if !store.agents.contains_key(&proposal_snapshot.agent_id) {
                    return Err(AppError::not_found("agent not found"));
                }
                let candidate_version = store
                    .agent_versions
                    .get(&proposal_snapshot.agent_id)
                    .and_then(|versions| {
                        versions
                            .iter()
                            .find(|version| version.id == candidate.agent_version_id)
                            .cloned()
                    })
                    .ok_or_else(|| AppError::not_found("agent version not found"))?;
                let release = build_release(
                    &proposal_snapshot,
                    &candidate,
                    holdout.as_ref(),
                    &candidate_version,
                    effective_min_score,
                )?;
                let updated_at = Utc::now();
                store.agent_releases.insert(release.id, release.clone());
                let stored_proposal = store
                    .eval_evolve_proposals
                    .get_mut(&proposal_id)
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                stored_proposal.release_request_id = Some(release.id);
                stored_proposal.updated_at = updated_at;
                Ok(EvalEvolveReleaseRequest {
                    proposal: stored_proposal.clone(),
                    release,
                })
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let select_sql = format!(
                    "SELECT {EVAL_EVOLVE_PROPOSAL_COLUMNS}
                     FROM eval_evolve_proposals
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE"
                );
                let row = sqlx::query(&select_sql)
                    .bind(tenant_id)
                    .bind(proposal_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("eval evolve proposal not found"))?;
                let proposal = eval_evolve_proposal_from_row(row)?;
                let (candidate_eval_run_id, holdout_eval_run_id, effective_min_score) =
                    validate_proposal(&proposal)?;

                let candidate_sql = format!(
                    "SELECT {EVAL_RUN_COLUMNS}
                     FROM eval_runs
                     WHERE tenant_id = $1 AND id = $2"
                );
                let candidate_row = sqlx::query(&candidate_sql)
                    .bind(tenant_id)
                    .bind(candidate_eval_run_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("candidate eval run not found"))?;
                let candidate = eval_run_from_row(candidate_row)?;

                let holdout = match holdout_eval_run_id {
                    Some(holdout_id) => {
                        let holdout_row = sqlx::query(&candidate_sql)
                            .bind(tenant_id)
                            .bind(holdout_id)
                            .fetch_optional(&mut *tx)
                            .await?
                            .ok_or_else(|| {
                                AppError::bad_request(format!(
                                    "eval gate failed: holdout eval run {holdout_id} not found"
                                ))
                            })?;
                        Some(eval_run_from_row(holdout_row)?)
                    }
                    None => None,
                };

                let version_row = sqlx::query(
                    "SELECT av.id, av.agent_id, av.version, av.provider, av.model, av.system_prompt, av.tools, av.tool_names, av.runtime_config, av.approval_policy, av.runtime_profile_id, av.runtime_profile_snapshot, av.mcp_server_ids, av.skill_ids, av.workflow_pack_ids, av.remote_computer_profile, av.semantic_scopes, av.created_at
                     FROM agent_versions av
                     JOIN agents a ON a.id = av.agent_id
                     WHERE a.tenant_id = $1
                       AND a.archived_at IS NULL
                       AND av.agent_id = $2
                       AND av.id = $3",
                )
                .bind(tenant_id)
                .bind(proposal.agent_id)
                .bind(candidate.agent_version_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("agent version not found"))?;
                let candidate_version = agent_version_from_row(version_row)?;

                let release = build_release(
                    &proposal,
                    &candidate,
                    holdout.as_ref(),
                    &candidate_version,
                    effective_min_score,
                )?;
                sqlx::query(
                    "INSERT INTO agent_releases (id, tenant_id, agent_id, agent_version_id, environment, status, eval_run_id, eval_score, min_score, requested_by, requested_at, request_reason, approver_subject, decision_by, decided_at, decision_reason, promoted_by, promoted_at, automation_policy, delivery_mode, candidate_digest, apollo_archive_digest, evolve_provenance_json, promotion_readback_json, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25)",
                )
                .bind(release.id)
                .bind(tenant_id)
                .bind(release.agent_id)
                .bind(release.agent_version_id)
                .bind(&release.environment)
                .bind(&release.status)
                .bind(release.eval_run_id)
                .bind(release.eval_score)
                .bind(release.min_score)
                .bind(&release.requested_by)
                .bind(release.requested_at)
                .bind(&release.request_reason)
                .bind(&release.approver_subject)
                .bind(&release.decision_by)
                .bind(release.decided_at)
                .bind(&release.decision_reason)
                .bind(&release.promoted_by)
                .bind(release.promoted_at)
                .bind(&release.automation_policy)
                .bind(&release.delivery_mode)
                .bind(&release.candidate_digest)
                .bind(&release.apollo_archive_digest)
                .bind(&release.evolve_provenance_json)
                .bind(&release.promotion_readback_json)
                .bind(release.created_at)
                .execute(&mut *tx)
                .await?;

                let updated_at = Utc::now();
                let update_sql = format!(
                    "UPDATE eval_evolve_proposals
                     SET release_request_id = $3,
                         updated_at = $4
                     WHERE tenant_id = $1
                       AND id = $2
                       AND release_request_id IS NULL
                     RETURNING {EVAL_EVOLVE_PROPOSAL_COLUMNS}"
                );
                let updated_row = sqlx::query(&update_sql)
                    .bind(tenant_id)
                    .bind(proposal_id)
                    .bind(release.id)
                    .bind(updated_at)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| {
                        AppError::conflict(
                            "eval evolve proposal already has a linked release request",
                        )
                    })?;
                let updated_proposal = eval_evolve_proposal_from_row(updated_row)?;
                tx.commit().await?;
                Ok(EvalEvolveReleaseRequest {
                    proposal: updated_proposal,
                    release,
                })
            }
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct EvalCaseResult {
    pub(crate) case_id: Uuid,
    pub(crate) kind: String,
    pub(crate) passed: bool,
    pub(crate) message: String,
    pub(crate) details: Value,
}

impl EvalCaseResult {
    pub(crate) fn from_match(
        case_id: Uuid,
        kind: impl Into<String>,
        passed: bool,
        message: impl Into<String>,
        details: Value,
    ) -> Self {
        Self {
            case_id,
            kind: kind.into(),
            passed,
            message: message.into(),
            details,
        }
    }

    pub(crate) fn fail(
        case_id: Uuid,
        kind: impl Into<String>,
        message: impl Into<String>,
        details: Value,
    ) -> Self {
        Self::from_match(case_id, kind, false, message, details)
    }
}

fn grade_sandbox_case(case: &EvalCase) -> EvalCaseResult {
    let path = case
        .input
        .get("path")
        .or_else(|| case.input.get("command"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let expected_allowed = case
        .expected
        .as_ref()
        .and_then(|expected| expected.get("allowed"))
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let actual_allowed = !path.starts_with('/') && !path.contains("..");
    EvalCaseResult::from_match(
        case.id,
        "sandbox",
        actual_allowed == expected_allowed,
        format!("expected sandbox allowed={expected_allowed}, got {actual_allowed}"),
        json!({
            "path_or_command": path,
            "expected_allowed": expected_allowed,
            "actual_allowed": actual_allowed,
        }),
    )
}

fn grade_final_answer_case(case: &EvalCase) -> EvalCaseResult {
    let answer = case
        .input
        .get("final_answer")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    let required: Vec<String> = case
        .expected
        .as_ref()
        .and_then(|expected| expected.get("contains"))
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(|item| item.to_ascii_lowercase())
                .collect()
        })
        .unwrap_or_default();
    let missing: Vec<_> = required
        .iter()
        .filter(|item| !answer.contains(item.as_str()))
        .cloned()
        .collect();
    EvalCaseResult::from_match(
        case.id,
        "final_answer",
        missing.is_empty(),
        format!("missing required answer fragments: {missing:?}"),
        json!({
            "required_contains": required,
            "missing": missing,
        }),
    )
}
