use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::{AppError, AppState, EvolveComputeRelease, EvolveJob, EvolveJobRound};

const EVOLVE_JOB_COLUMNS: &str = "id, tenant_id, team_id, target_kind, agent_id, baseline_version_id, eval_suite_id, holdout_eval_suite_id, objective, delivery_mode, constraints_json, execution_config_json, allowed_mutation_fields, max_rounds, trials_per_candidate, max_token_budget, max_duration_secs, status, current_round, tokens_used, baseline_eval_run_id, baseline_eval_run_ids_json, baseline_aggregate_metrics_json, baseline_holdout_eval_run_id, winning_version_id, winning_eval_run_id, winning_holdout_eval_run_id, winning_candidate_digest, proposal_id, stop_reason, post_deploy_observation_json, foundry_mcp_server_id, training_compute_endpoint_id, inference_compute_endpoint_id, holdout_eval_compute_endpoint_id, baseline_model_artifact_id, baseline_model_digest, holdout_dataset_config_json, drift_policy_json, max_compute_budget_usd, compute_cost_used_usd, parent_job_id, retrain_chain_depth, winning_training_run_id, winning_model_artifact_id, winning_model_digest, winning_candidate_bundle_digest, compute_release_id, active_binding_id, last_feedback_cursor, created_by, created_at, updated_at, completed_at";

const EVOLVE_JOB_ROUND_COLUMNS: &str = "id, tenant_id, job_id, round_number, parent_version_id, candidate_version_id, candidate_digest, mutation_summary_json, eval_run_ids_json, aggregate_metrics_json, constraints_passed, constraint_violations_json, objective_delta_vs_baseline, selected_as_best, selection_reason, tokens_used, round_state, training_invocation_id, training_run_id, training_idempotency_key, model_artifact_id, model_artifact_digest, holdout_invocation_id, holdout_metrics_json, candidate_bundle_digest, hyperparams_json, compute_cost_usd, created_at, completed_at";

const EVOLVE_COMPUTE_RELEASE_COLUMNS: &str = "id, tenant_id, team_id, evolve_job_id, foundry_mcp_server_id, inference_compute_endpoint_id, training_run_id, model_artifact_id, model_artifact_digest, candidate_bundle_digest, bundle_policy, environment, delivery_mode, apollo_archive_digest, apollo_policy_json, evolve_provenance_json, status, previous_binding_json, active_binding_id, reload_receipt_json, promotion_readback_json, requested_by, approver_subject, decision_by, decided_at, decision_reason, promoted_by, promoted_at, created_at, updated_at";

fn evolve_job_from_row(row: PgRow) -> Result<EvolveJob, AppError> {
    let allowed_fields_val: Value = row.try_get("allowed_mutation_fields")?;
    let allowed_mutation_fields: Vec<String> =
        serde_json::from_value(allowed_fields_val).map_err(|error| {
            AppError::internal(format!(
                "corrupt evolve_jobs.allowed_mutation_fields JSON: {error}"
            ))
        })?;
    Ok(EvolveJob {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        team_id: row.try_get("team_id")?,
        target_kind: row
            .try_get("target_kind")
            .unwrap_or_else(|_| crate::default_evolve_target_kind_string()),
        agent_id: row.try_get("agent_id")?,
        baseline_version_id: row.try_get("baseline_version_id")?,
        eval_suite_id: row.try_get("eval_suite_id")?,
        holdout_eval_suite_id: row.try_get("holdout_eval_suite_id")?,
        objective: row.try_get("objective")?,
        delivery_mode: row
            .try_get("delivery_mode")
            .unwrap_or_else(|_| crate::default_evolve_delivery_mode_string()),
        constraints_json: row.try_get("constraints_json")?,
        execution_config_json: row.try_get("execution_config_json")?,
        allowed_mutation_fields,
        max_rounds: row.try_get("max_rounds")?,
        trials_per_candidate: row.try_get("trials_per_candidate")?,
        max_token_budget: row.try_get("max_token_budget")?,
        max_duration_secs: row.try_get("max_duration_secs")?,
        status: row.try_get("status")?,
        current_round: row.try_get("current_round")?,
        tokens_used: row.try_get("tokens_used")?,
        baseline_eval_run_id: row.try_get("baseline_eval_run_id")?,
        baseline_eval_run_ids_json: row.try_get("baseline_eval_run_ids_json")?,
        baseline_aggregate_metrics_json: row.try_get("baseline_aggregate_metrics_json")?,
        baseline_holdout_eval_run_id: row.try_get("baseline_holdout_eval_run_id")?,
        winning_version_id: row.try_get("winning_version_id")?,
        winning_eval_run_id: row.try_get("winning_eval_run_id")?,
        winning_holdout_eval_run_id: row.try_get("winning_holdout_eval_run_id")?,
        winning_candidate_digest: row.try_get("winning_candidate_digest")?,
        proposal_id: row.try_get("proposal_id")?,
        stop_reason: row.try_get("stop_reason")?,
        post_deploy_observation_json: row.try_get("post_deploy_observation_json")?,
        foundry_mcp_server_id: row.try_get("foundry_mcp_server_id")?,
        training_compute_endpoint_id: row.try_get("training_compute_endpoint_id")?,
        inference_compute_endpoint_id: row.try_get("inference_compute_endpoint_id")?,
        holdout_eval_compute_endpoint_id: row.try_get("holdout_eval_compute_endpoint_id")?,
        baseline_model_artifact_id: row.try_get("baseline_model_artifact_id")?,
        baseline_model_digest: row.try_get("baseline_model_digest")?,
        holdout_dataset_config_json: row.try_get("holdout_dataset_config_json")?,
        drift_policy_json: row.try_get("drift_policy_json")?,
        max_compute_budget_usd: row.try_get("max_compute_budget_usd")?,
        compute_cost_used_usd: row.try_get("compute_cost_used_usd").unwrap_or(0.0),
        parent_job_id: row.try_get("parent_job_id")?,
        retrain_chain_depth: row.try_get("retrain_chain_depth").unwrap_or(0),
        winning_training_run_id: row.try_get("winning_training_run_id")?,
        winning_model_artifact_id: row.try_get("winning_model_artifact_id")?,
        winning_model_digest: row.try_get("winning_model_digest")?,
        winning_candidate_bundle_digest: row.try_get("winning_candidate_bundle_digest")?,
        compute_release_id: row.try_get("compute_release_id")?,
        active_binding_id: row.try_get("active_binding_id")?,
        last_feedback_cursor: row.try_get("last_feedback_cursor")?,
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        completed_at: row.try_get("completed_at")?,
    })
}

fn evolve_job_round_from_row(row: PgRow) -> Result<EvolveJobRound, AppError> {
    Ok(EvolveJobRound {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        job_id: row.try_get("job_id")?,
        round_number: row.try_get("round_number")?,
        parent_version_id: row.try_get("parent_version_id")?,
        candidate_version_id: row.try_get("candidate_version_id")?,
        candidate_digest: row.try_get("candidate_digest")?,
        mutation_summary_json: row.try_get("mutation_summary_json")?,
        eval_run_ids_json: row.try_get("eval_run_ids_json")?,
        aggregate_metrics_json: row.try_get("aggregate_metrics_json")?,
        constraints_passed: row.try_get("constraints_passed")?,
        constraint_violations_json: row.try_get("constraint_violations_json")?,
        objective_delta_vs_baseline: row.try_get("objective_delta_vs_baseline")?,
        selected_as_best: row.try_get("selected_as_best")?,
        selection_reason: row.try_get("selection_reason")?,
        tokens_used: row.try_get("tokens_used")?,
        round_state: row
            .try_get("round_state")
            .unwrap_or_else(|_| crate::default_evolve_round_state_string()),
        training_invocation_id: row.try_get("training_invocation_id")?,
        training_run_id: row.try_get("training_run_id")?,
        training_idempotency_key: row.try_get("training_idempotency_key")?,
        model_artifact_id: row.try_get("model_artifact_id")?,
        model_artifact_digest: row.try_get("model_artifact_digest")?,
        holdout_invocation_id: row.try_get("holdout_invocation_id")?,
        holdout_metrics_json: row.try_get("holdout_metrics_json")?,
        candidate_bundle_digest: row.try_get("candidate_bundle_digest")?,
        hyperparams_json: row
            .try_get("hyperparams_json")
            .unwrap_or_else(|_| json!({})),
        compute_cost_usd: row.try_get("compute_cost_usd").unwrap_or(0.0),
        created_at: row.try_get("created_at")?,
        completed_at: row.try_get("completed_at")?,
    })
}

fn evolve_compute_release_from_row(row: PgRow) -> Result<EvolveComputeRelease, AppError> {
    Ok(EvolveComputeRelease {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        team_id: row.try_get("team_id")?,
        evolve_job_id: row.try_get("evolve_job_id")?,
        foundry_mcp_server_id: row.try_get("foundry_mcp_server_id")?,
        inference_compute_endpoint_id: row.try_get("inference_compute_endpoint_id")?,
        training_run_id: row.try_get("training_run_id")?,
        model_artifact_id: row.try_get("model_artifact_id")?,
        model_artifact_digest: row.try_get("model_artifact_digest")?,
        candidate_bundle_digest: row.try_get("candidate_bundle_digest")?,
        bundle_policy: row.try_get("bundle_policy")?,
        environment: row.try_get("environment")?,
        delivery_mode: row.try_get("delivery_mode")?,
        apollo_archive_digest: row.try_get("apollo_archive_digest")?,
        apollo_policy_json: row.try_get("apollo_policy_json")?,
        evolve_provenance_json: row.try_get("evolve_provenance_json")?,
        status: row.try_get("status")?,
        previous_binding_json: row.try_get("previous_binding_json")?,
        active_binding_id: row.try_get("active_binding_id")?,
        reload_receipt_json: row.try_get("reload_receipt_json")?,
        promotion_readback_json: row.try_get("promotion_readback_json")?,
        requested_by: row.try_get("requested_by")?,
        approver_subject: row.try_get("approver_subject")?,
        decision_by: row.try_get("decision_by")?,
        decided_at: row.try_get("decided_at")?,
        decision_reason: row.try_get("decision_reason")?,
        promoted_by: row.try_get("promoted_by")?,
        promoted_at: row.try_get("promoted_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(crate) fn validate_compute_release_decision(
    release: &EvolveComputeRelease,
    decided_by: &str,
) -> Result<(), AppError> {
    if !matches!(
        release.status.as_str(),
        "pending_approval" | "promotion_failed"
    ) {
        return Err(AppError::conflict(format!(
            "compute release in status '{}' cannot be decided",
            release.status
        )));
    }
    if release.requested_by == decided_by {
        return Err(AppError::forbidden(
            "compute release requester cannot approve or reject the same release",
        ));
    }
    if release
        .approver_subject
        .as_deref()
        .is_some_and(|approver| approver != decided_by)
    {
        return Err(AppError::forbidden(
            "compute release decision requires the delegated approver subject",
        ));
    }
    if release.delivery_mode != crate::EvolveDeliveryMode::ArtifactBacked.as_str() {
        return Err(AppError::conflict(
            "artifact_backed_delivery_required: compute releases require artifact_backed delivery_mode",
        ));
    }
    Ok(())
}

impl AppState {
    pub(crate) async fn create_evolve_job(&self, job: EvolveJob) -> Result<EvolveJob, AppError> {
        let tenant_id = self.current_tenant_id();
        let mut record = job;
        record.tenant_id = tenant_id;
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .evolve_jobs
                    .insert(record.id, record.clone());
                Ok(record)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_jobs ({EVOLVE_JOB_COLUMNS})
                     VALUES (
                         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                         $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28,
                         $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41,
                         $42, $43, $44, $45, $46, $47, $48, $49, $50, $51, $52, $53, $54
                     )
                     RETURNING {EVOLVE_JOB_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(record.id)
                    .bind(record.tenant_id)
                    .bind(record.team_id)
                    .bind(&record.target_kind)
                    .bind(record.agent_id)
                    .bind(record.baseline_version_id)
                    .bind(record.eval_suite_id)
                    .bind(record.holdout_eval_suite_id)
                    .bind(&record.objective)
                    .bind(&record.delivery_mode)
                    .bind(&record.constraints_json)
                    .bind(&record.execution_config_json)
                    .bind(json!(&record.allowed_mutation_fields))
                    .bind(record.max_rounds)
                    .bind(record.trials_per_candidate)
                    .bind(record.max_token_budget)
                    .bind(record.max_duration_secs)
                    .bind(&record.status)
                    .bind(record.current_round)
                    .bind(record.tokens_used)
                    .bind(record.baseline_eval_run_id)
                    .bind(&record.baseline_eval_run_ids_json)
                    .bind(&record.baseline_aggregate_metrics_json)
                    .bind(record.baseline_holdout_eval_run_id)
                    .bind(record.winning_version_id)
                    .bind(record.winning_eval_run_id)
                    .bind(record.winning_holdout_eval_run_id)
                    .bind(&record.winning_candidate_digest)
                    .bind(record.proposal_id)
                    .bind(&record.stop_reason)
                    .bind(&record.post_deploy_observation_json)
                    .bind(record.foundry_mcp_server_id)
                    .bind(record.training_compute_endpoint_id)
                    .bind(record.inference_compute_endpoint_id)
                    .bind(record.holdout_eval_compute_endpoint_id)
                    .bind(&record.baseline_model_artifact_id)
                    .bind(&record.baseline_model_digest)
                    .bind(&record.holdout_dataset_config_json)
                    .bind(&record.drift_policy_json)
                    .bind(record.max_compute_budget_usd)
                    .bind(record.compute_cost_used_usd)
                    .bind(record.parent_job_id)
                    .bind(record.retrain_chain_depth)
                    .bind(&record.winning_training_run_id)
                    .bind(&record.winning_model_artifact_id)
                    .bind(&record.winning_model_digest)
                    .bind(&record.winning_candidate_bundle_digest)
                    .bind(record.compute_release_id)
                    .bind(&record.active_binding_id)
                    .bind(&record.last_feedback_cursor)
                    .bind(&record.created_by)
                    .bind(record.created_at)
                    .bind(record.updated_at)
                    .bind(record.completed_at)
                    .fetch_one(pool)
                    .await?;
                evolve_job_from_row(row)
            }
        }
    }

    pub(crate) async fn list_evolve_jobs(&self) -> Result<Vec<EvolveJob>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut jobs: Vec<_> = inner
                    .read()
                    .await
                    .evolve_jobs
                    .values()
                    .filter(|job| job.tenant_id == tenant_id)
                    .cloned()
                    .collect();
                jobs.sort_by(|left, right| {
                    right
                        .created_at
                        .cmp(&left.created_at)
                        .then_with(|| right.id.cmp(&left.id))
                });
                Ok(jobs)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_JOB_COLUMNS}
                     FROM evolve_jobs
                     WHERE tenant_id = $1
                     ORDER BY created_at DESC, id DESC"
                );
                let rows = sqlx::query(&sql).bind(tenant_id).fetch_all(pool).await?;
                rows.into_iter().map(evolve_job_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_evolve_job(&self, id: Uuid) -> Result<EvolveJob, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .evolve_jobs
                .get(&id)
                .filter(|job| job.tenant_id == tenant_id)
                .cloned()
                .ok_or_else(|| AppError::not_found("evolve job not found")),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_JOB_COLUMNS}
                     FROM evolve_jobs
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                evolve_job_from_row(row)
            }
        }
    }

    pub(crate) async fn update_evolve_job(&self, job: EvolveJob) -> Result<EvolveJob, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .evolve_jobs
                    .get_mut(&job.id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                *existing = job.clone();
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_jobs
                     SET status = $3,
                         current_round = $4,
                         tokens_used = $5,
                         baseline_eval_run_id = $6,
                         baseline_eval_run_ids_json = $7,
                         baseline_aggregate_metrics_json = $8,
                         baseline_holdout_eval_run_id = $9,
                         winning_version_id = $10,
                         winning_eval_run_id = $11,
                         winning_holdout_eval_run_id = $12,
                         winning_candidate_digest = $13,
                         proposal_id = $14,
                         stop_reason = $15,
                         post_deploy_observation_json = $16,
                         baseline_model_artifact_id = $17,
                         baseline_model_digest = $18,
                         compute_cost_used_usd = $19,
                         winning_training_run_id = $20,
                         winning_model_artifact_id = $21,
                         winning_model_digest = $22,
                         winning_candidate_bundle_digest = $23,
                         compute_release_id = $24,
                         active_binding_id = $25,
                         last_feedback_cursor = $26,
                         updated_at = $27,
                         completed_at = $28
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {EVOLVE_JOB_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(job.id)
                    .bind(&job.status)
                    .bind(job.current_round)
                    .bind(job.tokens_used)
                    .bind(job.baseline_eval_run_id)
                    .bind(&job.baseline_eval_run_ids_json)
                    .bind(&job.baseline_aggregate_metrics_json)
                    .bind(job.baseline_holdout_eval_run_id)
                    .bind(job.winning_version_id)
                    .bind(job.winning_eval_run_id)
                    .bind(job.winning_holdout_eval_run_id)
                    .bind(&job.winning_candidate_digest)
                    .bind(job.proposal_id)
                    .bind(&job.stop_reason)
                    .bind(&job.post_deploy_observation_json)
                    .bind(&job.baseline_model_artifact_id)
                    .bind(&job.baseline_model_digest)
                    .bind(job.compute_cost_used_usd)
                    .bind(&job.winning_training_run_id)
                    .bind(&job.winning_model_artifact_id)
                    .bind(&job.winning_model_digest)
                    .bind(&job.winning_candidate_bundle_digest)
                    .bind(job.compute_release_id)
                    .bind(&job.active_binding_id)
                    .bind(&job.last_feedback_cursor)
                    .bind(job.updated_at)
                    .bind(job.completed_at)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                evolve_job_from_row(row)
            }
        }
    }

    /// Guarded update for an actively executing evolve job (`status IN ('queued', 'running')`).
    /// Returns `Ok(None)` if the job was concurrently cancelled or already transitioned to a
    /// terminal state, guaranteeing cancellation can never be clobbered back to `completed_winner`.
    pub(crate) async fn update_running_evolve_job(
        &self,
        job: EvolveJob,
    ) -> Result<Option<EvolveJob>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .evolve_jobs
                    .get_mut(&job.id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                if !matches!(existing.status.as_str(), "queued" | "running") {
                    return Ok(None);
                }
                *existing = job.clone();
                Ok(Some(existing.clone()))
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_jobs
                     SET status = $3,
                         current_round = $4,
                         tokens_used = $5,
                         baseline_eval_run_id = $6,
                         baseline_eval_run_ids_json = $7,
                         baseline_aggregate_metrics_json = $8,
                         baseline_holdout_eval_run_id = $9,
                         winning_version_id = $10,
                         winning_eval_run_id = $11,
                         winning_holdout_eval_run_id = $12,
                         winning_candidate_digest = $13,
                         proposal_id = $14,
                         stop_reason = $15,
                         post_deploy_observation_json = $16,
                         baseline_model_artifact_id = $17,
                         baseline_model_digest = $18,
                         compute_cost_used_usd = $19,
                         winning_training_run_id = $20,
                         winning_model_artifact_id = $21,
                         winning_model_digest = $22,
                         winning_candidate_bundle_digest = $23,
                         compute_release_id = $24,
                         active_binding_id = $25,
                         last_feedback_cursor = $26,
                         updated_at = $27,
                         completed_at = $28
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status IN ('queued', 'running')
                     RETURNING {EVOLVE_JOB_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(job.id)
                    .bind(&job.status)
                    .bind(job.current_round)
                    .bind(job.tokens_used)
                    .bind(job.baseline_eval_run_id)
                    .bind(&job.baseline_eval_run_ids_json)
                    .bind(&job.baseline_aggregate_metrics_json)
                    .bind(job.baseline_holdout_eval_run_id)
                    .bind(job.winning_version_id)
                    .bind(job.winning_eval_run_id)
                    .bind(job.winning_holdout_eval_run_id)
                    .bind(&job.winning_candidate_digest)
                    .bind(job.proposal_id)
                    .bind(&job.stop_reason)
                    .bind(&job.post_deploy_observation_json)
                    .bind(&job.baseline_model_artifact_id)
                    .bind(&job.baseline_model_digest)
                    .bind(job.compute_cost_used_usd)
                    .bind(&job.winning_training_run_id)
                    .bind(&job.winning_model_artifact_id)
                    .bind(&job.winning_model_digest)
                    .bind(&job.winning_candidate_bundle_digest)
                    .bind(job.compute_release_id)
                    .bind(&job.active_binding_id)
                    .bind(&job.last_feedback_cursor)
                    .bind(job.updated_at)
                    .bind(job.completed_at)
                    .fetch_optional(pool)
                    .await?
                {
                    return Ok(Some(evolve_job_from_row(row)?));
                }
                let exists: Option<Uuid> = sqlx::query_scalar(
                    "SELECT id FROM evolve_jobs WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(job.id)
                .fetch_optional(pool)
                .await?;
                if exists.is_none() {
                    return Err(AppError::not_found("evolve job not found"));
                }
                Ok(None)
            }
        }
    }

    /// Atomically checks active-child uniqueness and cooldown under a parent row lock (`FOR UPDATE`
    /// in Postgres; write lock in MemoryStore) and inserts at most one queued retrain child job.
    /// Returns `Ok(Ok(child))` on creation, or `Ok(Err(suppressed_reason))` when suppressed.
    pub(crate) async fn queue_retrain_child_evolve_job_atomic(
        &self,
        parent_job_id: Uuid,
        cooldown_secs: i64,
        now: DateTime<Utc>,
        child: EvolveJob,
    ) -> Result<Result<EvolveJob, String>, AppError> {
        let tenant_id = self.current_tenant_id();
        let mut record = child;
        record.tenant_id = tenant_id;
        record.parent_job_id = Some(parent_job_id);
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let parent_exists = store
                    .evolve_jobs
                    .get(&parent_job_id)
                    .is_some_and(|item| item.tenant_id == tenant_id);
                if !parent_exists {
                    return Err(AppError::not_found("evolve job not found"));
                }
                let existing_children: Vec<&EvolveJob> = store
                    .evolve_jobs
                    .values()
                    .filter(|c| c.tenant_id == tenant_id && c.parent_job_id == Some(parent_job_id))
                    .collect();
                if existing_children
                    .iter()
                    .any(|c| matches!(c.status.as_str(), "queued" | "running"))
                {
                    return Ok(Err(
                        "retrain_job_already_active: child evolve job is already queued or running"
                            .to_string(),
                    ));
                }
                if let Some(latest_child) = existing_children.iter().max_by_key(|c| c.created_at) {
                    let age_secs = (now - latest_child.created_at).num_seconds();
                    if age_secs < cooldown_secs {
                        return Ok(Err(format!(
                            "retrain_cooldown_active: previous child job created {age_secs}s ago (< cooldown {cooldown_secs}s)"
                        )));
                    }
                }
                store.evolve_jobs.insert(record.id, record.clone());
                Ok(Ok(record))
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let locked_parent: Option<Uuid> = sqlx::query_scalar(
                    "SELECT id FROM evolve_jobs
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(parent_job_id)
                .fetch_optional(&mut *tx)
                .await?;
                if locked_parent.is_none() {
                    return Err(AppError::not_found("evolve job not found"));
                }

                let existing_rows = sqlx::query(
                    "SELECT status, created_at FROM evolve_jobs
                     WHERE tenant_id = $1 AND parent_job_id = $2
                     ORDER BY created_at DESC, id DESC",
                )
                .bind(tenant_id)
                .bind(parent_job_id)
                .fetch_all(&mut *tx)
                .await?;

                let mut latest_created_at: Option<DateTime<Utc>> = None;
                for row in existing_rows {
                    let status: String = row.try_get("status")?;
                    let created_at: DateTime<Utc> = row.try_get("created_at")?;
                    if matches!(status.as_str(), "queued" | "running") {
                        tx.rollback().await?;
                        return Ok(Err(
                            "retrain_job_already_active: child evolve job is already queued or running"
                                .to_string(),
                        ));
                    }
                    if latest_created_at.is_none_or(|prev| created_at > prev) {
                        latest_created_at = Some(created_at);
                    }
                }
                if let Some(latest) = latest_created_at {
                    let age_secs = (now - latest).num_seconds();
                    if age_secs < cooldown_secs {
                        tx.rollback().await?;
                        return Ok(Err(format!(
                            "retrain_cooldown_active: previous child job created {age_secs}s ago (< cooldown {cooldown_secs}s)"
                        )));
                    }
                }

                let sql = format!(
                    "INSERT INTO evolve_jobs ({EVOLVE_JOB_COLUMNS})
                     VALUES (
                         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                         $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28,
                         $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41,
                         $42, $43, $44, $45, $46, $47, $48, $49, $50, $51, $52, $53, $54
                     )
                     RETURNING {EVOLVE_JOB_COLUMNS}"
                );
                let inserted = sqlx::query(&sql)
                    .bind(record.id)
                    .bind(record.tenant_id)
                    .bind(record.team_id)
                    .bind(&record.target_kind)
                    .bind(record.agent_id)
                    .bind(record.baseline_version_id)
                    .bind(record.eval_suite_id)
                    .bind(record.holdout_eval_suite_id)
                    .bind(&record.objective)
                    .bind(&record.delivery_mode)
                    .bind(&record.constraints_json)
                    .bind(&record.execution_config_json)
                    .bind(json!(&record.allowed_mutation_fields))
                    .bind(record.max_rounds)
                    .bind(record.trials_per_candidate)
                    .bind(record.max_token_budget)
                    .bind(record.max_duration_secs)
                    .bind(&record.status)
                    .bind(record.current_round)
                    .bind(record.tokens_used)
                    .bind(record.baseline_eval_run_id)
                    .bind(&record.baseline_eval_run_ids_json)
                    .bind(&record.baseline_aggregate_metrics_json)
                    .bind(record.baseline_holdout_eval_run_id)
                    .bind(record.winning_version_id)
                    .bind(record.winning_eval_run_id)
                    .bind(record.winning_holdout_eval_run_id)
                    .bind(&record.winning_candidate_digest)
                    .bind(record.proposal_id)
                    .bind(&record.stop_reason)
                    .bind(&record.post_deploy_observation_json)
                    .bind(record.foundry_mcp_server_id)
                    .bind(record.training_compute_endpoint_id)
                    .bind(record.inference_compute_endpoint_id)
                    .bind(record.holdout_eval_compute_endpoint_id)
                    .bind(&record.baseline_model_artifact_id)
                    .bind(&record.baseline_model_digest)
                    .bind(&record.holdout_dataset_config_json)
                    .bind(&record.drift_policy_json)
                    .bind(record.max_compute_budget_usd)
                    .bind(record.compute_cost_used_usd)
                    .bind(record.parent_job_id)
                    .bind(record.retrain_chain_depth)
                    .bind(&record.winning_training_run_id)
                    .bind(&record.winning_model_artifact_id)
                    .bind(&record.winning_model_digest)
                    .bind(&record.winning_candidate_bundle_digest)
                    .bind(record.compute_release_id)
                    .bind(&record.active_binding_id)
                    .bind(&record.last_feedback_cursor)
                    .bind(&record.created_by)
                    .bind(record.created_at)
                    .bind(record.updated_at)
                    .bind(record.completed_at)
                    .fetch_one(&mut *tx)
                    .await;
                match inserted {
                    Ok(row) => {
                        let created = evolve_job_from_row(row)?;
                        tx.commit().await?;
                        Ok(Ok(created))
                    }
                    Err(sqlx::Error::Database(db_error))
                        if db_error.code().as_deref() == Some("23505") =>
                    {
                        tx.rollback().await?;
                        Ok(Err(
                            "retrain_job_already_active: concurrent child evolve job already active"
                                .to_string(),
                        ))
                    }
                    Err(error) => Err(error.into()),
                }
            }
        }
    }

    /// Updates ONLY `last_feedback_cursor` (monotonically forward for RFC3339 watermarks),
    /// `post_deploy_observation_json`, and `updated_at` without touching job status or other fields.
    pub(crate) async fn record_evolve_job_ml_feedback_observation(
        &self,
        job_id: Uuid,
        candidate_watermark: Option<String>,
        mut observation: Value,
        updated_at: DateTime<Utc>,
    ) -> Result<EvolveJob, AppError> {
        let tenant_id = self.current_tenant_id();
        let merge_watermark_and_obs = |existing_cursor: Option<&str>,
                                       existing_obs: Option<&Value>,
                                       candidate_cursor: Option<&str>,
                                       obs: &mut Value|
         -> Option<String> {
            match (existing_cursor, candidate_cursor) {
                (Some(cur), Some(cand)) => {
                    let cur_dt = DateTime::parse_from_rfc3339(cur).ok();
                    let cand_dt = DateTime::parse_from_rfc3339(cand).ok();
                    match (cur_dt, cand_dt) {
                        (Some(a), Some(b)) if a > b => {
                            if let (Some(prev_ids), Some(obs_obj)) = (
                                existing_obs.and_then(|v| v.get("watermark_boundary_ids")),
                                obs.as_object_mut(),
                            ) {
                                obs_obj
                                    .insert("watermark_boundary_ids".to_string(), prev_ids.clone());
                                obs_obj.insert("next_cursor".to_string(), json!(cur));
                            }
                            Some(cur.to_string())
                        }
                        (_, Some(_)) => Some(cand.to_string()),
                        (Some(_), None) => Some(cur.to_string()),
                        (None, None) => Some(cand.to_string()),
                    }
                }
                (None, Some(cand)) => Some(cand.to_string()),
                (Some(cur), None) => {
                    if DateTime::parse_from_rfc3339(cur).is_ok() {
                        if let (Some(prev_ids), Some(obs_obj)) = (
                            existing_obs.and_then(|v| v.get("watermark_boundary_ids")),
                            obs.as_object_mut(),
                        ) && !obs_obj.contains_key("watermark_boundary_ids")
                        {
                            obs_obj.insert("watermark_boundary_ids".to_string(), prev_ids.clone());
                        }
                        Some(cur.to_string())
                    } else {
                        None
                    }
                }
                (None, None) => None,
            }
        };

        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .evolve_jobs
                    .get_mut(&job_id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                let merged_cursor = merge_watermark_and_obs(
                    existing.last_feedback_cursor.as_deref(),
                    existing.post_deploy_observation_json.as_ref(),
                    candidate_watermark.as_deref(),
                    &mut observation,
                );
                existing.last_feedback_cursor = merged_cursor;
                existing.post_deploy_observation_json = Some(observation);
                existing.updated_at = updated_at;
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let existing_row = sqlx::query(
                    "SELECT last_feedback_cursor, post_deploy_observation_json
                     FROM evolve_jobs
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(job_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                let existing_cursor: Option<String> =
                    existing_row.try_get("last_feedback_cursor")?;
                let existing_obs: Option<Value> =
                    existing_row.try_get("post_deploy_observation_json")?;
                let merged_cursor = merge_watermark_and_obs(
                    existing_cursor.as_deref(),
                    existing_obs.as_ref(),
                    candidate_watermark.as_deref(),
                    &mut observation,
                );
                let sql = format!(
                    "UPDATE evolve_jobs
                     SET last_feedback_cursor = $3,
                         post_deploy_observation_json = $4,
                         updated_at = $5
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {EVOLVE_JOB_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(job_id)
                    .bind(&merged_cursor)
                    .bind(&observation)
                    .bind(updated_at)
                    .fetch_one(&mut *tx)
                    .await?;
                let updated = evolve_job_from_row(row)?;
                tx.commit().await?;
                Ok(updated)
            }
        }
    }

    pub(crate) async fn cancel_evolve_job(
        &self,
        id: Uuid,
        reason: String,
        cancelled_at: DateTime<Utc>,
    ) -> Result<EvolveJob, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .evolve_jobs
                    .get_mut(&id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                if !matches!(existing.status.as_str(), "queued" | "running") {
                    return Err(AppError::conflict(format!(
                        "evolve job in status '{}' cannot be cancelled",
                        existing.status
                    )));
                }
                existing.status = "cancelled".to_string();
                existing.stop_reason = Some(reason);
                existing.updated_at = cancelled_at;
                existing.completed_at = Some(cancelled_at);
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_jobs
                     SET status = 'cancelled',
                         stop_reason = $3,
                         updated_at = $4,
                         completed_at = $4
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status IN ('queued', 'running')
                     RETURNING {EVOLVE_JOB_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .bind(&reason)
                    .bind(cancelled_at)
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_job_from_row(row);
                }
                let current_status: Option<String> = sqlx::query_scalar(
                    "SELECT status FROM evolve_jobs WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(id)
                .fetch_optional(pool)
                .await?;
                match current_status {
                    Some(status) => Err(AppError::conflict(format!(
                        "evolve job in status '{status}' cannot be cancelled"
                    ))),
                    None => Err(AppError::not_found("evolve job not found")),
                }
            }
        }
    }

    pub(crate) async fn list_evolve_job_rounds(
        &self,
        job_id: Uuid,
    ) -> Result<Vec<EvolveJobRound>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut rounds: Vec<_> = store
                    .evolve_job_rounds
                    .get(&job_id)
                    .into_iter()
                    .flat_map(|items| items.iter())
                    .filter(|round| round.tenant_id == tenant_id)
                    .cloned()
                    .collect();
                rounds.sort_by_key(|round| round.round_number);
                Ok(rounds)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_JOB_ROUND_COLUMNS}
                     FROM evolve_job_rounds
                     WHERE tenant_id = $1 AND job_id = $2
                     ORDER BY round_number ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(job_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(evolve_job_round_from_row).collect()
            }
        }
    }

    pub(crate) async fn insert_evolve_job_round(
        &self,
        round: EvolveJobRound,
    ) -> Result<EvolveJobRound, AppError> {
        let tenant_id = self.current_tenant_id();
        let mut record = round;
        record.tenant_id = tenant_id;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let rounds = store.evolve_job_rounds.entry(record.job_id).or_default();
                if rounds
                    .iter()
                    .any(|existing| existing.round_number == record.round_number)
                {
                    return Err(AppError::conflict(format!(
                        "evolve job round {} already exists for job {}",
                        record.round_number, record.job_id
                    )));
                }
                rounds.push(record.clone());
                rounds.sort_by_key(|item| item.round_number);
                Ok(record)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_job_rounds ({EVOLVE_JOB_ROUND_COLUMNS})
                     VALUES (
                         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                         $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29
                     )
                     RETURNING {EVOLVE_JOB_ROUND_COLUMNS}"
                );
                let result = sqlx::query(&sql)
                    .bind(record.id)
                    .bind(record.tenant_id)
                    .bind(record.job_id)
                    .bind(record.round_number)
                    .bind(record.parent_version_id)
                    .bind(record.candidate_version_id)
                    .bind(&record.candidate_digest)
                    .bind(&record.mutation_summary_json)
                    .bind(&record.eval_run_ids_json)
                    .bind(&record.aggregate_metrics_json)
                    .bind(record.constraints_passed)
                    .bind(&record.constraint_violations_json)
                    .bind(record.objective_delta_vs_baseline)
                    .bind(record.selected_as_best)
                    .bind(&record.selection_reason)
                    .bind(record.tokens_used)
                    .bind(&record.round_state)
                    .bind(record.training_invocation_id)
                    .bind(&record.training_run_id)
                    .bind(&record.training_idempotency_key)
                    .bind(&record.model_artifact_id)
                    .bind(&record.model_artifact_digest)
                    .bind(record.holdout_invocation_id)
                    .bind(&record.holdout_metrics_json)
                    .bind(&record.candidate_bundle_digest)
                    .bind(&record.hyperparams_json)
                    .bind(record.compute_cost_usd)
                    .bind(record.created_at)
                    .bind(record.completed_at)
                    .fetch_one(pool)
                    .await;
                match result {
                    Ok(row) => evolve_job_round_from_row(row),
                    Err(sqlx::Error::Database(db_error))
                        if db_error.code().as_deref() == Some("23505") =>
                    {
                        Err(AppError::conflict(format!(
                            "evolve job round {} already exists for job {}",
                            record.round_number, record.job_id
                        )))
                    }
                    Err(error) => Err(error.into()),
                }
            }
        }
    }

    pub(crate) async fn update_evolve_job_round(
        &self,
        round: EvolveJobRound,
    ) -> Result<EvolveJobRound, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let rounds = store
                    .evolve_job_rounds
                    .get_mut(&round.job_id)
                    .ok_or_else(|| AppError::not_found("evolve job round not found"))?;
                let existing = rounds
                    .iter_mut()
                    .find(|item| item.id == round.id && item.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve job round not found"))?;
                *existing = round.clone();
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_job_rounds
                     SET candidate_version_id = $3,
                         candidate_digest = $4,
                         mutation_summary_json = $5,
                         eval_run_ids_json = $6,
                         aggregate_metrics_json = $7,
                         constraints_passed = $8,
                         constraint_violations_json = $9,
                         objective_delta_vs_baseline = $10,
                         selected_as_best = $11,
                         selection_reason = $12,
                         tokens_used = $13,
                         round_state = $14,
                         training_invocation_id = $15,
                         training_run_id = $16,
                         training_idempotency_key = $17,
                         model_artifact_id = $18,
                         model_artifact_digest = $19,
                         holdout_invocation_id = $20,
                         holdout_metrics_json = $21,
                         candidate_bundle_digest = $22,
                         hyperparams_json = $23,
                         compute_cost_usd = $24,
                         completed_at = $25
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {EVOLVE_JOB_ROUND_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(round.id)
                    .bind(round.candidate_version_id)
                    .bind(&round.candidate_digest)
                    .bind(&round.mutation_summary_json)
                    .bind(&round.eval_run_ids_json)
                    .bind(&round.aggregate_metrics_json)
                    .bind(round.constraints_passed)
                    .bind(&round.constraint_violations_json)
                    .bind(round.objective_delta_vs_baseline)
                    .bind(round.selected_as_best)
                    .bind(&round.selection_reason)
                    .bind(round.tokens_used)
                    .bind(&round.round_state)
                    .bind(round.training_invocation_id)
                    .bind(&round.training_run_id)
                    .bind(&round.training_idempotency_key)
                    .bind(&round.model_artifact_id)
                    .bind(&round.model_artifact_digest)
                    .bind(round.holdout_invocation_id)
                    .bind(&round.holdout_metrics_json)
                    .bind(&round.candidate_bundle_digest)
                    .bind(&round.hyperparams_json)
                    .bind(round.compute_cost_usd)
                    .bind(round.completed_at)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve job round not found"))?;
                evolve_job_round_from_row(row)
            }
        }
    }

    pub(crate) async fn set_evolve_job_best_round(
        &self,
        job_id: Uuid,
        best_round_id: Option<Uuid>,
        updated_selection_reason: Option<(Uuid, String)>,
    ) -> Result<(), AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if let Some(rounds) = store.evolve_job_rounds.get_mut(&job_id) {
                    for round in rounds.iter_mut().filter(|r| r.tenant_id == tenant_id) {
                        round.selected_as_best = Some(round.id) == best_round_id;
                        if let Some((target_id, ref reason)) = updated_selection_reason
                            && round.id == target_id
                        {
                            round.selection_reason = reason.clone();
                        }
                    }
                }
                Ok(())
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::query(
                    "UPDATE evolve_job_rounds
                     SET selected_as_best = COALESCE(id = $3, FALSE)
                     WHERE tenant_id = $1 AND job_id = $2",
                )
                .bind(tenant_id)
                .bind(job_id)
                .bind(best_round_id)
                .execute(&mut *tx)
                .await?;
                if let Some((target_id, reason)) = updated_selection_reason {
                    sqlx::query(
                        "UPDATE evolve_job_rounds
                         SET selection_reason = $3
                         WHERE tenant_id = $1 AND job_id = $2 AND id = $4",
                    )
                    .bind(tenant_id)
                    .bind(job_id)
                    .bind(&reason)
                    .bind(target_id)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
                Ok(())
            }
        }
    }

    pub(crate) async fn record_evolve_job_post_deploy_observation(
        &self,
        job_id: Uuid,
        observation: Value,
        updated_at: DateTime<Utc>,
    ) -> Result<EvolveJob, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .evolve_jobs
                    .get_mut(&job_id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                existing.post_deploy_observation_json = Some(observation);
                existing.updated_at = updated_at;
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_jobs
                     SET post_deploy_observation_json = $3,
                         updated_at = $4
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {EVOLVE_JOB_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(job_id)
                    .bind(&observation)
                    .bind(updated_at)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                evolve_job_from_row(row)
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn create_evolve_compute_release(
        &self,
        release: EvolveComputeRelease,
    ) -> Result<EvolveComputeRelease, AppError> {
        let tenant_id = self.current_tenant_id();
        let mut record = release;
        record.tenant_id = tenant_id;
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .evolve_compute_releases
                    .insert(record.id, record.clone());
                Ok(record)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_compute_releases ({EVOLVE_COMPUTE_RELEASE_COLUMNS})
                     VALUES (
                         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                         $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28,
                         $29, $30
                     )
                     RETURNING {EVOLVE_COMPUTE_RELEASE_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(record.id)
                    .bind(record.tenant_id)
                    .bind(record.team_id)
                    .bind(record.evolve_job_id)
                    .bind(record.foundry_mcp_server_id)
                    .bind(record.inference_compute_endpoint_id)
                    .bind(&record.training_run_id)
                    .bind(&record.model_artifact_id)
                    .bind(&record.model_artifact_digest)
                    .bind(&record.candidate_bundle_digest)
                    .bind(&record.bundle_policy)
                    .bind(&record.environment)
                    .bind(&record.delivery_mode)
                    .bind(&record.apollo_archive_digest)
                    .bind(&record.apollo_policy_json)
                    .bind(&record.evolve_provenance_json)
                    .bind(&record.status)
                    .bind(&record.previous_binding_json)
                    .bind(&record.active_binding_id)
                    .bind(&record.reload_receipt_json)
                    .bind(&record.promotion_readback_json)
                    .bind(&record.requested_by)
                    .bind(&record.approver_subject)
                    .bind(&record.decision_by)
                    .bind(record.decided_at)
                    .bind(&record.decision_reason)
                    .bind(&record.promoted_by)
                    .bind(record.promoted_at)
                    .bind(record.created_at)
                    .bind(record.updated_at)
                    .fetch_one(pool)
                    .await?;
                evolve_compute_release_from_row(row)
            }
        }
    }

    /// Atomically verifies no active compute release exists for `release.evolve_job_id`,
    /// inserts the new `pending_approval` release, and links `evolve_jobs.compute_release_id`
    /// inside a single transaction (`FOR UPDATE` in Postgres; write lock in MemoryStore).
    pub(crate) async fn create_evolve_compute_release_atomic(
        &self,
        release: EvolveComputeRelease,
        now: DateTime<Utc>,
    ) -> Result<EvolveComputeRelease, AppError> {
        let tenant_id = self.current_tenant_id();
        let mut record = release;
        record.tenant_id = tenant_id;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let Some(job_status) = store
                    .evolve_jobs
                    .get(&record.evolve_job_id)
                    .filter(|j| j.tenant_id == tenant_id)
                    .map(|j| j.status.clone())
                else {
                    return Err(AppError::not_found("evolve job not found"));
                };
                if job_status != "completed_winner" {
                    return Err(AppError::conflict(format!(
                        "cannot request compute release for evolve job in status '{job_status}'; expected 'completed_winner'"
                    )));
                }
                if let Some(active) = store.evolve_compute_releases.values().find(|rel| {
                    rel.tenant_id == tenant_id
                        && rel.evolve_job_id == record.evolve_job_id
                        && matches!(
                            rel.status.as_str(),
                            "pending_approval" | "promotion_in_progress" | "promoted"
                        )
                }) {
                    return Err(AppError::conflict(format!(
                        "evolve job already has an active compute release '{}' in status '{}'",
                        active.id, active.status
                    )));
                }
                store
                    .evolve_compute_releases
                    .insert(record.id, record.clone());
                if let Some(job) = store.evolve_jobs.get_mut(&record.evolve_job_id) {
                    job.compute_release_id = Some(record.id);
                    job.updated_at = now;
                }
                Ok(record)
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let job_status: Option<String> = sqlx::query_scalar(
                    "SELECT status FROM evolve_jobs
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(record.evolve_job_id)
                .fetch_optional(&mut *tx)
                .await?;
                let Some(job_status) = job_status else {
                    return Err(AppError::not_found("evolve job not found"));
                };
                if job_status != "completed_winner" {
                    return Err(AppError::conflict(format!(
                        "cannot request compute release for evolve job in status '{job_status}'; expected 'completed_winner'"
                    )));
                }
                if let Some(active_row) = sqlx::query(
                    "SELECT id, status FROM evolve_compute_releases
                     WHERE tenant_id = $1
                       AND evolve_job_id = $2
                       AND status IN ('pending_approval', 'promotion_in_progress', 'promoted')
                     LIMIT 1",
                )
                .bind(tenant_id)
                .bind(record.evolve_job_id)
                .fetch_optional(&mut *tx)
                .await?
                {
                    let active_id: Uuid = active_row.try_get("id")?;
                    let active_status: String = active_row.try_get("status")?;
                    return Err(AppError::conflict(format!(
                        "evolve job already has an active compute release '{active_id}' in status '{active_status}'"
                    )));
                }
                let sql = format!(
                    "INSERT INTO evolve_compute_releases ({EVOLVE_COMPUTE_RELEASE_COLUMNS})
                     VALUES (
                         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                         $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28,
                         $29, $30
                     )
                     RETURNING {EVOLVE_COMPUTE_RELEASE_COLUMNS}"
                );
                let inserted = sqlx::query(&sql)
                    .bind(record.id)
                    .bind(record.tenant_id)
                    .bind(record.team_id)
                    .bind(record.evolve_job_id)
                    .bind(record.foundry_mcp_server_id)
                    .bind(record.inference_compute_endpoint_id)
                    .bind(&record.training_run_id)
                    .bind(&record.model_artifact_id)
                    .bind(&record.model_artifact_digest)
                    .bind(&record.candidate_bundle_digest)
                    .bind(&record.bundle_policy)
                    .bind(&record.environment)
                    .bind(&record.delivery_mode)
                    .bind(&record.apollo_archive_digest)
                    .bind(&record.apollo_policy_json)
                    .bind(&record.evolve_provenance_json)
                    .bind(&record.status)
                    .bind(&record.previous_binding_json)
                    .bind(&record.active_binding_id)
                    .bind(&record.reload_receipt_json)
                    .bind(&record.promotion_readback_json)
                    .bind(&record.requested_by)
                    .bind(&record.approver_subject)
                    .bind(&record.decision_by)
                    .bind(record.decided_at)
                    .bind(&record.decision_reason)
                    .bind(&record.promoted_by)
                    .bind(record.promoted_at)
                    .bind(record.created_at)
                    .bind(record.updated_at)
                    .fetch_one(&mut *tx)
                    .await;
                let created = match inserted {
                    Ok(row) => evolve_compute_release_from_row(row)?,
                    Err(sqlx::Error::Database(db_error))
                        if db_error.code().as_deref() == Some("23505") =>
                    {
                        tx.rollback().await?;
                        return Err(AppError::conflict(
                            "evolve job already has an active compute release",
                        ));
                    }
                    Err(error) => return Err(error.into()),
                };
                sqlx::query(
                    "UPDATE evolve_jobs
                     SET compute_release_id = $3,
                         updated_at = $4
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(record.evolve_job_id)
                .bind(created.id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(created)
            }
        }
    }

    pub(crate) async fn get_evolve_compute_release(
        &self,
        id: Uuid,
    ) -> Result<EvolveComputeRelease, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .evolve_compute_releases
                .get(&id)
                .filter(|rel| rel.tenant_id == tenant_id)
                .cloned()
                .ok_or_else(|| AppError::not_found("evolve compute release not found")),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_COMPUTE_RELEASE_COLUMNS}
                     FROM evolve_compute_releases
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve compute release not found"))?;
                evolve_compute_release_from_row(row)
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn list_evolve_compute_releases_for_job(
        &self,
        job_id: Uuid,
    ) -> Result<Vec<EvolveComputeRelease>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut items: Vec<_> = inner
                    .read()
                    .await
                    .evolve_compute_releases
                    .values()
                    .filter(|rel| rel.tenant_id == tenant_id && rel.evolve_job_id == job_id)
                    .cloned()
                    .collect();
                items.sort_by(|left, right| {
                    right
                        .created_at
                        .cmp(&left.created_at)
                        .then_with(|| right.id.cmp(&left.id))
                });
                Ok(items)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_COMPUTE_RELEASE_COLUMNS}
                     FROM evolve_compute_releases
                     WHERE tenant_id = $1 AND evolve_job_id = $2
                     ORDER BY created_at DESC, id DESC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(job_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter()
                    .map(evolve_compute_release_from_row)
                    .collect()
            }
        }
    }

    pub(crate) async fn begin_evolve_compute_release_promotion(
        &self,
        id: Uuid,
        decided_by: String,
        reason: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<EvolveComputeRelease, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .evolve_compute_releases
                    .get_mut(&id)
                    .filter(|rel| rel.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve compute release not found"))?;
                validate_compute_release_decision(existing, &decided_by)?;
                existing.status = "promotion_in_progress".to_string();
                existing.decision_by = Some(decided_by);
                existing.decided_at = Some(now);
                existing.decision_reason = reason;
                existing.updated_at = now;
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_compute_releases
                     SET status = 'promotion_in_progress',
                         decision_by = $3,
                         decided_at = $4,
                         decision_reason = $5,
                         updated_at = $4
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status IN ('pending_approval', 'promotion_failed')
                       AND requested_by <> $3
                       AND (approver_subject IS NULL OR approver_subject = $3)
                       AND delivery_mode = 'artifact_backed'
                     RETURNING {EVOLVE_COMPUTE_RELEASE_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .bind(&decided_by)
                    .bind(now)
                    .bind(&reason)
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_compute_release_from_row(row);
                }
                let existing = self.get_evolve_compute_release(id).await?;
                validate_compute_release_decision(&existing, &decided_by)?;
                Err(AppError::conflict(
                    "compute release state changed concurrently during promotion approval",
                ))
            }
        }
    }

    pub(crate) async fn reject_evolve_compute_release(
        &self,
        id: Uuid,
        decided_by: String,
        reason: String,
        now: DateTime<Utc>,
    ) -> Result<EvolveComputeRelease, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .evolve_compute_releases
                    .get_mut(&id)
                    .filter(|rel| rel.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve compute release not found"))?;
                validate_compute_release_decision(existing, &decided_by)?;
                existing.status = "rejected".to_string();
                existing.decision_by = Some(decided_by);
                existing.decided_at = Some(now);
                existing.decision_reason = Some(reason);
                existing.updated_at = now;
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_compute_releases
                     SET status = 'rejected',
                         decision_by = $3,
                         decided_at = $4,
                         decision_reason = $5,
                         updated_at = $4
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status IN ('pending_approval', 'promotion_failed')
                       AND requested_by <> $3
                       AND (approver_subject IS NULL OR approver_subject = $3)
                     RETURNING {EVOLVE_COMPUTE_RELEASE_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .bind(&decided_by)
                    .bind(now)
                    .bind(&reason)
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_compute_release_from_row(row);
                }
                let existing = self.get_evolve_compute_release(id).await?;
                validate_compute_release_decision(&existing, &decided_by)?;
                Err(AppError::conflict(
                    "compute release state changed concurrently during rejection",
                ))
            }
        }
    }

    pub(crate) async fn update_evolve_compute_release(
        &self,
        release: EvolveComputeRelease,
    ) -> Result<EvolveComputeRelease, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .evolve_compute_releases
                    .get_mut(&release.id)
                    .filter(|item| item.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve compute release not found"))?;
                *existing = release.clone();
                Ok(existing.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_compute_releases
                     SET status = $3,
                         previous_binding_json = $4,
                         active_binding_id = $5,
                         reload_receipt_json = $6,
                         promotion_readback_json = $7,
                         decision_by = $8,
                         decided_at = $9,
                         decision_reason = $10,
                         promoted_by = $11,
                         promoted_at = $12,
                         updated_at = $13
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {EVOLVE_COMPUTE_RELEASE_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(release.id)
                    .bind(&release.status)
                    .bind(&release.previous_binding_json)
                    .bind(&release.active_binding_id)
                    .bind(&release.reload_receipt_json)
                    .bind(&release.promotion_readback_json)
                    .bind(&release.decision_by)
                    .bind(release.decided_at)
                    .bind(&release.decision_reason)
                    .bind(&release.promoted_by)
                    .bind(release.promoted_at)
                    .bind(release.updated_at)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve compute release not found"))?;
                evolve_compute_release_from_row(row)
            }
        }
    }
}
