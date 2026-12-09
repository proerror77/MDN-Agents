use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::{AppError, AppState, EvolveJob, EvolveJobRound};

const EVOLVE_JOB_COLUMNS: &str = "id, tenant_id, team_id, agent_id, baseline_version_id, eval_suite_id, holdout_eval_suite_id, objective, delivery_mode, constraints_json, execution_config_json, allowed_mutation_fields, max_rounds, trials_per_candidate, max_token_budget, max_duration_secs, status, current_round, tokens_used, baseline_eval_run_id, baseline_eval_run_ids_json, baseline_aggregate_metrics_json, baseline_holdout_eval_run_id, winning_version_id, winning_eval_run_id, winning_holdout_eval_run_id, winning_candidate_digest, proposal_id, stop_reason, post_deploy_observation_json, created_by, created_at, updated_at, completed_at";

const EVOLVE_JOB_ROUND_COLUMNS: &str = "id, tenant_id, job_id, round_number, parent_version_id, candidate_version_id, candidate_digest, mutation_summary_json, eval_run_ids_json, aggregate_metrics_json, constraints_passed, constraint_violations_json, objective_delta_vs_baseline, selected_as_best, selection_reason, tokens_used, created_at, completed_at";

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
        created_at: row.try_get("created_at")?,
        completed_at: row.try_get("completed_at")?,
    })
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
                         $29, $30, $31, $32, $33, $34
                     )
                     RETURNING {EVOLVE_JOB_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(record.id)
                    .bind(record.tenant_id)
                    .bind(record.team_id)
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
                         updated_at = $17,
                         completed_at = $18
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
                    .bind(job.updated_at)
                    .bind(job.completed_at)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve job not found"))?;
                evolve_job_from_row(row)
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
                         $16, $17, $18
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
}
