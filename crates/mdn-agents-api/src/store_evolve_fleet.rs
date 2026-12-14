use chrono::Utc;
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::{
    AppError, AppState, EVOLVE_CANDIDATE_STAGE_STATUSES, EVOLVE_FLEET_NODE_ROLES,
    EVOLVE_FLEET_NODE_STATUSES, EVOLVE_FLEET_RUN_STATUSES, EvalRun, EvalRunCaseTrial,
    EvolveFleetArtifact, EvolveFleetInsight, EvolveFleetNode, EvolveFleetRun, EvolveFleetRunFilter,
    SessionStatus,
};

const EVOLVE_FLEET_RUN_COLUMNS: &str = "id, tenant_id, team_id, session_id, manager_plan_id, mcp_server_id, workflow_id, base_revision, title, status, version, execution_lease_id, checkpoint_json, target_json, goal_json, engine_objective, validation_json, limits_json, constraints_json, brief, data_classification, current_iteration, total_spend_usd, total_tokens, blocked_cases_count, eval_dataset_id, baseline_eval_run_id, candidate_eval_run_id, candidate_stage_status, dataset_snapshot_digest, foundry_receipt_id, foundry_receipt_digest, baseline_metrics_json, best_candidate_json, evidence_summary_json, fde_proposal_id, resume_count, resume_instructions_json, stop_reason, created_by, created_at, updated_at, completed_at";

const EVOLVE_FLEET_NODE_COLUMNS: &str = "id, tenant_id, run_id, parent_node_id, role, iteration, status, goal, session_thread_id, handoff_event_id, specialist_session_id, summary, metrics_json, started_at, completed_at";

const EVOLVE_FLEET_INSIGHT_COLUMNS: &str = "id, tenant_id, run_id, node_id, iteration, category, title, detail, severity, evidence_ref_json, created_at";

const EVOLVE_FLEET_ARTIFACT_COLUMNS: &str = "id, tenant_id, run_id, node_id, iteration, artifact_kind, title, digest, payload_json, created_at";

pub(crate) fn validate_evolve_fleet_run_status(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if EVOLVE_FLEET_RUN_STATUSES.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::bad_request(format!(
            "evolve fleet run status must be one of: {}",
            EVOLVE_FLEET_RUN_STATUSES.join(", ")
        )))
    }
}

pub(crate) fn validate_evolve_candidate_stage_status(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if EVOLVE_CANDIDATE_STAGE_STATUSES.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::bad_request(format!(
            "evolve fleet candidate_stage_status must be one of: {}",
            EVOLVE_CANDIDATE_STAGE_STATUSES.join(", ")
        )))
    }
}

pub(crate) fn validate_evolve_fleet_node_role(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if EVOLVE_FLEET_NODE_ROLES.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::bad_request(format!(
            "evolve fleet node role must be one of: {}",
            EVOLVE_FLEET_NODE_ROLES.join(", ")
        )))
    }
}

pub(crate) fn validate_evolve_fleet_node_status(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if EVOLVE_FLEET_NODE_STATUSES.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::bad_request(format!(
            "evolve fleet node status must be one of: {}",
            EVOLVE_FLEET_NODE_STATUSES.join(", ")
        )))
    }
}

pub(crate) fn validate_evolve_fleet_insight_severity(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if matches!(
        normalized.as_str(),
        "info" | "warning" | "error" | "positive"
    ) {
        Ok(normalized)
    } else {
        Err(AppError::bad_request(
            "evolve fleet insight severity must be one of: info, warning, error, positive",
        ))
    }
}

fn validate_optional_sha256_hex(
    raw: Option<&str>,
    field: &str,
) -> Result<Option<String>, AppError> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let normalized = val.to_ascii_lowercase();
    if normalized.len() != 64 || !normalized.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(AppError::bad_request(format!(
            "{field} must be a 64-character lowercase hex SHA-256 digest"
        )));
    }
    Ok(Some(normalized))
}

pub(crate) fn compute_evolve_fleet_apply_sync_fields(
    outcome: &str,
    is_stale_base: bool,
    published_revision: Option<&str>,
    failure_reason: Option<&str>,
) -> (&'static str, String) {
    let next_status = if outcome == "applied" {
        "applied"
    } else if is_stale_base {
        "stale_base"
    } else {
        "failed"
    };
    let stop_reason = if outcome == "applied" {
        match published_revision {
            Some(rev) => format!("applied: published workflow revision {rev}"),
            None => "applied: published workflow candidate revision".to_string(),
        }
    } else if is_stale_base {
        "stale_base: published workflow base revision changed before apply; resume to rebase and re-evaluate".to_string()
    } else {
        format!(
            "apply_failed: {}",
            failure_reason.unwrap_or("execution_failed")
        )
    };
    (next_status, stop_reason)
}

fn evolve_fleet_run_from_row(row: PgRow) -> Result<EvolveFleetRun, AppError> {
    let target_val: serde_json::Value = row.try_get("target_json")?;
    let goal_val: serde_json::Value = row.try_get("goal_json")?;
    let validation_val: serde_json::Value = row.try_get("validation_json")?;
    let limits_val: serde_json::Value = row.try_get("limits_json")?;
    let constraints_val: serde_json::Value = row.try_get("constraints_json")?;
    let resume_val: serde_json::Value = row.try_get("resume_instructions_json")?;

    Ok(EvolveFleetRun {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        team_id: row.try_get("team_id")?,
        session_id: row.try_get("session_id")?,
        manager_plan_id: row.try_get("manager_plan_id")?,
        title: row.try_get("title")?,
        status: row.try_get("status")?,
        version: row.try_get("version")?,
        execution_lease_id: row.try_get("execution_lease_id")?,
        checkpoint: row.try_get("checkpoint_json")?,
        target: serde_json::from_value(target_val).map_err(|err| {
            AppError::internal(format!("corrupt evolve_fleet_runs.target_json: {err}"))
        })?,
        goal: serde_json::from_value(goal_val).map_err(|err| {
            AppError::internal(format!("corrupt evolve_fleet_runs.goal_json: {err}"))
        })?,
        engine_objective: row.try_get("engine_objective")?,
        validation: serde_json::from_value(validation_val).map_err(|err| {
            AppError::internal(format!("corrupt evolve_fleet_runs.validation_json: {err}"))
        })?,
        limits: serde_json::from_value(limits_val).map_err(|err| {
            AppError::internal(format!("corrupt evolve_fleet_runs.limits_json: {err}"))
        })?,
        constraints: serde_json::from_value(constraints_val).map_err(|err| {
            AppError::internal(format!("corrupt evolve_fleet_runs.constraints_json: {err}"))
        })?,
        brief: row.try_get("brief")?,
        data_classification: row.try_get("data_classification")?,
        current_iteration: row.try_get("current_iteration")?,
        total_spend_usd: row.try_get("total_spend_usd")?,
        total_tokens: row.try_get("total_tokens")?,
        blocked_cases_count: row.try_get("blocked_cases_count")?,
        eval_dataset_id: row.try_get("eval_dataset_id")?,
        baseline_eval_run_id: row.try_get("baseline_eval_run_id")?,
        candidate_eval_run_id: row.try_get("candidate_eval_run_id")?,
        candidate_stage_status: row.try_get("candidate_stage_status")?,
        dataset_snapshot_digest: row.try_get("dataset_snapshot_digest")?,
        foundry_receipt_id: row.try_get("foundry_receipt_id")?,
        foundry_receipt_digest: row.try_get("foundry_receipt_digest")?,
        baseline_metrics: row.try_get("baseline_metrics_json")?,
        best_candidate: row.try_get("best_candidate_json")?,
        evidence_summary: row.try_get("evidence_summary_json")?,
        fde_proposal_id: row.try_get("fde_proposal_id")?,
        resume_count: row.try_get("resume_count")?,
        resume_instructions: serde_json::from_value(resume_val).map_err(|err| {
            AppError::internal(format!(
                "corrupt evolve_fleet_runs.resume_instructions_json: {err}"
            ))
        })?,
        stop_reason: row.try_get("stop_reason")?,
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        completed_at: row.try_get("completed_at")?,
    })
}

fn evolve_fleet_node_from_row(row: PgRow) -> Result<EvolveFleetNode, AppError> {
    Ok(EvolveFleetNode {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        run_id: row.try_get("run_id")?,
        parent_node_id: row.try_get("parent_node_id")?,
        role: row.try_get("role")?,
        iteration: row.try_get("iteration")?,
        status: row.try_get("status")?,
        goal: row.try_get("goal")?,
        session_thread_id: row.try_get("session_thread_id")?,
        handoff_event_id: row.try_get("handoff_event_id")?,
        specialist_session_id: row.try_get("specialist_session_id")?,
        summary: row.try_get("summary")?,
        metrics: row.try_get("metrics_json")?,
        started_at: row.try_get("started_at")?,
        completed_at: row.try_get("completed_at")?,
    })
}

fn evolve_fleet_insight_from_row(row: PgRow) -> Result<EvolveFleetInsight, AppError> {
    Ok(EvolveFleetInsight {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        run_id: row.try_get("run_id")?,
        node_id: row.try_get("node_id")?,
        iteration: row.try_get("iteration")?,
        category: row.try_get("category")?,
        title: row.try_get("title")?,
        detail: row.try_get("detail")?,
        severity: row.try_get("severity")?,
        evidence_ref: row.try_get("evidence_ref_json")?,
        created_at: row.try_get("created_at")?,
    })
}

fn evolve_fleet_artifact_from_row(row: PgRow) -> Result<EvolveFleetArtifact, AppError> {
    Ok(EvolveFleetArtifact {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        run_id: row.try_get("run_id")?,
        node_id: row.try_get("node_id")?,
        iteration: row.try_get("iteration")?,
        artifact_kind: row.try_get("artifact_kind")?,
        title: row.try_get("title")?,
        digest: row.try_get("digest")?,
        payload: row.try_get("payload_json")?,
        created_at: row.try_get("created_at")?,
    })
}

fn validate_evolve_run_fields(run: &mut EvolveFleetRun) -> Result<(), AppError> {
    run.status = validate_evolve_fleet_run_status(&run.status)?;
    run.candidate_stage_status =
        validate_evolve_candidate_stage_status(&run.candidate_stage_status)?;
    run.dataset_snapshot_digest = validate_optional_sha256_hex(
        run.dataset_snapshot_digest.as_deref(),
        "dataset_snapshot_digest",
    )?;
    run.foundry_receipt_digest = validate_optional_sha256_hex(
        run.foundry_receipt_digest.as_deref(),
        "foundry_receipt_digest",
    )?;
    if run.version < 1 {
        run.version = 1;
    }
    Ok(())
}

impl AppState {
    pub(crate) async fn create_evolve_fleet_run(
        &self,
        mut run: EvolveFleetRun,
    ) -> Result<EvolveFleetRun, AppError> {
        validate_evolve_run_fields(&mut run)?;
        let tenant_id = self.current_tenant_id();
        run.tenant_id = tenant_id;
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .evolve_fleet_runs
                    .insert(run.id, run.clone());
                Ok(run)
            }
            StoreBackend::Postgres(pool) => {
                let target_json = serde_json::to_value(&run.target)?;
                let goal_json = serde_json::to_value(&run.goal)?;
                let validation_json = serde_json::to_value(&run.validation)?;
                let limits_json = serde_json::to_value(&run.limits)?;
                let constraints_json = serde_json::to_value(&run.constraints)?;
                let resume_json = serde_json::to_value(&run.resume_instructions)?;
                let sql = format!(
                    "INSERT INTO evolve_fleet_runs
                        ({EVOLVE_FLEET_RUN_COLUMNS})
                     VALUES (
                        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                        $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
                        $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
                        $31, $32, $33, $34, $35, $36, $37, $38, $39, $40,
                        $41, $42, $43
                     )
                     RETURNING {EVOLVE_FLEET_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(run.id)
                    .bind(run.tenant_id)
                    .bind(run.team_id)
                    .bind(run.session_id)
                    .bind(run.manager_plan_id)
                    .bind(run.target.mcp_server_id)
                    .bind(&run.target.workflow_id)
                    .bind(&run.target.base_revision)
                    .bind(&run.title)
                    .bind(&run.status)
                    .bind(run.version)
                    .bind(&run.execution_lease_id)
                    .bind(&run.checkpoint)
                    .bind(&target_json)
                    .bind(&goal_json)
                    .bind(&run.engine_objective)
                    .bind(&validation_json)
                    .bind(&limits_json)
                    .bind(&constraints_json)
                    .bind(&run.brief)
                    .bind(&run.data_classification)
                    .bind(run.current_iteration)
                    .bind(run.total_spend_usd)
                    .bind(run.total_tokens)
                    .bind(run.blocked_cases_count)
                    .bind(run.eval_dataset_id)
                    .bind(run.baseline_eval_run_id)
                    .bind(run.candidate_eval_run_id)
                    .bind(&run.candidate_stage_status)
                    .bind(&run.dataset_snapshot_digest)
                    .bind(&run.foundry_receipt_id)
                    .bind(&run.foundry_receipt_digest)
                    .bind(&run.baseline_metrics)
                    .bind(&run.best_candidate)
                    .bind(&run.evidence_summary)
                    .bind(run.fde_proposal_id)
                    .bind(run.resume_count)
                    .bind(&resume_json)
                    .bind(&run.stop_reason)
                    .bind(&run.created_by)
                    .bind(run.created_at)
                    .bind(run.updated_at)
                    .bind(run.completed_at)
                    .fetch_one(pool)
                    .await?;
                evolve_fleet_run_from_row(row)
            }
        }
    }

    pub(crate) async fn get_evolve_fleet_run(&self, id: Uuid) -> Result<EvolveFleetRun, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .evolve_fleet_runs
                .get(&id)
                .filter(|run| run.tenant_id == tenant_id)
                .cloned()
                .ok_or_else(|| AppError::not_found("evolve fleet run not found")),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_FLEET_RUN_COLUMNS}
                     FROM evolve_fleet_runs
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve fleet run not found"))?;
                evolve_fleet_run_from_row(row)
            }
        }
    }

    pub(crate) async fn list_evolve_fleet_runs(
        &self,
        filter: &EvolveFleetRunFilter,
    ) -> Result<Vec<EvolveFleetRun>, AppError> {
        let tenant_id = self.current_tenant_id();
        let status_filter = filter
            .status
            .as_deref()
            .map(validate_evolve_fleet_run_status)
            .transpose()?;
        let workflow_filter = filter
            .workflow_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut rows: Vec<EvolveFleetRun> = store
                    .evolve_fleet_runs
                    .values()
                    .filter(|r| r.tenant_id == tenant_id)
                    .filter(|r| filter.team_id.is_none_or(|tid| r.team_id == tid))
                    .filter(|r| {
                        filter
                            .mcp_server_id
                            .is_none_or(|sid| r.target.mcp_server_id == sid)
                    })
                    .filter(|r| {
                        workflow_filter
                            .as_deref()
                            .is_none_or(|wf| r.target.workflow_id == wf)
                    })
                    .filter(|r| status_filter.as_deref().is_none_or(|st| r.status == st))
                    .cloned()
                    .collect();
                rows.sort_by_key(|b| std::cmp::Reverse(b.created_at));
                Ok(rows)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_FLEET_RUN_COLUMNS}
                     FROM evolve_fleet_runs
                     WHERE tenant_id = $1
                       AND ($2::uuid IS NULL OR team_id = $2)
                       AND ($3::uuid IS NULL OR mcp_server_id = $3)
                       AND ($4::text IS NULL OR workflow_id = $4)
                       AND ($5::text IS NULL OR status = $5)
                     ORDER BY created_at DESC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(filter.team_id)
                    .bind(filter.mcp_server_id)
                    .bind(workflow_filter)
                    .bind(status_filter)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(evolve_fleet_run_from_row).collect()
            }
        }
    }

    pub(crate) async fn update_evolve_fleet_run_cas(
        &self,
        mut run: EvolveFleetRun,
        expected_version: i64,
        expected_lease_id: Option<&str>,
    ) -> Result<EvolveFleetRun, AppError> {
        validate_evolve_run_fields(&mut run)?;
        let tenant_id = self.current_tenant_id();
        run.updated_at = Utc::now();
        let next_version = expected_version.saturating_add(1);
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let entry = store
                    .evolve_fleet_runs
                    .get_mut(&run.id)
                    .filter(|r| r.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve fleet run not found"))?;
                if entry.status == "cancelled" {
                    return Err(AppError::conflict(
                        "evolve_run_cancelled: evolve fleet run was cancelled concurrently and cannot be overwritten",
                    ));
                }
                if entry.version != expected_version {
                    return Err(AppError::conflict(format!(
                        "cas_version_conflict: evolve fleet run version changed (expected {expected_version}, found {})",
                        entry.version
                    )));
                }
                if let Some(expected_lease) = expected_lease_id
                    && entry.execution_lease_id.as_deref() != Some(expected_lease)
                {
                    return Err(AppError::conflict(
                        "execution_lease_lost: evolve fleet run execution lease no longer matches active worker",
                    ));
                }
                run.version = next_version;
                *entry = run.clone();
                Ok(run)
            }
            StoreBackend::Postgres(pool) => {
                let target_json = serde_json::to_value(&run.target)?;
                let goal_json = serde_json::to_value(&run.goal)?;
                let validation_json = serde_json::to_value(&run.validation)?;
                let limits_json = serde_json::to_value(&run.limits)?;
                let constraints_json = serde_json::to_value(&run.constraints)?;
                let resume_json = serde_json::to_value(&run.resume_instructions)?;
                let sql = format!(
                    "UPDATE evolve_fleet_runs
                     SET manager_plan_id = $3,
                         base_revision = $4,
                         status = $5,
                         version = version + 1,
                         execution_lease_id = $6,
                         checkpoint_json = $7,
                         target_json = $8,
                         goal_json = $9,
                         validation_json = $10,
                         limits_json = $11,
                         constraints_json = $12,
                         brief = $13,
                         current_iteration = $14,
                         total_spend_usd = $15,
                         total_tokens = $16,
                         blocked_cases_count = $17,
                         eval_dataset_id = $18,
                         baseline_eval_run_id = $19,
                         candidate_eval_run_id = $20,
                         candidate_stage_status = $21,
                         dataset_snapshot_digest = $22,
                         foundry_receipt_id = $23,
                         foundry_receipt_digest = $24,
                         baseline_metrics_json = $25,
                         best_candidate_json = $26,
                         evidence_summary_json = $27,
                         fde_proposal_id = $28,
                         resume_count = $29,
                         resume_instructions_json = $30,
                         stop_reason = $31,
                         updated_at = $32,
                         completed_at = $33
                     WHERE tenant_id = $1
                       AND id = $2
                       AND version = $34
                       AND status <> 'cancelled'
                       AND ($35::text IS NULL OR execution_lease_id = $35)
                     RETURNING {EVOLVE_FLEET_RUN_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(run.id)
                    .bind(run.manager_plan_id)
                    .bind(&run.target.base_revision)
                    .bind(&run.status)
                    .bind(&run.execution_lease_id)
                    .bind(&run.checkpoint)
                    .bind(&target_json)
                    .bind(&goal_json)
                    .bind(&validation_json)
                    .bind(&limits_json)
                    .bind(&constraints_json)
                    .bind(&run.brief)
                    .bind(run.current_iteration)
                    .bind(run.total_spend_usd)
                    .bind(run.total_tokens)
                    .bind(run.blocked_cases_count)
                    .bind(run.eval_dataset_id)
                    .bind(run.baseline_eval_run_id)
                    .bind(run.candidate_eval_run_id)
                    .bind(&run.candidate_stage_status)
                    .bind(&run.dataset_snapshot_digest)
                    .bind(&run.foundry_receipt_id)
                    .bind(&run.foundry_receipt_digest)
                    .bind(&run.baseline_metrics)
                    .bind(&run.best_candidate)
                    .bind(&run.evidence_summary)
                    .bind(run.fde_proposal_id)
                    .bind(run.resume_count)
                    .bind(&resume_json)
                    .bind(&run.stop_reason)
                    .bind(run.updated_at)
                    .bind(run.completed_at)
                    .bind(expected_version)
                    .bind(expected_lease_id)
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_fleet_run_from_row(row);
                }
                let existing = self.get_evolve_fleet_run(run.id).await?;
                if existing.status == "cancelled" {
                    return Err(AppError::conflict(
                        "evolve_run_cancelled: evolve fleet run was cancelled concurrently and cannot be overwritten",
                    ));
                }
                if existing.version != expected_version {
                    return Err(AppError::conflict(format!(
                        "cas_version_conflict: evolve fleet run version changed (expected {expected_version}, found {})",
                        existing.version
                    )));
                }
                Err(AppError::conflict(
                    "execution_lease_lost: evolve fleet run execution lease no longer matches active worker",
                ))
            }
        }
    }

    pub(crate) async fn update_evolve_fleet_run_if_status_not_in(
        &self,
        mut run: EvolveFleetRun,
        disallowed_statuses: &[&str],
    ) -> Result<EvolveFleetRun, AppError> {
        validate_evolve_run_fields(&mut run)?;
        let tenant_id = self.current_tenant_id();
        run.updated_at = Utc::now();
        let expected_version = run.version;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let entry = store
                    .evolve_fleet_runs
                    .get_mut(&run.id)
                    .filter(|r| r.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve fleet run not found"))?;
                if disallowed_statuses.contains(&entry.status.as_str()) {
                    return Err(AppError::conflict(format!(
                        "evolve fleet run concurrently transitioned to status '{}' and cannot be modified",
                        entry.status
                    )));
                }
                if entry.version != expected_version {
                    return Err(AppError::conflict(format!(
                        "cas_version_conflict: evolve fleet run version changed (expected {expected_version}, found {})",
                        entry.version
                    )));
                }
                run.version = entry.version.saturating_add(1);
                *entry = run.clone();
                Ok(run)
            }
            StoreBackend::Postgres(pool) => {
                let target_json = serde_json::to_value(&run.target)?;
                let goal_json = serde_json::to_value(&run.goal)?;
                let validation_json = serde_json::to_value(&run.validation)?;
                let limits_json = serde_json::to_value(&run.limits)?;
                let constraints_json = serde_json::to_value(&run.constraints)?;
                let resume_json = serde_json::to_value(&run.resume_instructions)?;
                let disallowed: Vec<String> = disallowed_statuses
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect();
                let sql = format!(
                    "UPDATE evolve_fleet_runs
                     SET manager_plan_id = $3,
                         base_revision = $4,
                         status = $5,
                         version = version + 1,
                         execution_lease_id = $6,
                         checkpoint_json = $7,
                         target_json = $8,
                         goal_json = $9,
                         validation_json = $10,
                         limits_json = $11,
                         constraints_json = $12,
                         brief = $13,
                         current_iteration = $14,
                         total_spend_usd = $15,
                         total_tokens = $16,
                         blocked_cases_count = $17,
                         eval_dataset_id = $18,
                         baseline_eval_run_id = $19,
                         candidate_eval_run_id = $20,
                         candidate_stage_status = $21,
                         dataset_snapshot_digest = $22,
                         foundry_receipt_id = $23,
                         foundry_receipt_digest = $24,
                         baseline_metrics_json = $25,
                         best_candidate_json = $26,
                         evidence_summary_json = $27,
                         fde_proposal_id = $28,
                         resume_count = $29,
                         resume_instructions_json = $30,
                         stop_reason = $31,
                         updated_at = $32,
                         completed_at = $33
                     WHERE tenant_id = $1 AND id = $2
                       AND version = $34
                       AND NOT (status = ANY($35))
                     RETURNING {EVOLVE_FLEET_RUN_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(run.id)
                    .bind(run.manager_plan_id)
                    .bind(&run.target.base_revision)
                    .bind(&run.status)
                    .bind(&run.execution_lease_id)
                    .bind(&run.checkpoint)
                    .bind(&target_json)
                    .bind(&goal_json)
                    .bind(&validation_json)
                    .bind(&limits_json)
                    .bind(&constraints_json)
                    .bind(&run.brief)
                    .bind(run.current_iteration)
                    .bind(run.total_spend_usd)
                    .bind(run.total_tokens)
                    .bind(run.blocked_cases_count)
                    .bind(run.eval_dataset_id)
                    .bind(run.baseline_eval_run_id)
                    .bind(run.candidate_eval_run_id)
                    .bind(&run.candidate_stage_status)
                    .bind(&run.dataset_snapshot_digest)
                    .bind(&run.foundry_receipt_id)
                    .bind(&run.foundry_receipt_digest)
                    .bind(&run.baseline_metrics)
                    .bind(&run.best_candidate)
                    .bind(&run.evidence_summary)
                    .bind(run.fde_proposal_id)
                    .bind(run.resume_count)
                    .bind(&resume_json)
                    .bind(&run.stop_reason)
                    .bind(run.updated_at)
                    .bind(run.completed_at)
                    .bind(expected_version)
                    .bind(&disallowed)
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_fleet_run_from_row(row);
                }
                let existing = self.get_evolve_fleet_run(run.id).await?;
                if disallowed_statuses.contains(&existing.status.as_str()) {
                    return Err(AppError::conflict(format!(
                        "evolve fleet run concurrently transitioned to status '{}' and cannot be modified",
                        existing.status
                    )));
                }
                Err(AppError::conflict(format!(
                    "cas_version_conflict: evolve fleet run version changed (expected {expected_version}, found {})",
                    existing.version
                )))
            }
        }
    }

    pub(crate) async fn claim_evolve_fleet_run_for_execution(
        &self,
        id: Uuid,
        lease_id: &str,
    ) -> Result<EvolveFleetRun, AppError> {
        let tenant_id = self.current_tenant_id();
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let entry = store
                    .evolve_fleet_runs
                    .get_mut(&id)
                    .filter(|r| r.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve fleet run not found"))?;
                if entry.status == "running" {
                    return Err(AppError::conflict(
                        "run_already_running: evolve fleet run is already executing; concurrent execution is forbidden",
                    ));
                }
                if matches!(entry.status.as_str(), "applied" | "cancelled") {
                    return Err(AppError::conflict(format!(
                        "evolve fleet run in terminal status '{}' cannot be executed",
                        entry.status
                    )));
                }
                if entry.status == "stale_base" {
                    return Err(AppError::conflict(
                        "evolve fleet run is in 'stale_base' status; call POST /api/evolve/runs/{id}/resume with rebase_base_revision before re-executing",
                    ));
                }
                if entry.status == "proposal_ready" {
                    return Err(AppError::conflict(
                        "evolve fleet run already has an active proposal in 'proposal_ready' status; call POST /api/evolve/runs/{id}/resume to supersede the proposal before re-executing",
                    ));
                }
                entry.status = "running".to_string();
                entry.execution_lease_id = Some(lease_id.to_string());
                entry.version = entry.version.saturating_add(1);
                entry.stop_reason = None;
                entry.updated_at = now;
                Ok(entry.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_fleet_runs
                     SET status = 'running',
                         execution_lease_id = $4,
                         version = version + 1,
                         stop_reason = NULL,
                         updated_at = $3
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status NOT IN ('running', 'applied', 'cancelled', 'stale_base', 'proposal_ready')
                     RETURNING {EVOLVE_FLEET_RUN_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .bind(now)
                    .bind(lease_id)
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_fleet_run_from_row(row);
                }
                let existing = self.get_evolve_fleet_run(id).await?;
                if existing.status == "running" {
                    return Err(AppError::conflict(
                        "run_already_running: evolve fleet run is already executing; concurrent execution is forbidden",
                    ));
                }
                if existing.status == "stale_base" {
                    return Err(AppError::conflict(
                        "evolve fleet run is in 'stale_base' status; call POST /api/evolve/runs/{id}/resume with rebase_base_revision before re-executing",
                    ));
                }
                if existing.status == "proposal_ready" {
                    return Err(AppError::conflict(
                        "evolve fleet run already has an active proposal in 'proposal_ready' status; call POST /api/evolve/runs/{id}/resume to supersede the proposal before re-executing",
                    ));
                }
                Err(AppError::conflict(format!(
                    "evolve fleet run in terminal status '{}' cannot be executed",
                    existing.status
                )))
            }
        }
    }

    pub(crate) async fn cancel_evolve_fleet_run_cas(
        &self,
        id: Uuid,
        stop_reason: String,
    ) -> Result<EvolveFleetRun, AppError> {
        let tenant_id = self.current_tenant_id();
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let entry = store
                    .evolve_fleet_runs
                    .get_mut(&id)
                    .filter(|r| r.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve fleet run not found"))?;
                if matches!(entry.status.as_str(), "applied" | "cancelled") {
                    return Err(AppError::conflict(format!(
                        "evolve fleet run in status '{}' cannot be cancelled",
                        entry.status
                    )));
                }
                entry.status = "cancelled".to_string();
                entry.execution_lease_id = None;
                entry.version = entry.version.saturating_add(1);
                entry.stop_reason = Some(stop_reason);
                entry.updated_at = now;
                entry.completed_at = Some(now);
                Ok(entry.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_fleet_runs
                     SET status = 'cancelled',
                         execution_lease_id = NULL,
                         version = version + 1,
                         stop_reason = $3,
                         updated_at = $4,
                         completed_at = $4
                     WHERE tenant_id = $1
                       AND id = $2
                       AND status NOT IN ('applied', 'cancelled')
                     RETURNING {EVOLVE_FLEET_RUN_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .bind(&stop_reason)
                    .bind(now)
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_fleet_run_from_row(row);
                }
                let existing = self.get_evolve_fleet_run(id).await?;
                Err(AppError::conflict(format!(
                    "evolve fleet run in status '{}' cannot be cancelled",
                    existing.status
                )))
            }
        }
    }

    pub(crate) async fn persist_evolve_fleet_eval_run_and_trials(
        &self,
        eval_run: EvalRun,
        mut trials: Vec<EvalRunCaseTrial>,
    ) -> Result<EvalRun, AppError> {
        let tenant_id = self.current_tenant_id();
        for trial in &mut trials {
            trial.tenant_id = tenant_id;
            trial.eval_run_id = eval_run.id;
            trial.dataset_id = eval_run.dataset_id;
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut guard = inner.write().await;
                guard.eval_runs.insert(eval_run.id, eval_run.clone());
                guard.eval_run_case_trials.insert(eval_run.id, trials);
                Ok(eval_run)
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let db_agent_id = (!eval_run.agent_id.is_nil()).then_some(eval_run.agent_id);
                let db_agent_version_id =
                    (!eval_run.agent_version_id.is_nil()).then_some(eval_run.agent_version_id);
                sqlx::query(
                    "INSERT INTO eval_runs (
                        id, tenant_id, dataset_id, agent_id, agent_version_id,
                        target_kind, target_ref, trials_per_case, max_cost_usd, aggregate_stats,
                        status, score, details, created_at
                     )
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
                )
                .bind(eval_run.id)
                .bind(tenant_id)
                .bind(eval_run.dataset_id)
                .bind(db_agent_id)
                .bind(db_agent_version_id)
                .bind(&eval_run.target_kind)
                .bind(&eval_run.target_ref)
                .bind(eval_run.trials_per_case)
                .bind(eval_run.max_cost_usd)
                .bind(&eval_run.aggregate_stats)
                .bind(&eval_run.status)
                .bind(eval_run.score)
                .bind(&eval_run.details)
                .bind(eval_run.created_at)
                .execute(&mut *tx)
                .await?;

                for trial in &trials {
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
                Ok(eval_run)
            }
        }
    }

    pub(crate) async fn update_evolve_specialist_session_status(
        &self,
        session_id: Uuid,
        status: SessionStatus,
    ) -> Result<(), AppError> {
        let tenant_id = self.current_tenant_id();
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut guard = inner.write().await;
                if let Some(session) = guard.sessions.get_mut(&session_id) {
                    session.status = status;
                    session.updated_at = now;
                }
                Ok(())
            }
            StoreBackend::Postgres(pool) => {
                sqlx::query(
                    "UPDATE sessions
                     SET status = $3, updated_at = $4
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(session_id)
                .bind(status.as_str())
                .bind(now)
                .execute(pool)
                .await?;
                Ok(())
            }
        }
    }

    pub(crate) async fn create_evolve_fleet_node(
        &self,
        mut node: EvolveFleetNode,
    ) -> Result<EvolveFleetNode, AppError> {
        node.role = validate_evolve_fleet_node_role(&node.role)?;
        node.status = validate_evolve_fleet_node_status(&node.status)?;
        node.tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .evolve_fleet_nodes
                    .insert(node.id, node.clone());
                Ok(node)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_fleet_nodes
                        ({EVOLVE_FLEET_NODE_COLUMNS})
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
                     RETURNING {EVOLVE_FLEET_NODE_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(node.id)
                    .bind(node.tenant_id)
                    .bind(node.run_id)
                    .bind(node.parent_node_id)
                    .bind(&node.role)
                    .bind(node.iteration)
                    .bind(&node.status)
                    .bind(&node.goal)
                    .bind(node.session_thread_id)
                    .bind(node.handoff_event_id)
                    .bind(node.specialist_session_id)
                    .bind(&node.summary)
                    .bind(&node.metrics)
                    .bind(node.started_at)
                    .bind(node.completed_at)
                    .fetch_one(pool)
                    .await?;
                evolve_fleet_node_from_row(row)
            }
        }
    }

    pub(crate) async fn update_evolve_fleet_node(
        &self,
        mut node: EvolveFleetNode,
    ) -> Result<EvolveFleetNode, AppError> {
        node.status = validate_evolve_fleet_node_status(&node.status)?;
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let entry = store
                    .evolve_fleet_nodes
                    .get_mut(&node.id)
                    .filter(|n| n.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve fleet node not found"))?;
                *entry = node.clone();
                Ok(node)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_fleet_nodes
                     SET status = $3,
                         summary = $4,
                         metrics_json = $5,
                         completed_at = $6
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {EVOLVE_FLEET_NODE_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(node.id)
                    .bind(&node.status)
                    .bind(&node.summary)
                    .bind(&node.metrics)
                    .bind(node.completed_at)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve fleet node not found"))?;
                evolve_fleet_node_from_row(row)
            }
        }
    }

    pub(crate) async fn list_evolve_fleet_nodes(
        &self,
        run_id: Uuid,
    ) -> Result<Vec<EvolveFleetNode>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut nodes: Vec<EvolveFleetNode> = inner
                    .read()
                    .await
                    .evolve_fleet_nodes
                    .values()
                    .filter(|n| n.tenant_id == tenant_id && n.run_id == run_id)
                    .cloned()
                    .collect();
                nodes.sort_by(|a, b| {
                    a.iteration
                        .cmp(&b.iteration)
                        .then_with(|| a.started_at.cmp(&b.started_at))
                });
                Ok(nodes)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_FLEET_NODE_COLUMNS}
                     FROM evolve_fleet_nodes
                     WHERE tenant_id = $1 AND run_id = $2
                     ORDER BY iteration ASC, started_at ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(run_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(evolve_fleet_node_from_row).collect()
            }
        }
    }

    pub(crate) async fn create_evolve_fleet_insight(
        &self,
        mut insight: EvolveFleetInsight,
    ) -> Result<EvolveFleetInsight, AppError> {
        insight.severity = validate_evolve_fleet_insight_severity(&insight.severity)?;
        insight.tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .evolve_fleet_insights
                    .insert(insight.id, insight.clone());
                Ok(insight)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_fleet_insights
                        ({EVOLVE_FLEET_INSIGHT_COLUMNS})
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                     RETURNING {EVOLVE_FLEET_INSIGHT_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(insight.id)
                    .bind(insight.tenant_id)
                    .bind(insight.run_id)
                    .bind(insight.node_id)
                    .bind(insight.iteration)
                    .bind(&insight.category)
                    .bind(&insight.title)
                    .bind(&insight.detail)
                    .bind(&insight.severity)
                    .bind(&insight.evidence_ref)
                    .bind(insight.created_at)
                    .fetch_one(pool)
                    .await?;
                evolve_fleet_insight_from_row(row)
            }
        }
    }

    pub(crate) async fn list_evolve_fleet_insights(
        &self,
        run_id: Uuid,
    ) -> Result<Vec<EvolveFleetInsight>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut items: Vec<EvolveFleetInsight> = inner
                    .read()
                    .await
                    .evolve_fleet_insights
                    .values()
                    .filter(|i| i.tenant_id == tenant_id && i.run_id == run_id)
                    .cloned()
                    .collect();
                items.sort_by(|a, b| {
                    a.iteration
                        .cmp(&b.iteration)
                        .then_with(|| a.created_at.cmp(&b.created_at))
                });
                Ok(items)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_FLEET_INSIGHT_COLUMNS}
                     FROM evolve_fleet_insights
                     WHERE tenant_id = $1 AND run_id = $2
                     ORDER BY iteration ASC, created_at ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(run_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter()
                    .map(evolve_fleet_insight_from_row)
                    .collect()
            }
        }
    }

    pub(crate) async fn create_evolve_fleet_artifact(
        &self,
        mut artifact: EvolveFleetArtifact,
    ) -> Result<EvolveFleetArtifact, AppError> {
        artifact.tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .evolve_fleet_artifacts
                    .insert(artifact.id, artifact.clone());
                Ok(artifact)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_fleet_artifacts
                        ({EVOLVE_FLEET_ARTIFACT_COLUMNS})
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                     RETURNING {EVOLVE_FLEET_ARTIFACT_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(artifact.id)
                    .bind(artifact.tenant_id)
                    .bind(artifact.run_id)
                    .bind(artifact.node_id)
                    .bind(artifact.iteration)
                    .bind(&artifact.artifact_kind)
                    .bind(&artifact.title)
                    .bind(&artifact.digest)
                    .bind(&artifact.payload)
                    .bind(artifact.created_at)
                    .fetch_one(pool)
                    .await?;
                evolve_fleet_artifact_from_row(row)
            }
        }
    }

    pub(crate) async fn list_evolve_fleet_artifacts(
        &self,
        run_id: Uuid,
    ) -> Result<Vec<EvolveFleetArtifact>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut items: Vec<EvolveFleetArtifact> = inner
                    .read()
                    .await
                    .evolve_fleet_artifacts
                    .values()
                    .filter(|a| a.tenant_id == tenant_id && a.run_id == run_id)
                    .cloned()
                    .collect();
                items.sort_by(|a, b| {
                    a.iteration
                        .cmp(&b.iteration)
                        .then_with(|| a.created_at.cmp(&b.created_at))
                });
                Ok(items)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {EVOLVE_FLEET_ARTIFACT_COLUMNS}
                     FROM evolve_fleet_artifacts
                     WHERE tenant_id = $1 AND run_id = $2
                     ORDER BY iteration ASC, created_at ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(run_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter()
                    .map(evolve_fleet_artifact_from_row)
                    .collect()
            }
        }
    }
}
