use chrono::Utc;
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::{
    AppError, AppState, EVOLVE_FLEET_NODE_ROLES, EVOLVE_FLEET_NODE_STATUSES,
    EVOLVE_FLEET_RUN_STATUSES, EvolveFleetArtifact, EvolveFleetInsight, EvolveFleetNode,
    EvolveFleetRun, EvolveFleetRunFilter,
};

const EVOLVE_FLEET_RUN_COLUMNS: &str = "id, tenant_id, team_id, session_id, manager_plan_id, mcp_server_id, workflow_id, base_revision, title, status, target_json, goal_json, engine_objective, validation_json, limits_json, constraints_json, brief, data_classification, current_iteration, total_spend_usd, total_tokens, blocked_cases_count, eval_dataset_id, baseline_metrics_json, best_candidate_json, evidence_summary_json, fde_proposal_id, resume_count, resume_instructions_json, stop_reason, created_by, created_at, updated_at, completed_at";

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

impl AppState {
    pub(crate) async fn create_evolve_fleet_run(
        &self,
        mut run: EvolveFleetRun,
    ) -> Result<EvolveFleetRun, AppError> {
        run.status = validate_evolve_fleet_run_status(&run.status)?;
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
                        $31, $32, $33, $34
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

    pub(crate) async fn update_evolve_fleet_run(
        &self,
        mut run: EvolveFleetRun,
    ) -> Result<EvolveFleetRun, AppError> {
        run.status = validate_evolve_fleet_run_status(&run.status)?;
        let tenant_id = self.current_tenant_id();
        run.updated_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let entry = store
                    .evolve_fleet_runs
                    .get_mut(&run.id)
                    .filter(|r| r.tenant_id == tenant_id)
                    .ok_or_else(|| AppError::not_found("evolve fleet run not found"))?;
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
                         target_json = $6,
                         goal_json = $7,
                         validation_json = $8,
                         limits_json = $9,
                         constraints_json = $10,
                         brief = $11,
                         current_iteration = $12,
                         total_spend_usd = $13,
                         total_tokens = $14,
                         blocked_cases_count = $15,
                         eval_dataset_id = $16,
                         baseline_metrics_json = $17,
                         best_candidate_json = $18,
                         evidence_summary_json = $19,
                         fde_proposal_id = $20,
                         resume_count = $21,
                         resume_instructions_json = $22,
                         stop_reason = $23,
                         updated_at = $24,
                         completed_at = $25
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {EVOLVE_FLEET_RUN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(run.id)
                    .bind(run.manager_plan_id)
                    .bind(&run.target.base_revision)
                    .bind(&run.status)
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
                    .bind(&run.baseline_metrics)
                    .bind(&run.best_candidate)
                    .bind(&run.evidence_summary)
                    .bind(run.fde_proposal_id)
                    .bind(run.resume_count)
                    .bind(&resume_json)
                    .bind(&run.stop_reason)
                    .bind(run.updated_at)
                    .bind(run.completed_at)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("evolve fleet run not found"))?;
                evolve_fleet_run_from_row(row)
            }
        }
    }

    pub(crate) async fn update_evolve_fleet_run_if_status_not_in(
        &self,
        mut run: EvolveFleetRun,
        disallowed_statuses: &[&str],
    ) -> Result<EvolveFleetRun, AppError> {
        run.status = validate_evolve_fleet_run_status(&run.status)?;
        let tenant_id = self.current_tenant_id();
        run.updated_at = Utc::now();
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
                         target_json = $6,
                         goal_json = $7,
                         validation_json = $8,
                         limits_json = $9,
                         constraints_json = $10,
                         brief = $11,
                         current_iteration = $12,
                         total_spend_usd = $13,
                         total_tokens = $14,
                         blocked_cases_count = $15,
                         eval_dataset_id = $16,
                         baseline_metrics_json = $17,
                         best_candidate_json = $18,
                         evidence_summary_json = $19,
                         fde_proposal_id = $20,
                         resume_count = $21,
                         resume_instructions_json = $22,
                         stop_reason = $23,
                         updated_at = $24,
                         completed_at = $25
                     WHERE tenant_id = $1 AND id = $2
                       AND NOT (status = ANY($26))
                     RETURNING {EVOLVE_FLEET_RUN_COLUMNS}"
                );
                if let Some(row) = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(run.id)
                    .bind(run.manager_plan_id)
                    .bind(&run.target.base_revision)
                    .bind(&run.status)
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
                    .bind(&run.baseline_metrics)
                    .bind(&run.best_candidate)
                    .bind(&run.evidence_summary)
                    .bind(run.fde_proposal_id)
                    .bind(run.resume_count)
                    .bind(&resume_json)
                    .bind(&run.stop_reason)
                    .bind(run.updated_at)
                    .bind(run.completed_at)
                    .bind(&disallowed)
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_fleet_run_from_row(row);
                }
                let existing = self.get_evolve_fleet_run(run.id).await?;
                Err(AppError::conflict(format!(
                    "evolve fleet run concurrently transitioned to status '{}' and cannot be modified",
                    existing.status
                )))
            }
        }
    }

    pub(crate) async fn claim_evolve_fleet_run_for_execution(
        &self,
        id: Uuid,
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
                        "evolve fleet run is already executing; concurrent execution is forbidden",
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
                entry.stop_reason = None;
                entry.updated_at = now;
                Ok(entry.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_fleet_runs
                     SET status = 'running',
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
                    .fetch_optional(pool)
                    .await?
                {
                    return evolve_fleet_run_from_row(row);
                }
                let existing = self.get_evolve_fleet_run(id).await?;
                if existing.status == "running" {
                    return Err(AppError::conflict(
                        "evolve fleet run is already executing; concurrent execution is forbidden",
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
