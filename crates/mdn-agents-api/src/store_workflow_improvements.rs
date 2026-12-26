use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::{AppError, AppState, store_backend::StoreBackend};

pub(crate) const EVOLVE_WORKFLOW_IMPROVEMENT_STATUSES: &[&str] = &[
    "diagnosed",
    "trial_completed",
    "no_improvement",
    "blocked_unsafe",
    "blocked_stale",
    "awaiting_promotion_approval",
    "promotion_approved",
    "promotion_dispatched",
    "promoted",
    "outcome_pending",
    "outcome_verified_benefit",
    "regression_quarantined",
    "cancelled",
];

const WORKFLOW_IMPROVEMENT_COLUMNS: &str = "id, tenant_id, team_id, mcp_server_id, session_id, ontology, owner_scope, workflow_id, target_type, base_revision, expected_generation, release_digest, base_body_digest, allow_training, status, version, proposer_subject, evaluator_subject, approver_subject, publisher_subject, diagnosis_json, catalog_json, winning_variant, winning_candidate_digest, active_trial_id, promotion_policy_json, fde_proposal_id, promoted_generation, promoted_revision, promotion_receipt_json, latest_outcome_id, regression_response_json, rollback_fde_proposal_id, evidence_separation_json, stop_reason, created_at, updated_at, promoted_at, completed_at";

const WORKFLOW_IMPROVEMENT_TRIAL_COLUMNS: &str = "id, tenant_id, improvement_id, trial_mode, status, evidence_class, evaluator_subject, foundry_receipt_id, foundry_receipt_digest, dataset_snapshot_digest, train_case_count, holdout_case_count, competing_variants_json, train_rankings_json, holdout_verification_json, safety_gate_json, budget_reservation_id, settled_cost_micros, winning_variant, winning_candidate_digest, block_reason, created_at";

const WORKFLOW_IMPROVEMENT_OUTCOME_COLUMNS: &str = "id, tenant_id, improvement_id, trial_id, observed_generation, baseline_generation, verdict, evidence_class, paired_object_count, consumed_run_count, fixes_count, regressions_count, execution_failures_count, latency_regression_detected, outcome_summary_json, regression_action_json, evidence_layers_json, verified_by, created_at";

#[derive(Debug, Default, Clone)]
pub(crate) struct MemoryWorkflowImprovementsStore {
    pub(crate) improvements: HashMap<Uuid, EvolveWorkflowImprovementRecord>,
    pub(crate) trials: HashMap<Uuid, EvolveWorkflowImprovementTrialRecord>,
    pub(crate) outcomes: HashMap<Uuid, EvolveWorkflowImprovementOutcomeRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct EvolveWorkflowImprovementRecord {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) team_id: Uuid,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) session_id: Option<Uuid>,
    pub(crate) ontology: String,
    pub(crate) owner_scope: String,
    pub(crate) workflow_id: String,
    pub(crate) target_type: String,
    pub(crate) base_revision: i64,
    pub(crate) expected_generation: String,
    pub(crate) release_digest: String,
    pub(crate) base_body_digest: String,
    pub(crate) allow_training: bool,
    pub(crate) status: String,
    pub(crate) version: i64,
    pub(crate) proposer_subject: String,
    pub(crate) evaluator_subject: Option<String>,
    pub(crate) approver_subject: Option<String>,
    pub(crate) publisher_subject: Option<String>,
    pub(crate) diagnosis: Value,
    pub(crate) catalog: Value,
    pub(crate) winning_variant: Option<String>,
    pub(crate) winning_candidate_digest: Option<String>,
    pub(crate) active_trial_id: Option<Uuid>,
    pub(crate) promotion_policy: Value,
    pub(crate) fde_proposal_id: Option<Uuid>,
    pub(crate) promoted_generation: Option<String>,
    pub(crate) promoted_revision: Option<i64>,
    pub(crate) promotion_receipt: Option<Value>,
    pub(crate) latest_outcome_id: Option<Uuid>,
    pub(crate) regression_response: Option<Value>,
    pub(crate) rollback_fde_proposal_id: Option<Uuid>,
    pub(crate) evidence_separation: Value,
    pub(crate) stop_reason: Option<String>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
    pub(crate) promoted_at: Option<DateTime<Utc>>,
    pub(crate) completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct EvolveWorkflowImprovementTrialRecord {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) improvement_id: Uuid,
    pub(crate) trial_mode: String,
    pub(crate) status: String,
    pub(crate) evidence_class: String,
    pub(crate) evaluator_subject: String,
    pub(crate) foundry_receipt_id: Option<String>,
    pub(crate) foundry_receipt_digest: Option<String>,
    pub(crate) dataset_snapshot_digest: String,
    pub(crate) train_case_count: i32,
    pub(crate) holdout_case_count: i32,
    pub(crate) competing_variants: Value,
    pub(crate) train_rankings: Value,
    pub(crate) holdout_verification: Value,
    pub(crate) safety_gate: Value,
    pub(crate) budget_reservation_id: Option<Uuid>,
    pub(crate) settled_cost_micros: i64,
    pub(crate) winning_variant: Option<String>,
    pub(crate) winning_candidate_digest: Option<String>,
    pub(crate) block_reason: Option<String>,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct EvolveWorkflowImprovementOutcomeRecord {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) improvement_id: Uuid,
    pub(crate) trial_id: Uuid,
    pub(crate) observed_generation: String,
    pub(crate) baseline_generation: String,
    pub(crate) verdict: String,
    pub(crate) evidence_class: String,
    pub(crate) paired_object_count: i32,
    pub(crate) consumed_run_count: i32,
    pub(crate) fixes_count: i32,
    pub(crate) regressions_count: i32,
    pub(crate) execution_failures_count: i32,
    pub(crate) latency_regression_detected: bool,
    pub(crate) outcome_summary: Value,
    pub(crate) regression_action: Option<Value>,
    pub(crate) evidence_layers: Value,
    pub(crate) verified_by: String,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EvolveWorkflowImprovementFilter {
    #[serde(default)]
    pub(crate) team_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) workflow_id: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<String>,
}

fn validate_improvement_status(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if EVOLVE_WORKFLOW_IMPROVEMENT_STATUSES.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::bad_request(format!(
            "workflow improvement status must be one of: {}",
            EVOLVE_WORKFLOW_IMPROVEMENT_STATUSES.join(", ")
        )))
    }
}

fn validate_four_eyes_subjects(
    proposer: &str,
    evaluator: Option<&str>,
    approver: Option<&str>,
) -> Result<(), AppError> {
    if let Some(app) = approver {
        let app_norm = app.trim();
        if app_norm.is_empty() {
            return Err(AppError::bad_request("approver_subject must not be empty"));
        }
        if app_norm.eq_ignore_ascii_case(proposer.trim()) {
            return Err(AppError::forbidden(
                "four-eyes policy: proposer cannot approve their own workflow improvement",
            ));
        }
        if let Some(eval) = evaluator
            && app_norm.eq_ignore_ascii_case(eval.trim())
        {
            return Err(AppError::forbidden(
                "independent approval policy: trial evaluator cannot approve promotion",
            ));
        }
    }
    Ok(())
}

fn improvement_from_row(row: PgRow) -> Result<EvolveWorkflowImprovementRecord, AppError> {
    Ok(EvolveWorkflowImprovementRecord {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        team_id: row.try_get("team_id")?,
        mcp_server_id: row.try_get("mcp_server_id")?,
        session_id: row.try_get("session_id")?,
        ontology: row.try_get("ontology")?,
        owner_scope: row.try_get("owner_scope")?,
        workflow_id: row.try_get("workflow_id")?,
        target_type: row.try_get("target_type")?,
        base_revision: row.try_get("base_revision")?,
        expected_generation: row.try_get("expected_generation")?,
        release_digest: row.try_get("release_digest")?,
        base_body_digest: row.try_get("base_body_digest")?,
        allow_training: row.try_get("allow_training")?,
        status: row.try_get("status")?,
        version: row.try_get("version")?,
        proposer_subject: row.try_get("proposer_subject")?,
        evaluator_subject: row.try_get("evaluator_subject")?,
        approver_subject: row.try_get("approver_subject")?,
        publisher_subject: row.try_get("publisher_subject")?,
        diagnosis: row.try_get("diagnosis_json")?,
        catalog: row.try_get("catalog_json")?,
        winning_variant: row.try_get("winning_variant")?,
        winning_candidate_digest: row.try_get("winning_candidate_digest")?,
        active_trial_id: row.try_get("active_trial_id")?,
        promotion_policy: row.try_get("promotion_policy_json")?,
        fde_proposal_id: row.try_get("fde_proposal_id")?,
        promoted_generation: row.try_get("promoted_generation")?,
        promoted_revision: row.try_get("promoted_revision")?,
        promotion_receipt: row.try_get("promotion_receipt_json")?,
        latest_outcome_id: row.try_get("latest_outcome_id")?,
        regression_response: row.try_get("regression_response_json")?,
        rollback_fde_proposal_id: row.try_get("rollback_fde_proposal_id")?,
        evidence_separation: row.try_get("evidence_separation_json")?,
        stop_reason: row.try_get("stop_reason")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        promoted_at: row.try_get("promoted_at")?,
        completed_at: row.try_get("completed_at")?,
    })
}

fn trial_from_row(row: PgRow) -> Result<EvolveWorkflowImprovementTrialRecord, AppError> {
    Ok(EvolveWorkflowImprovementTrialRecord {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        improvement_id: row.try_get("improvement_id")?,
        trial_mode: row.try_get("trial_mode")?,
        status: row.try_get("status")?,
        evidence_class: row.try_get("evidence_class")?,
        evaluator_subject: row.try_get("evaluator_subject")?,
        foundry_receipt_id: row.try_get("foundry_receipt_id")?,
        foundry_receipt_digest: row.try_get("foundry_receipt_digest")?,
        dataset_snapshot_digest: row.try_get("dataset_snapshot_digest")?,
        train_case_count: row.try_get("train_case_count")?,
        holdout_case_count: row.try_get("holdout_case_count")?,
        competing_variants: row.try_get("competing_variants_json")?,
        train_rankings: row.try_get("train_rankings_json")?,
        holdout_verification: row.try_get("holdout_verification_json")?,
        safety_gate: row.try_get("safety_gate_json")?,
        budget_reservation_id: row.try_get("budget_reservation_id")?,
        settled_cost_micros: row.try_get("settled_cost_micros")?,
        winning_variant: row.try_get("winning_variant")?,
        winning_candidate_digest: row.try_get("winning_candidate_digest")?,
        block_reason: row.try_get("block_reason")?,
        created_at: row.try_get("created_at")?,
    })
}

fn outcome_from_row(row: PgRow) -> Result<EvolveWorkflowImprovementOutcomeRecord, AppError> {
    Ok(EvolveWorkflowImprovementOutcomeRecord {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        improvement_id: row.try_get("improvement_id")?,
        trial_id: row.try_get("trial_id")?,
        observed_generation: row.try_get("observed_generation")?,
        baseline_generation: row.try_get("baseline_generation")?,
        verdict: row.try_get("verdict")?,
        evidence_class: row.try_get("evidence_class")?,
        paired_object_count: row.try_get("paired_object_count")?,
        consumed_run_count: row.try_get("consumed_run_count")?,
        fixes_count: row.try_get("fixes_count")?,
        regressions_count: row.try_get("regressions_count")?,
        execution_failures_count: row.try_get("execution_failures_count")?,
        latency_regression_detected: row.try_get("latency_regression_detected")?,
        outcome_summary: row.try_get("outcome_summary_json")?,
        regression_action: row.try_get("regression_action_json")?,
        evidence_layers: row.try_get("evidence_layers_json")?,
        verified_by: row.try_get("verified_by")?,
        created_at: row.try_get("created_at")?,
    })
}

impl AppState {
    pub(crate) async fn insert_evolve_workflow_improvement(
        &self,
        mut record: EvolveWorkflowImprovementRecord,
    ) -> Result<EvolveWorkflowImprovementRecord, AppError> {
        record.tenant_id = self.current_tenant_id();
        record.status = validate_improvement_status(&record.status)?;
        if record.allow_training {
            return Err(AppError::bad_request(
                "governed workflow improvement enforces zero-training diagnosis (allow_training must be false)",
            ));
        }
        validate_four_eyes_subjects(
            &record.proposer_subject,
            record.evaluator_subject.as_deref(),
            record.approver_subject.as_deref(),
        )?;
        record.version = record.version.max(1);
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                store
                    .workflow_improvements
                    .improvements
                    .insert(record.id, record.clone());
                Ok(record)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_workflow_improvements (
                        id, tenant_id, team_id, mcp_server_id, session_id, ontology, owner_scope,
                        workflow_id, target_type, base_revision, expected_generation, release_digest,
                        base_body_digest, allow_training, status, version, proposer_subject,
                        evaluator_subject, approver_subject, publisher_subject, diagnosis_json,
                        catalog_json, winning_variant, winning_candidate_digest, active_trial_id,
                        promotion_policy_json, fde_proposal_id, promoted_generation, promoted_revision,
                        promotion_receipt_json, latest_outcome_id, regression_response_json,
                        rollback_fde_proposal_id, evidence_separation_json, stop_reason, created_at,
                        updated_at, promoted_at, completed_at
                     ) VALUES (
                        $1, $2, $3, $4, $5, $6, $7,
                        $8, $9, $10, $11, $12,
                        $13, $14, $15, $16, $17,
                        $18, $19, $20, $21,
                        $22, $23, $24, $25,
                        $26, $27, $28, $29,
                        $30, $31, $32,
                        $33, $34, $35, $36,
                        $37, $38, $39
                     )
                     RETURNING {WORKFLOW_IMPROVEMENT_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(record.id)
                    .bind(record.tenant_id)
                    .bind(record.team_id)
                    .bind(record.mcp_server_id)
                    .bind(record.session_id)
                    .bind(&record.ontology)
                    .bind(&record.owner_scope)
                    .bind(&record.workflow_id)
                    .bind(&record.target_type)
                    .bind(record.base_revision)
                    .bind(&record.expected_generation)
                    .bind(&record.release_digest)
                    .bind(&record.base_body_digest)
                    .bind(record.allow_training)
                    .bind(&record.status)
                    .bind(record.version)
                    .bind(&record.proposer_subject)
                    .bind(&record.evaluator_subject)
                    .bind(&record.approver_subject)
                    .bind(&record.publisher_subject)
                    .bind(&record.diagnosis)
                    .bind(&record.catalog)
                    .bind(&record.winning_variant)
                    .bind(&record.winning_candidate_digest)
                    .bind(record.active_trial_id)
                    .bind(&record.promotion_policy)
                    .bind(record.fde_proposal_id)
                    .bind(&record.promoted_generation)
                    .bind(record.promoted_revision)
                    .bind(&record.promotion_receipt)
                    .bind(record.latest_outcome_id)
                    .bind(&record.regression_response)
                    .bind(record.rollback_fde_proposal_id)
                    .bind(&record.evidence_separation)
                    .bind(&record.stop_reason)
                    .bind(record.created_at)
                    .bind(record.updated_at)
                    .bind(record.promoted_at)
                    .bind(record.completed_at)
                    .fetch_one(pool)
                    .await?;
                improvement_from_row(row)
            }
        }
    }

    pub(crate) async fn get_evolve_workflow_improvement(
        &self,
        id: Uuid,
    ) -> Result<EvolveWorkflowImprovementRecord, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                store
                    .workflow_improvements
                    .improvements
                    .get(&id)
                    .filter(|row| row.tenant_id == tenant_id)
                    .cloned()
                    .ok_or_else(|| {
                        AppError::not_found(format!("workflow improvement {id} not found"))
                    })
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {WORKFLOW_IMPROVEMENT_COLUMNS}
                     FROM evolve_workflow_improvements
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| {
                        AppError::not_found(format!("workflow improvement {id} not found"))
                    })?;
                improvement_from_row(row)
            }
        }
    }

    pub(crate) async fn list_evolve_workflow_improvements(
        &self,
        filter: &EvolveWorkflowImprovementFilter,
    ) -> Result<Vec<EvolveWorkflowImprovementRecord>, AppError> {
        let tenant_id = self.current_tenant_id();
        let status_filter = filter
            .status
            .as_deref()
            .map(validate_improvement_status)
            .transpose()?;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut items: Vec<_> = store
                    .workflow_improvements
                    .improvements
                    .values()
                    .filter(|row| {
                        row.tenant_id == tenant_id
                            && filter.team_id.is_none_or(|t| row.team_id == t)
                            && filter.mcp_server_id.is_none_or(|s| row.mcp_server_id == s)
                            && filter
                                .workflow_id
                                .as_deref()
                                .is_none_or(|w| row.workflow_id == w.trim())
                            && status_filter.as_deref().is_none_or(|st| row.status == st)
                    })
                    .cloned()
                    .collect();
                items.sort_by(|a, b| {
                    b.created_at
                        .cmp(&a.created_at)
                        .then_with(|| a.id.cmp(&b.id))
                });
                Ok(items)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {WORKFLOW_IMPROVEMENT_COLUMNS}
                     FROM evolve_workflow_improvements
                     WHERE tenant_id = $1
                       AND ($2::uuid IS NULL OR team_id = $2)
                       AND ($3::uuid IS NULL OR mcp_server_id = $3)
                       AND ($4::text IS NULL OR workflow_id = $4)
                       AND ($5::text IS NULL OR status = $5)
                     ORDER BY created_at DESC, id ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(filter.team_id)
                    .bind(filter.mcp_server_id)
                    .bind(filter.workflow_id.as_deref().map(str::trim))
                    .bind(status_filter.as_deref())
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(improvement_from_row).collect()
            }
        }
    }

    pub(crate) async fn update_evolve_workflow_improvement_cas(
        &self,
        expected_version: i64,
        mut updated: EvolveWorkflowImprovementRecord,
    ) -> Result<EvolveWorkflowImprovementRecord, AppError> {
        let tenant_id = self.current_tenant_id();
        updated.tenant_id = tenant_id;
        updated.status = validate_improvement_status(&updated.status)?;
        if updated.allow_training {
            return Err(AppError::bad_request(
                "governed workflow improvement enforces zero-training diagnosis",
            ));
        }
        validate_four_eyes_subjects(
            &updated.proposer_subject,
            updated.evaluator_subject.as_deref(),
            updated.approver_subject.as_deref(),
        )?;
        let next_version = expected_version
            .checked_add(1)
            .ok_or_else(|| AppError::conflict("workflow improvement version overflow"))?;
        updated.version = next_version;
        updated.updated_at = Utc::now();

        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing = store
                    .workflow_improvements
                    .improvements
                    .get_mut(&updated.id)
                    .filter(|row| row.tenant_id == tenant_id)
                    .ok_or_else(|| {
                        AppError::not_found(format!(
                            "workflow improvement {} not found",
                            updated.id
                        ))
                    })?;
                if existing.version != expected_version {
                    return Err(AppError::conflict(format!(
                        "workflow improvement {} concurrent transition conflict (expected version {}, found {})",
                        updated.id, expected_version, existing.version
                    )));
                }
                *existing = updated.clone();
                Ok(updated)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE evolve_workflow_improvements
                     SET status = $4,
                         version = $5,
                         evaluator_subject = $6,
                         approver_subject = $7,
                         publisher_subject = $8,
                         diagnosis_json = $9,
                         catalog_json = $10,
                         winning_variant = $11,
                         winning_candidate_digest = $12,
                         active_trial_id = $13,
                         promotion_policy_json = $14,
                         fde_proposal_id = $15,
                         promoted_generation = $16,
                         promoted_revision = $17,
                         promotion_receipt_json = $18,
                         latest_outcome_id = $19,
                         regression_response_json = $20,
                         rollback_fde_proposal_id = $21,
                         evidence_separation_json = $22,
                         stop_reason = $23,
                         updated_at = $24,
                         promoted_at = $25,
                         completed_at = $26
                     WHERE tenant_id = $1
                       AND id = $2
                       AND version = $3
                     RETURNING {WORKFLOW_IMPROVEMENT_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(updated.id)
                    .bind(expected_version)
                    .bind(&updated.status)
                    .bind(updated.version)
                    .bind(&updated.evaluator_subject)
                    .bind(&updated.approver_subject)
                    .bind(&updated.publisher_subject)
                    .bind(&updated.diagnosis)
                    .bind(&updated.catalog)
                    .bind(&updated.winning_variant)
                    .bind(&updated.winning_candidate_digest)
                    .bind(updated.active_trial_id)
                    .bind(&updated.promotion_policy)
                    .bind(updated.fde_proposal_id)
                    .bind(&updated.promoted_generation)
                    .bind(updated.promoted_revision)
                    .bind(&updated.promotion_receipt)
                    .bind(updated.latest_outcome_id)
                    .bind(&updated.regression_response)
                    .bind(updated.rollback_fde_proposal_id)
                    .bind(&updated.evidence_separation)
                    .bind(&updated.stop_reason)
                    .bind(updated.updated_at)
                    .bind(updated.promoted_at)
                    .bind(updated.completed_at)
                    .fetch_optional(pool)
                    .await?;
                if let Some(row) = row {
                    return improvement_from_row(row);
                }
                let current_version: Option<i64> = sqlx::query_scalar(
                    "SELECT version FROM evolve_workflow_improvements WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(updated.id)
                .fetch_optional(pool)
                .await?;
                match current_version {
                    Some(found) => Err(AppError::conflict(format!(
                        "workflow improvement {} concurrent transition conflict (expected version {}, found {})",
                        updated.id, expected_version, found
                    ))),
                    None => Err(AppError::not_found(format!(
                        "workflow improvement {} not found",
                        updated.id
                    ))),
                }
            }
        }
    }

    pub(crate) async fn insert_evolve_workflow_improvement_trial(
        &self,
        mut trial: EvolveWorkflowImprovementTrialRecord,
    ) -> Result<EvolveWorkflowImprovementTrialRecord, AppError> {
        trial.tenant_id = self.current_tenant_id();
        if trial.evidence_class != "simulation" {
            return Err(AppError::bad_request(
                "paired isolated trials must carry evidence_class = 'simulation'",
            ));
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                store
                    .workflow_improvements
                    .trials
                    .insert(trial.id, trial.clone());
                Ok(trial)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_workflow_improvement_trials (
                        id, tenant_id, improvement_id, trial_mode, status, evidence_class,
                        evaluator_subject, foundry_receipt_id, foundry_receipt_digest,
                        dataset_snapshot_digest, train_case_count, holdout_case_count,
                        competing_variants_json, train_rankings_json, holdout_verification_json,
                        safety_gate_json, budget_reservation_id, settled_cost_micros,
                        winning_variant, winning_candidate_digest, block_reason, created_at
                     ) VALUES (
                        $1, $2, $3, $4, $5, $6,
                        $7, $8, $9,
                        $10, $11, $12,
                        $13, $14, $15,
                        $16, $17, $18,
                        $19, $20, $21, $22
                     )
                     RETURNING {WORKFLOW_IMPROVEMENT_TRIAL_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(trial.id)
                    .bind(trial.tenant_id)
                    .bind(trial.improvement_id)
                    .bind(&trial.trial_mode)
                    .bind(&trial.status)
                    .bind(&trial.evidence_class)
                    .bind(&trial.evaluator_subject)
                    .bind(&trial.foundry_receipt_id)
                    .bind(&trial.foundry_receipt_digest)
                    .bind(&trial.dataset_snapshot_digest)
                    .bind(trial.train_case_count)
                    .bind(trial.holdout_case_count)
                    .bind(&trial.competing_variants)
                    .bind(&trial.train_rankings)
                    .bind(&trial.holdout_verification)
                    .bind(&trial.safety_gate)
                    .bind(trial.budget_reservation_id)
                    .bind(trial.settled_cost_micros)
                    .bind(&trial.winning_variant)
                    .bind(&trial.winning_candidate_digest)
                    .bind(&trial.block_reason)
                    .bind(trial.created_at)
                    .fetch_one(pool)
                    .await?;
                trial_from_row(row)
            }
        }
    }

    pub(crate) async fn list_evolve_workflow_improvement_trials(
        &self,
        improvement_id: Uuid,
    ) -> Result<Vec<EvolveWorkflowImprovementTrialRecord>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut items: Vec<_> = store
                    .workflow_improvements
                    .trials
                    .values()
                    .filter(|t| t.tenant_id == tenant_id && t.improvement_id == improvement_id)
                    .cloned()
                    .collect();
                items.sort_by(|a, b| {
                    a.created_at
                        .cmp(&b.created_at)
                        .then_with(|| a.id.cmp(&b.id))
                });
                Ok(items)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {WORKFLOW_IMPROVEMENT_TRIAL_COLUMNS}
                     FROM evolve_workflow_improvement_trials
                     WHERE tenant_id = $1 AND improvement_id = $2
                     ORDER BY created_at ASC, id ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(improvement_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(trial_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_evolve_workflow_improvement_trial(
        &self,
        improvement_id: Uuid,
        trial_id: Uuid,
    ) -> Result<EvolveWorkflowImprovementTrialRecord, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                store
                    .workflow_improvements
                    .trials
                    .get(&trial_id)
                    .filter(|t| t.tenant_id == tenant_id && t.improvement_id == improvement_id)
                    .cloned()
                    .ok_or_else(|| {
                        AppError::not_found(format!(
                            "workflow improvement trial {trial_id} not found for improvement {improvement_id}"
                        ))
                    })
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {WORKFLOW_IMPROVEMENT_TRIAL_COLUMNS}
                     FROM evolve_workflow_improvement_trials
                     WHERE tenant_id = $1 AND improvement_id = $2 AND id = $3"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(improvement_id)
                    .bind(trial_id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| {
                        AppError::not_found(format!(
                            "workflow improvement trial {trial_id} not found for improvement {improvement_id}"
                        ))
                    })?;
                trial_from_row(row)
            }
        }
    }

    pub(crate) async fn insert_evolve_workflow_improvement_outcome(
        &self,
        mut outcome: EvolveWorkflowImprovementOutcomeRecord,
    ) -> Result<EvolveWorkflowImprovementOutcomeRecord, AppError> {
        outcome.tenant_id = self.current_tenant_id();
        if !matches!(
            outcome.evidence_class.as_str(),
            "simulation" | "real_readback" | "deployment"
        ) {
            return Err(AppError::bad_request(
                "outcome evidence_class must be simulation, real_readback, or deployment",
            ));
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                store
                    .workflow_improvements
                    .outcomes
                    .insert(outcome.id, outcome.clone());
                Ok(outcome)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO evolve_workflow_improvement_outcomes (
                        id, tenant_id, improvement_id, trial_id, observed_generation,
                        baseline_generation, verdict, evidence_class, paired_object_count,
                        consumed_run_count, fixes_count, regressions_count,
                        execution_failures_count, latency_regression_detected,
                        outcome_summary_json, regression_action_json, evidence_layers_json,
                        verified_by, created_at
                     ) VALUES (
                        $1, $2, $3, $4, $5,
                        $6, $7, $8, $9,
                        $10, $11, $12,
                        $13, $14,
                        $15, $16, $17,
                        $18, $19
                     )
                     RETURNING {WORKFLOW_IMPROVEMENT_OUTCOME_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(outcome.id)
                    .bind(outcome.tenant_id)
                    .bind(outcome.improvement_id)
                    .bind(outcome.trial_id)
                    .bind(&outcome.observed_generation)
                    .bind(&outcome.baseline_generation)
                    .bind(&outcome.verdict)
                    .bind(&outcome.evidence_class)
                    .bind(outcome.paired_object_count)
                    .bind(outcome.consumed_run_count)
                    .bind(outcome.fixes_count)
                    .bind(outcome.regressions_count)
                    .bind(outcome.execution_failures_count)
                    .bind(outcome.latency_regression_detected)
                    .bind(&outcome.outcome_summary)
                    .bind(&outcome.regression_action)
                    .bind(&outcome.evidence_layers)
                    .bind(&outcome.verified_by)
                    .bind(outcome.created_at)
                    .fetch_one(pool)
                    .await?;
                outcome_from_row(row)
            }
        }
    }

    pub(crate) async fn list_evolve_workflow_improvement_outcomes(
        &self,
        improvement_id: Uuid,
    ) -> Result<Vec<EvolveWorkflowImprovementOutcomeRecord>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut items: Vec<_> = store
                    .workflow_improvements
                    .outcomes
                    .values()
                    .filter(|o| o.tenant_id == tenant_id && o.improvement_id == improvement_id)
                    .cloned()
                    .collect();
                items.sort_by(|a, b| {
                    a.created_at
                        .cmp(&b.created_at)
                        .then_with(|| a.id.cmp(&b.id))
                });
                Ok(items)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {WORKFLOW_IMPROVEMENT_OUTCOME_COLUMNS}
                     FROM evolve_workflow_improvement_outcomes
                     WHERE tenant_id = $1 AND improvement_id = $2
                     ORDER BY created_at ASC, id ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(improvement_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(outcome_from_row).collect()
            }
        }
    }
}
