use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::{AppError, AppState, McpServerRecord};

pub(crate) const FDE_PROPOSAL_STATUSES: &[&str] = &[
    "draft",
    "blocked_by_gate",
    "gate_blocked",
    "awaiting_human_approval",
    "approved",
    "rejected",
    "continued",
    "completed",
    "cancelled",
    "awaiting_verification",
    "applied",
    "execution_failed",
];

const FDE_PROPOSAL_COLUMNS: &str = "id, tenant_id, team_id, project_id, mcp_server_id, work_item_id, approval_id, agent_release_id, title, goal, status, approval_required, blocking_reasons, input_samples, generated_changes, catalog_resource_count, impact_plan, sample_diff_digest, sample_diff_response, unified_bundle, evolve_result, approved_by, approved_at, approval_comment, rejected_by, rejected_at, rejection_reason, cancelled_by, cancelled_at, cancel_reason, delivery_readback, applied_by, applied_at, execution_receipt, created_by, created_at, updated_at, mode, artifact, artifact_digest, diff_summary, verification_receipt";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FdeProposalAuditEntry {
    pub(crate) id: Uuid,
    pub(crate) action: String,
    pub(crate) actor_type: String,
    pub(crate) details: Value,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FdeProposalRecord {
    pub(crate) id: Uuid,
    pub(crate) proposal_id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) team_id: Uuid,
    pub(crate) project_id: Option<Uuid>,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) work_item_id: Option<Uuid>,
    pub(crate) approval_id: Option<Uuid>,
    pub(crate) agent_release_id: Option<Uuid>,
    pub(crate) title: String,
    pub(crate) goal: String,
    pub(crate) status: String,
    pub(crate) approval_required: bool,
    pub(crate) blocking_reasons: Vec<String>,
    pub(crate) input_samples: Value,
    pub(crate) generated_changes: Value,
    pub(crate) catalog_resource_count: i64,
    pub(crate) impact_plan: Value,
    pub(crate) sample_diff_digest: Option<String>,
    pub(crate) sample_diff_response: Option<Value>,
    pub(crate) unified_bundle: Option<Value>,
    pub(crate) evolve_result: Option<Value>,
    pub(crate) approved_by: Option<String>,
    pub(crate) approved_at: Option<DateTime<Utc>>,
    pub(crate) approval_comment: Option<String>,
    pub(crate) rejected_by: Option<String>,
    pub(crate) rejected_at: Option<DateTime<Utc>>,
    pub(crate) rejection_reason: Option<String>,
    pub(crate) cancelled_by: Option<String>,
    pub(crate) cancelled_at: Option<DateTime<Utc>>,
    pub(crate) cancel_reason: Option<String>,
    pub(crate) delivery_readback: Option<Value>,
    pub(crate) applied_by: Option<String>,
    pub(crate) applied_at: Option<DateTime<Utc>>,
    pub(crate) execution_receipt: Option<Value>,
    pub(crate) created_by: String,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) artifact: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) diff_summary: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) verification_receipt: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) viewer_subject_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) viewer_can_approve: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) viewer_approval_block_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) audit_history: Vec<FdeProposalAuditEntry>,
}

impl FdeProposalRecord {
    pub(crate) fn attach_viewer_four_eyes_context(&mut self, viewer_subject_id: &str) {
        let subject = viewer_subject_id.trim().to_string();
        let is_creator = subject.eq_ignore_ascii_case(self.created_by.trim());
        self.viewer_subject_id = Some(subject);
        if self.status == "awaiting_human_approval" {
            if is_creator {
                self.viewer_can_approve = Some(false);
                self.viewer_approval_block_reason = Some(
                    "four-eyes policy: proposal creator cannot self-approve; an independent reviewer must approve this proposal".to_string(),
                );
            } else {
                self.viewer_can_approve = Some(true);
                self.viewer_approval_block_reason = None;
            }
        } else {
            self.viewer_can_approve = Some(false);
            self.viewer_approval_block_reason = None;
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct FdeProposalFilter {
    #[serde(default)]
    pub(crate) team_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(default)]
    pub(crate) mode: Option<String>,
    #[serde(default)]
    pub(crate) target_ontology: Option<String>,
    #[serde(default)]
    pub(crate) ontology: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct FdeProposalTransitionUpdate {
    pub(crate) new_status: String,
    pub(crate) approved_by: Option<String>,
    pub(crate) approved_at: Option<DateTime<Utc>>,
    pub(crate) approval_comment: Option<String>,
    pub(crate) rejected_by: Option<String>,
    pub(crate) rejected_at: Option<DateTime<Utc>>,
    pub(crate) rejection_reason: Option<String>,
    pub(crate) cancelled_by: Option<String>,
    pub(crate) cancelled_at: Option<DateTime<Utc>>,
    pub(crate) cancel_reason: Option<String>,
    pub(crate) delivery_readback: Option<Value>,
    pub(crate) applied_by: Option<String>,
    pub(crate) applied_at: Option<DateTime<Utc>>,
    pub(crate) execution_receipt: Option<Value>,
    pub(crate) updated_at: DateTime<Utc>,
}

fn fde_proposal_from_row(row: PgRow) -> Result<FdeProposalRecord, AppError> {
    let id: Uuid = row.try_get("id")?;
    let blocking_reasons_val: Value = row.try_get("blocking_reasons")?;
    let blocking_reasons: Vec<String> =
        serde_json::from_value(blocking_reasons_val).map_err(|err| {
            AppError::internal(format!("invalid fde_proposals.blocking_reasons: {err}"))
        })?;
    Ok(FdeProposalRecord {
        id,
        proposal_id: id,
        tenant_id: row.try_get("tenant_id")?,
        team_id: row.try_get("team_id")?,
        project_id: row.try_get("project_id")?,
        mcp_server_id: row.try_get("mcp_server_id")?,
        work_item_id: row.try_get("work_item_id")?,
        approval_id: row.try_get("approval_id")?,
        agent_release_id: row.try_get("agent_release_id")?,
        title: row.try_get("title")?,
        goal: row.try_get("goal")?,
        status: row.try_get("status")?,
        approval_required: row.try_get("approval_required")?,
        blocking_reasons,
        input_samples: row.try_get("input_samples")?,
        generated_changes: row.try_get("generated_changes")?,
        catalog_resource_count: row.try_get("catalog_resource_count")?,
        impact_plan: row.try_get("impact_plan")?,
        sample_diff_digest: row.try_get("sample_diff_digest")?,
        sample_diff_response: row.try_get("sample_diff_response")?,
        unified_bundle: row.try_get("unified_bundle")?,
        evolve_result: row.try_get("evolve_result")?,
        approved_by: row.try_get("approved_by")?,
        approved_at: row.try_get("approved_at")?,
        approval_comment: row.try_get("approval_comment")?,
        rejected_by: row.try_get("rejected_by")?,
        rejected_at: row.try_get("rejected_at")?,
        rejection_reason: row.try_get("rejection_reason")?,
        cancelled_by: row.try_get("cancelled_by")?,
        cancelled_at: row.try_get("cancelled_at")?,
        cancel_reason: row.try_get("cancel_reason")?,
        delivery_readback: row.try_get("delivery_readback")?,
        applied_by: row.try_get("applied_by").unwrap_or(None),
        applied_at: row.try_get("applied_at").unwrap_or(None),
        execution_receipt: row.try_get("execution_receipt").unwrap_or(None),
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        mode: row.try_get("mode").unwrap_or(None),
        artifact: row.try_get("artifact").unwrap_or(None),
        artifact_digest: row.try_get("artifact_digest").unwrap_or(None),
        diff_summary: row.try_get("diff_summary").unwrap_or(None),
        verification_receipt: row.try_get("verification_receipt").unwrap_or(None),
        viewer_subject_id: None,
        viewer_can_approve: None,
        viewer_approval_block_reason: None,
        audit_history: Vec::new(),
    })
}

pub(crate) fn validate_fde_proposal_status(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if FDE_PROPOSAL_STATUSES.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::bad_request(format!(
            "status must be one of: {}",
            FDE_PROPOSAL_STATUSES.join(", ")
        )))
    }
}

impl AppState {
    pub(crate) async fn create_fde_proposal(
        &self,
        mut proposal: FdeProposalRecord,
    ) -> Result<FdeProposalRecord, AppError> {
        proposal.proposal_id = proposal.id;
        proposal.status = validate_fde_proposal_status(&proposal.status)?;
        proposal.mode = crate::validate_optional_fde_mode(proposal.mode.as_deref())?.map(|m| m.id);
        if let Some(raw_artifact) = proposal.artifact.as_ref() {
            let (normalized, digest) = crate::validate_fde_proposal_artifact(raw_artifact)?;
            proposal.artifact = Some(normalized);
            if proposal.artifact_digest.is_none() {
                proposal.artifact_digest = Some(digest);
            }
        }
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut guard = inner.write().await;
                guard.fde_proposals.insert(proposal.id, proposal.clone());
                Ok(proposal)
            }
            StoreBackend::Postgres(pool) => {
                let blocking_reasons_json = serde_json::to_value(&proposal.blocking_reasons)?;
                let sql = format!(
                    "INSERT INTO fde_proposals
                        ({FDE_PROPOSAL_COLUMNS})
                     VALUES (
                        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                        $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
                        $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
                        $31, $32, $33, $34, $35, $36, $37, $38, $39, $40,
                        $41, $42
                     )
                     RETURNING {FDE_PROPOSAL_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(proposal.id)
                    .bind(proposal.tenant_id)
                    .bind(proposal.team_id)
                    .bind(proposal.project_id)
                    .bind(proposal.mcp_server_id)
                    .bind(proposal.work_item_id)
                    .bind(proposal.approval_id)
                    .bind(proposal.agent_release_id)
                    .bind(&proposal.title)
                    .bind(&proposal.goal)
                    .bind(&proposal.status)
                    .bind(proposal.approval_required)
                    .bind(blocking_reasons_json)
                    .bind(&proposal.input_samples)
                    .bind(&proposal.generated_changes)
                    .bind(proposal.catalog_resource_count)
                    .bind(&proposal.impact_plan)
                    .bind(&proposal.sample_diff_digest)
                    .bind(&proposal.sample_diff_response)
                    .bind(&proposal.unified_bundle)
                    .bind(&proposal.evolve_result)
                    .bind(&proposal.approved_by)
                    .bind(proposal.approved_at)
                    .bind(&proposal.approval_comment)
                    .bind(&proposal.rejected_by)
                    .bind(proposal.rejected_at)
                    .bind(&proposal.rejection_reason)
                    .bind(&proposal.cancelled_by)
                    .bind(proposal.cancelled_at)
                    .bind(&proposal.cancel_reason)
                    .bind(&proposal.delivery_readback)
                    .bind(&proposal.applied_by)
                    .bind(proposal.applied_at)
                    .bind(&proposal.execution_receipt)
                    .bind(&proposal.created_by)
                    .bind(proposal.created_at)
                    .bind(proposal.updated_at)
                    .bind(&proposal.mode)
                    .bind(&proposal.artifact)
                    .bind(&proposal.artifact_digest)
                    .bind(&proposal.diff_summary)
                    .bind(&proposal.verification_receipt)
                    .fetch_one(pool)
                    .await?;
                fde_proposal_from_row(row)
            }
        }
    }

    pub(crate) async fn list_fde_proposals(
        &self,
        filter: &FdeProposalFilter,
    ) -> Result<Vec<FdeProposalRecord>, AppError> {
        let tenant_id = self.current_tenant_id();
        let status_filter = filter
            .status
            .as_deref()
            .map(validate_fde_proposal_status)
            .transpose()?;
        let mode_filter = crate::validate_optional_fde_mode(filter.mode.as_deref())?.map(|m| m.id);
        let ontology_filter = crate::resolve_ontology_scope_filter(
            filter.target_ontology.as_deref(),
            filter.ontology.as_deref(),
        )?;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut rows: Vec<FdeProposalRecord> = store
                    .fde_proposals
                    .values()
                    .filter(|p| p.tenant_id == tenant_id)
                    .filter(|p| filter.team_id.is_none_or(|tid| p.team_id == tid))
                    .filter(|p| {
                        filter
                            .mcp_server_id
                            .is_none_or(|sid| p.mcp_server_id == sid)
                    })
                    .filter(|p| status_filter.as_deref().is_none_or(|st| p.status == st))
                    .filter(|p| {
                        mode_filter
                            .as_deref()
                            .is_none_or(|m| p.mode.as_deref() == Some(m))
                    })
                    .filter(|p| {
                        ontology_filter.as_deref().is_none_or(|wanted| {
                            proposal_effective_ontology(p, &store.mcp_servers)
                                .is_some_and(|actual| actual.eq_ignore_ascii_case(wanted))
                        })
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|left, right| {
                    right
                        .created_at
                        .cmp(&left.created_at)
                        .then_with(|| left.id.cmp(&right.id))
                });
                Ok(rows)
            }
            StoreBackend::Postgres(pool) => {
                let aliased_columns = FDE_PROPOSAL_COLUMNS
                    .split(", ")
                    .map(|col| format!("p.{col}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!(
                    "SELECT {aliased_columns}
                     FROM fde_proposals AS p
                     LEFT JOIN mcp_servers AS s
                       ON s.tenant_id = p.tenant_id
                      AND s.id = p.mcp_server_id
                     WHERE p.tenant_id = $1
                       AND ($2::uuid IS NULL OR p.team_id = $2)
                       AND ($3::uuid IS NULL OR p.mcp_server_id = $3)
                       AND ($4::text IS NULL OR p.status = $4)
                       AND ($5::text IS NULL OR p.mode = $5)
                       AND (
                           $6::text IS NULL
                           OR LOWER(COALESCE(
                               NULLIF(BTRIM(p.artifact ->> 'target_ontology'), ''),
                               NULLIF(BTRIM(p.impact_plan ->> 'ontology'), ''),
                               NULLIF(BTRIM(s.config ->> 'pinned_ontology'), '')
                           )) = LOWER($6)
                       )
                     ORDER BY p.created_at DESC, p.id ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(filter.team_id)
                    .bind(filter.mcp_server_id)
                    .bind(status_filter)
                    .bind(mode_filter)
                    .bind(ontology_filter)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter().map(fde_proposal_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_fde_proposal(&self, id: Uuid) -> Result<FdeProposalRecord, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .fde_proposals
                .get(&id)
                .filter(|p| p.tenant_id == tenant_id)
                .cloned()
                .ok_or_else(|| AppError::not_found("FDE proposal not found")),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {FDE_PROPOSAL_COLUMNS}
                     FROM fde_proposals
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("FDE proposal not found"))?;
                fde_proposal_from_row(row)
            }
        }
    }

    pub(crate) async fn transition_fde_proposal(
        &self,
        id: Uuid,
        allowed_from_statuses: &[&str],
        update: FdeProposalTransitionUpdate,
    ) -> Result<FdeProposalRecord, AppError> {
        self.transition_fde_proposal_with_evolve_sync(id, allowed_from_statuses, update, None)
            .await
    }

    pub(crate) async fn transition_fde_proposal_with_evolve_sync(
        &self,
        id: Uuid,
        allowed_from_statuses: &[&str],
        update: FdeProposalTransitionUpdate,
        evolve_sync: Option<(&str, &str)>,
    ) -> Result<FdeProposalRecord, AppError> {
        let tenant_id = self.current_tenant_id();
        let target_status = validate_fde_proposal_status(&update.new_status)?;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut guard = inner.write().await;
                let updated = {
                    let existing = guard
                        .fde_proposals
                        .get_mut(&id)
                        .filter(|p| p.tenant_id == tenant_id)
                        .ok_or_else(|| AppError::not_found("FDE proposal not found"))?;
                    if !allowed_from_statuses.contains(&existing.status.as_str()) {
                        return Err(AppError::conflict(format!(
                            "FDE proposal in status '{}' cannot transition to '{}'",
                            existing.status, target_status
                        )));
                    }
                    if update.execution_receipt.is_some()
                        && existing.execution_receipt.is_some()
                        && existing.status != "awaiting_verification"
                    {
                        return Err(AppError::conflict(
                            "FDE proposal already has an immutable execution_receipt",
                        ));
                    }
                    existing.status = target_status;
                    if update.approved_by.is_some() {
                        existing.approved_by = update.approved_by;
                    }
                    if update.approved_at.is_some() {
                        existing.approved_at = update.approved_at;
                    }
                    if update.approval_comment.is_some() {
                        existing.approval_comment = update.approval_comment;
                    }
                    if update.rejected_by.is_some() {
                        existing.rejected_by = update.rejected_by;
                    }
                    if update.rejected_at.is_some() {
                        existing.rejected_at = update.rejected_at;
                    }
                    if update.rejection_reason.is_some() {
                        existing.rejection_reason = update.rejection_reason;
                    }
                    if update.cancelled_by.is_some() {
                        existing.cancelled_by = update.cancelled_by;
                    }
                    if update.cancelled_at.is_some() {
                        existing.cancelled_at = update.cancelled_at;
                    }
                    if update.cancel_reason.is_some() {
                        existing.cancel_reason = update.cancel_reason;
                    }
                    if update.delivery_readback.is_some() {
                        existing.delivery_readback = update.delivery_readback;
                    }
                    if update.execution_receipt.is_some() {
                        existing.execution_receipt = update.execution_receipt;
                    }
                    if update.applied_by.is_some() {
                        existing.applied_by = update.applied_by;
                    }
                    if update.applied_at.is_some() {
                        existing.applied_at = update.applied_at;
                    }
                    existing.updated_at = update.updated_at;
                    existing.clone()
                };
                if let Some((next_run_status, stop_reason)) = evolve_sync {
                    for run in guard.evolve_fleet_runs.values_mut() {
                        if run.tenant_id == tenant_id
                            && run.fde_proposal_id == Some(updated.id)
                            && !matches!(run.status.as_str(), "cancelled" | "applied")
                        {
                            run.status = next_run_status.to_string();
                            run.stop_reason = Some(stop_reason.to_string());
                            run.version = run.version.saturating_add(1);
                            run.updated_at = update.updated_at;
                            if next_run_status == "applied" {
                                run.completed_at = Some(update.updated_at);
                            }
                        }
                    }
                }
                Ok(updated)
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let select_sql = format!(
                    "SELECT {FDE_PROPOSAL_COLUMNS}
                     FROM fde_proposals
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE"
                );
                let current_row = sqlx::query(&select_sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("FDE proposal not found"))?;
                let mut current = fde_proposal_from_row(current_row)?;
                if !allowed_from_statuses.contains(&current.status.as_str()) {
                    return Err(AppError::conflict(format!(
                        "FDE proposal in status '{}' cannot transition to '{}'",
                        current.status, target_status
                    )));
                }
                if update.approved_by.is_some() {
                    current.approved_by = update.approved_by;
                }
                if update.approved_at.is_some() {
                    current.approved_at = update.approved_at;
                }
                if update.approval_comment.is_some() {
                    current.approval_comment = update.approval_comment;
                }
                if update.rejected_by.is_some() {
                    current.rejected_by = update.rejected_by;
                }
                if update.rejected_at.is_some() {
                    current.rejected_at = update.rejected_at;
                }
                if update.rejection_reason.is_some() {
                    current.rejection_reason = update.rejection_reason;
                }
                if update.cancelled_by.is_some() {
                    current.cancelled_by = update.cancelled_by;
                }
                if update.cancelled_at.is_some() {
                    current.cancelled_at = update.cancelled_at;
                }
                if update.cancel_reason.is_some() {
                    current.cancel_reason = update.cancel_reason;
                }
                if update.delivery_readback.is_some() {
                    current.delivery_readback = update.delivery_readback;
                }
                if update.execution_receipt.is_some() {
                    if current.execution_receipt.is_some()
                        && current.status != "awaiting_verification"
                    {
                        return Err(AppError::conflict(
                            "FDE proposal already has an immutable execution_receipt",
                        ));
                    }
                    current.execution_receipt = update.execution_receipt;
                }
                if update.applied_by.is_some() {
                    current.applied_by = update.applied_by;
                }
                if update.applied_at.is_some() {
                    current.applied_at = update.applied_at;
                }
                let update_sql = format!(
                    "UPDATE fde_proposals
                     SET status = $3,
                         approved_by = $4,
                         approved_at = $5,
                         approval_comment = $6,
                         rejected_by = $7,
                         rejected_at = $8,
                         rejection_reason = $9,
                         cancelled_by = $10,
                         cancelled_at = $11,
                         cancel_reason = $12,
                         delivery_readback = $13,
                         applied_by = $14,
                         applied_at = $15,
                         execution_receipt = $16,
                         updated_at = $17
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {FDE_PROPOSAL_COLUMNS}"
                );
                let updated_row = sqlx::query(&update_sql)
                    .bind(tenant_id)
                    .bind(id)
                    .bind(&target_status)
                    .bind(&current.approved_by)
                    .bind(current.approved_at)
                    .bind(&current.approval_comment)
                    .bind(&current.rejected_by)
                    .bind(current.rejected_at)
                    .bind(&current.rejection_reason)
                    .bind(&current.cancelled_by)
                    .bind(current.cancelled_at)
                    .bind(&current.cancel_reason)
                    .bind(&current.delivery_readback)
                    .bind(&current.applied_by)
                    .bind(current.applied_at)
                    .bind(&current.execution_receipt)
                    .bind(update.updated_at)
                    .fetch_one(&mut *tx)
                    .await?;
                let updated = fde_proposal_from_row(updated_row)?;
                if let Some((next_run_status, stop_reason)) = evolve_sync {
                    sqlx::query(
                        "UPDATE evolve_fleet_runs
                         SET status = $3,
                             stop_reason = $4,
                             version = version + 1,
                             updated_at = $5,
                             completed_at = CASE WHEN $3 = 'applied' THEN $5 ELSE completed_at END
                         WHERE tenant_id = $1
                           AND fde_proposal_id = $2
                           AND status NOT IN ('cancelled', 'applied')",
                    )
                    .bind(tenant_id)
                    .bind(updated.id)
                    .bind(next_run_status)
                    .bind(stop_reason)
                    .bind(update.updated_at)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
                Ok(updated)
            }
        }
    }
}

fn proposal_effective_ontology<'a>(
    proposal: &'a FdeProposalRecord,
    mcp_servers: &'a HashMap<Uuid, McpServerRecord>,
) -> Option<&'a str> {
    proposal
        .artifact
        .as_ref()
        .and_then(|artifact| artifact.get("target_ontology"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            proposal
                .impact_plan
                .get("ontology")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .or_else(|| {
            mcp_servers
                .get(&proposal.mcp_server_id)
                .and_then(|server| server.config.get("pinned_ontology"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
}
