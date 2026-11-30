use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::Row;
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::store_rows::policy_revision_from_row;
use crate::{
    AppError, AppState, CreatePolicyRevision, PolicyConfig, PolicyRevision, PolicyRevisionGate,
    PolicyRollbackResult, PolicyRuntimeStatus, enforce_policy_activation_window,
    policy_revision_rollout_percent,
};

impl AppState {
    pub(crate) async fn list_policy_revisions(&self) -> Result<Vec<PolicyRevision>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut revisions: Vec<_> = inner
                    .read()
                    .await
                    .policy_revisions
                    .values()
                    .cloned()
                    .collect();
                revisions.sort_by_key(|revision| revision.created_at);
                revisions.reverse();
                Ok(revisions)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at
                     FROM policy_revisions
                     WHERE tenant_id = $1
                     ORDER BY created_at DESC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(policy_revision_from_row).collect()
            }
        }
    }

    pub(crate) async fn create_policy_revision(
        &self,
        input: CreatePolicyRevision,
        created_by: String,
    ) -> Result<PolicyRevision, AppError> {
        let revision = PolicyRevision {
            id: Uuid::new_v4(),
            name: input.name,
            body: input.body,
            status: "draft".to_string(),
            created_by: Some(created_by),
            created_at: Utc::now(),
            activated_at: None,
            gate_status: None,
            gate_result: json!({}),
            gated_at: None,
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if store
                    .policy_revisions
                    .values()
                    .any(|existing| existing.name == revision.name)
                {
                    return Err(AppError::bad_request("policy revision name already exists"));
                }
                store.policy_revisions.insert(revision.id, revision.clone());
            }
            StoreBackend::Postgres(pool) => {
                let insert_result = sqlx::query(
                    "INSERT INTO policy_revisions (id, tenant_id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                )
                .bind(revision.id)
                .bind(self.current_tenant_id())
                .bind(&revision.name)
                .bind(&revision.body)
                .bind(&revision.status)
                .bind(&revision.created_by)
                .bind(revision.created_at)
                .bind(revision.activated_at)
                .bind(&revision.gate_status)
                .bind(&revision.gate_result)
                .bind(revision.gated_at)
                .execute(pool)
                .await;
                if let Err(error) = insert_result {
                    if let sqlx::Error::Database(db_error) = &error
                        && db_error.code().as_deref() == Some("23505")
                    {
                        return Err(AppError::bad_request("policy revision name already exists"));
                    }
                    return Err(error.into());
                }
            }
        }
        Ok(revision)
    }

    pub(crate) async fn get_policy_revision(&self, id: Uuid) -> Result<PolicyRevision, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .policy_revisions
                .get(&id)
                .cloned()
                .ok_or_else(|| AppError::not_found("policy revision not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at
                     FROM policy_revisions
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("policy revision not found"))?;
                policy_revision_from_row(row)
            }
        }
    }

    pub(crate) async fn update_policy_revision_gate(
        &self,
        gate: &PolicyRevisionGate,
    ) -> Result<PolicyRevision, AppError> {
        let gate_result = serde_json::to_value(gate)?;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let revision = store
                    .policy_revisions
                    .get_mut(&gate.revision_id)
                    .ok_or_else(|| AppError::not_found("policy revision not found"))?;
                revision.gate_status = Some(gate.status.clone());
                revision.gate_result = gate_result;
                revision.gated_at = Some(gate.checked_at);
                Ok(revision.clone())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE policy_revisions
                     SET gate_status = $3, gate_result = $4, gated_at = $5
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at",
                )
                .bind(self.current_tenant_id())
                .bind(gate.revision_id)
                .bind(&gate.status)
                .bind(&gate_result)
                .bind(gate.checked_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("policy revision not found"))?;
                policy_revision_from_row(row)
            }
        }
    }

    pub(crate) async fn activate_policy_revision_with_rollout(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
    ) -> Result<(PolicyRevision, PolicyConfig, u8), AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let (current_active_id, current_staged_id) = {
                    let runtime = self.policy.read().await;
                    runtime
                        .tenants
                        .get(&tenant_id)
                        .map(|entry| {
                            (
                                entry.active_revision_id,
                                entry.staged.as_ref().map(|staged| staged.revision_id),
                            )
                        })
                        .unwrap_or((None, None))
                };
                let (updated, parsed_policy, rollout_percent) = {
                    let mut store = inner.write().await;
                    let existing = store
                        .policy_revisions
                        .get(&id)
                        .cloned()
                        .ok_or_else(|| AppError::not_found("policy revision not found"))?;
                    if existing.gate_status.as_deref() != Some("passed") {
                        return Err(AppError::bad_request(
                            "policy revision must pass rollout gate before activation",
                        ));
                    }
                    enforce_policy_activation_window(&existing, now)?;
                    let parsed_policy = serde_json::from_value::<PolicyConfig>(
                        existing.body.clone(),
                    )
                    .map_err(|error| {
                        AppError::bad_request(format!("invalid activated policy: {error}"))
                    })?;
                    let rollout_percent = policy_revision_rollout_percent(&existing);
                    if rollout_percent >= 100 {
                        for revision in store.policy_revisions.values_mut() {
                            if revision.id != id && revision.status == "active" {
                                if Some(revision.id) == current_staged_id
                                    && Some(revision.id) != current_active_id
                                {
                                    revision.activated_at = None;
                                }
                                revision.status = "archived".to_string();
                            }
                        }
                        let revision = store
                            .policy_revisions
                            .get_mut(&id)
                            .ok_or_else(|| AppError::not_found("policy revision not found"))?;
                        revision.status = "active".to_string();
                        revision.activated_at = Some(now);
                        (revision.clone(), parsed_policy, rollout_percent)
                    } else {
                        if let Some(prev_staged_id) = current_staged_id
                            && prev_staged_id != id
                            && Some(prev_staged_id) != current_active_id
                            && let Some(prev_staged) =
                                store.policy_revisions.get_mut(&prev_staged_id)
                        {
                            prev_staged.status = "archived".to_string();
                            prev_staged.activated_at = None;
                        }
                        let revision = store
                            .policy_revisions
                            .get_mut(&id)
                            .ok_or_else(|| AppError::not_found("policy revision not found"))?;
                        revision.status = "active".to_string();
                        if Some(id) != current_active_id {
                            revision.activated_at = None;
                        }
                        (revision.clone(), parsed_policy, rollout_percent)
                    }
                };
                self.activate_runtime_policy(updated.id, parsed_policy.clone(), rollout_percent)
                    .await;
                Ok((updated, parsed_policy, rollout_percent))
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                // Consistent lock order across activate/cancel/rollback:
                // 1) tenant_policy_runtime_state FOR UPDATE, 2) policy_revisions FOR UPDATE.
                let state_row = sqlx::query(
                    "SELECT active_revision_id, staged_revision_id
                     FROM tenant_policy_runtime_state
                     WHERE tenant_id = $1
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .fetch_optional(&mut *tx)
                .await?;
                let (state_row_exists, current_active_id, current_staged_id) = match state_row {
                    Some(row) => (
                        true,
                        row.try_get::<Option<Uuid>, _>("active_revision_id")?,
                        row.try_get::<Option<Uuid>, _>("staged_revision_id")?,
                    ),
                    None => (false, None, None),
                };

                let existing = sqlx::query(
                    "SELECT id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at
                     FROM policy_revisions
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("policy revision not found"))
                .and_then(policy_revision_from_row)?;

                if existing.gate_status.as_deref() != Some("passed") {
                    return Err(AppError::bad_request(
                        "policy revision must pass rollout gate before activation",
                    ));
                }
                enforce_policy_activation_window(&existing, now)?;
                let parsed_policy = serde_json::from_value::<PolicyConfig>(existing.body.clone())
                    .map_err(|error| {
                    AppError::bad_request(format!("invalid activated policy: {error}"))
                })?;
                let rollout_percent = policy_revision_rollout_percent(&existing);

                let updated = if rollout_percent >= 100 {
                    if let Some(prev_staged_id) = current_staged_id
                        && prev_staged_id != id
                        && Some(prev_staged_id) != current_active_id
                    {
                        sqlx::query(
                            "UPDATE policy_revisions
                             SET status = 'archived', activated_at = NULL
                             WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                        )
                        .bind(tenant_id)
                        .bind(prev_staged_id)
                        .execute(&mut *tx)
                        .await?;
                    }
                    sqlx::query(
                        "UPDATE policy_revisions
                         SET status = 'archived'
                         WHERE tenant_id = $1 AND status = 'active' AND id <> $2",
                    )
                    .bind(tenant_id)
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                    let row = sqlx::query(
                        "UPDATE policy_revisions
                         SET status = 'active', activated_at = $3
                         WHERE tenant_id = $1 AND id = $2
                         RETURNING id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at",
                    )
                    .bind(tenant_id)
                    .bind(existing.id)
                    .bind(now)
                    .fetch_one(&mut *tx)
                    .await?;
                    sqlx::query(
                        "INSERT INTO tenant_policy_runtime_state
                            (tenant_id, active_revision_id, staged_revision_id, staged_rollout_percent, updated_at)
                         VALUES ($1, $2, NULL, NULL, $3)
                         ON CONFLICT (tenant_id) DO UPDATE
                         SET active_revision_id = EXCLUDED.active_revision_id,
                             staged_revision_id = NULL,
                             staged_rollout_percent = NULL,
                             updated_at = EXCLUDED.updated_at",
                    )
                    .bind(tenant_id)
                    .bind(existing.id)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                    policy_revision_from_row(row)?
                } else {
                    let preserved_active_id = if state_row_exists {
                        current_active_id
                    } else {
                        sqlx::query_scalar(
                            "SELECT id
                             FROM policy_revisions
                             WHERE tenant_id = $1 AND status = 'active' AND id <> $2
                             ORDER BY activated_at DESC NULLS LAST, created_at DESC
                             LIMIT 1",
                        )
                        .bind(tenant_id)
                        .bind(id)
                        .fetch_optional(&mut *tx)
                        .await?
                    };
                    if let Some(prev_staged_id) = current_staged_id
                        && prev_staged_id != id
                        && Some(prev_staged_id) != preserved_active_id
                    {
                        sqlx::query(
                            "UPDATE policy_revisions
                             SET status = 'archived', activated_at = NULL
                             WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                        )
                        .bind(tenant_id)
                        .bind(prev_staged_id)
                        .execute(&mut *tx)
                        .await?;
                    }
                    let row = if Some(id) == preserved_active_id {
                        sqlx::query(
                            "UPDATE policy_revisions
                             SET status = 'active'
                             WHERE tenant_id = $1 AND id = $2
                             RETURNING id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at",
                        )
                        .bind(tenant_id)
                        .bind(existing.id)
                        .fetch_one(&mut *tx)
                        .await?
                    } else {
                        sqlx::query(
                            "UPDATE policy_revisions
                             SET status = 'active', activated_at = NULL
                             WHERE tenant_id = $1 AND id = $2
                             RETURNING id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at",
                        )
                        .bind(tenant_id)
                        .bind(existing.id)
                        .fetch_one(&mut *tx)
                        .await?
                    };
                    sqlx::query(
                        "INSERT INTO tenant_policy_runtime_state
                            (tenant_id, active_revision_id, staged_revision_id, staged_rollout_percent, updated_at)
                         VALUES ($1, $2, $3, $4, $5)
                         ON CONFLICT (tenant_id) DO UPDATE
                         SET active_revision_id = EXCLUDED.active_revision_id,
                             staged_revision_id = EXCLUDED.staged_revision_id,
                             staged_rollout_percent = EXCLUDED.staged_rollout_percent,
                             updated_at = EXCLUDED.updated_at",
                    )
                    .bind(tenant_id)
                    .bind(preserved_active_id)
                    .bind(existing.id)
                    .bind(i16::from(rollout_percent))
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                    policy_revision_from_row(row)?
                };
                tx.commit().await?;
                self.activate_runtime_policy(updated.id, parsed_policy.clone(), rollout_percent)
                    .await;
                Ok((updated, parsed_policy, rollout_percent))
            }
        }
    }

    pub(crate) async fn cancel_staged_policy_rollout_for_tenant(
        &self,
    ) -> Result<(PolicyRuntimeStatus, PolicyRuntimeStatus), AppError> {
        let tenant_id = self.current_tenant_id();
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let (before, after, cancelled_staged_id, active_revision_id) = {
                    let mut runtime = self.policy.write().await;
                    let Some(entry) = runtime.tenants.get_mut(&tenant_id) else {
                        return Err(AppError::bad_request("no staged policy rollout is active"));
                    };
                    let Some(staged) = entry.staged.take() else {
                        return Err(AppError::bad_request("no staged policy rollout is active"));
                    };
                    let before = PolicyRuntimeStatus {
                        active_revision_id: entry.active_revision_id,
                        staged_revision_id: Some(staged.revision_id),
                        staged_rollout_percent: Some(staged.rollout_percent),
                        rollout_active: true,
                    };
                    let after = PolicyRuntimeStatus {
                        active_revision_id: entry.active_revision_id,
                        staged_revision_id: None,
                        staged_rollout_percent: None,
                        rollout_active: false,
                    };
                    (before, after, staged.revision_id, entry.active_revision_id)
                };
                if Some(cancelled_staged_id) != active_revision_id {
                    let mut store = inner.write().await;
                    if let Some(revision) = store.policy_revisions.get_mut(&cancelled_staged_id)
                        && revision.status == "active"
                    {
                        revision.status = "archived".to_string();
                        revision.activated_at = None;
                    }
                }
                Ok((before, after))
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let row = sqlx::query(
                    "SELECT active_revision_id, staged_revision_id, staged_rollout_percent
                     FROM tenant_policy_runtime_state
                     WHERE tenant_id = $1
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .fetch_optional(&mut *tx)
                .await?;
                let Some(row) = row else {
                    return Err(AppError::bad_request("no staged policy rollout is active"));
                };
                let active_revision_id: Option<Uuid> = row.try_get("active_revision_id")?;
                let staged_revision_id: Option<Uuid> = row.try_get("staged_revision_id")?;
                let staged_rollout_percent: Option<i16> = row.try_get("staged_rollout_percent")?;
                let Some(staged_id) = staged_revision_id else {
                    return Err(AppError::bad_request("no staged policy rollout is active"));
                };
                let staged_pct = staged_rollout_percent
                    .and_then(|value| u8::try_from(value).ok())
                    .filter(|value| *value <= 99);

                let before = PolicyRuntimeStatus {
                    active_revision_id,
                    staged_revision_id: Some(staged_id),
                    staged_rollout_percent: staged_pct,
                    rollout_active: true,
                };
                sqlx::query(
                    "UPDATE tenant_policy_runtime_state
                     SET staged_revision_id = NULL,
                         staged_rollout_percent = NULL,
                         updated_at = $2
                     WHERE tenant_id = $1",
                )
                .bind(tenant_id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                if Some(staged_id) != active_revision_id {
                    sqlx::query(
                        "UPDATE policy_revisions
                         SET status = 'archived', activated_at = NULL
                         WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                    )
                    .bind(tenant_id)
                    .bind(staged_id)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
                self.clear_staged_runtime_policy_mirror().await;
                let after = PolicyRuntimeStatus {
                    active_revision_id,
                    staged_revision_id: None,
                    staged_rollout_percent: None,
                    rollout_active: false,
                };
                Ok((before, after))
            }
        }
    }

    pub(crate) async fn rollback_policy_for_tenant(
        &self,
    ) -> Result<PolicyRollbackResult, AppError> {
        let tenant_id = self.current_tenant_id();
        let rolled_back_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let runtime = self.policy_runtime_status().await?;
                if runtime.rollout_active {
                    return Err(AppError::bad_request(
                        "cancel staged policy rollout before rollback",
                    ));
                }
                let current_id = runtime.active_revision_id.ok_or_else(|| {
                    AppError::bad_request("no active policy revision to roll back")
                })?;
                let active_revision = {
                    let mut store = inner.write().await;
                    let current_is_active = store
                        .policy_revisions
                        .get(&current_id)
                        .map(|rev| rev.status == "active");
                    match current_is_active {
                        Some(true) => {}
                        Some(false) => {
                            return Err(AppError::bad_request(
                                "current policy revision is not active",
                            ));
                        }
                        None => {
                            return Err(AppError::not_found("active policy revision not found"));
                        }
                    }
                    let target_id = store
                        .policy_revisions
                        .values()
                        .filter(|revision| {
                            revision.id != current_id
                                && revision.status == "archived"
                                && revision.activated_at.is_some()
                        })
                        .max_by_key(|revision| revision.activated_at)
                        .map(|revision| revision.id)
                        .ok_or_else(|| {
                            AppError::bad_request("no previous policy revision to roll back to")
                        })?;
                    // Validate target body before mutating state.
                    let target_body = store
                        .policy_revisions
                        .get(&target_id)
                        .map(|rev| rev.body.clone())
                        .ok_or_else(|| {
                            AppError::not_found("rollback target policy revision not found")
                        })?;
                    serde_json::from_value::<PolicyConfig>(target_body).map_err(|error| {
                        AppError::bad_request(format!("invalid rollback policy: {error}"))
                    })?;
                    if let Some(current) = store.policy_revisions.get_mut(&current_id) {
                        current.status = "archived".to_string();
                    }
                    let target = store.policy_revisions.get_mut(&target_id).ok_or_else(|| {
                        AppError::not_found("rollback target policy revision not found")
                    })?;
                    target.status = "active".to_string();
                    target.activated_at = Some(rolled_back_at);
                    target.clone()
                };
                self.rollback_runtime_policy(&active_revision).await?;
                Ok(PolicyRollbackResult {
                    rolled_back_from_revision_id: current_id,
                    active_revision_id: active_revision.id,
                    active_revision,
                    rolled_back_at,
                })
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let state_row = sqlx::query(
                    "SELECT active_revision_id, staged_revision_id
                     FROM tenant_policy_runtime_state
                     WHERE tenant_id = $1
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .fetch_optional(&mut *tx)
                .await?;

                let current_id = match state_row {
                    Some(row) => {
                        let staged_revision_id: Option<Uuid> = row.try_get("staged_revision_id")?;
                        if staged_revision_id.is_some() {
                            return Err(AppError::bad_request(
                                "cancel staged policy rollout before rollback",
                            ));
                        }
                        row.try_get::<Option<Uuid>, _>("active_revision_id")?
                    }
                    None => {
                        sqlx::query_scalar(
                            "SELECT id
                             FROM policy_revisions
                             WHERE tenant_id = $1 AND status = 'active'
                             ORDER BY activated_at DESC NULLS LAST, created_at DESC
                             LIMIT 1",
                        )
                        .bind(tenant_id)
                        .fetch_optional(&mut *tx)
                        .await?
                    }
                }
                .ok_or_else(|| AppError::bad_request("no active policy revision to roll back"))?;

                let current_status: Option<String> = sqlx::query_scalar(
                    "SELECT status
                     FROM policy_revisions
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(current_id)
                .fetch_optional(&mut *tx)
                .await?;
                match current_status.as_deref() {
                    Some("active") => {}
                    Some(_) => {
                        return Err(AppError::bad_request(
                            "current policy revision is not active",
                        ));
                    }
                    None => return Err(AppError::not_found("active policy revision not found")),
                }

                let target_row = sqlx::query(
                    "SELECT id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at
                     FROM policy_revisions
                     WHERE tenant_id = $1
                       AND id <> $2
                       AND status = 'archived'
                       AND activated_at IS NOT NULL
                     ORDER BY activated_at DESC
                     LIMIT 1
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(current_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| {
                    AppError::bad_request("no previous policy revision to roll back to")
                })?;
                let target = policy_revision_from_row(target_row)?;
                serde_json::from_value::<PolicyConfig>(target.body.clone()).map_err(|error| {
                    AppError::bad_request(format!("invalid rollback policy: {error}"))
                })?;

                sqlx::query(
                    "UPDATE policy_revisions
                     SET status = 'archived'
                     WHERE tenant_id = $1 AND status = 'active'",
                )
                .bind(tenant_id)
                .execute(&mut *tx)
                .await?;
                let updated_row = sqlx::query(
                    "UPDATE policy_revisions
                     SET status = 'active', activated_at = $3
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at",
                )
                .bind(tenant_id)
                .bind(target.id)
                .bind(rolled_back_at)
                .fetch_one(&mut *tx)
                .await?;
                sqlx::query(
                    "INSERT INTO tenant_policy_runtime_state
                        (tenant_id, active_revision_id, staged_revision_id, staged_rollout_percent, updated_at)
                     VALUES ($1, $2, NULL, NULL, $3)
                     ON CONFLICT (tenant_id) DO UPDATE
                     SET active_revision_id = EXCLUDED.active_revision_id,
                         staged_revision_id = NULL,
                         staged_rollout_percent = NULL,
                         updated_at = EXCLUDED.updated_at",
                )
                .bind(tenant_id)
                .bind(target.id)
                .bind(rolled_back_at)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                let active_revision = policy_revision_from_row(updated_row)?;
                self.rollback_runtime_policy(&active_revision).await?;
                Ok(PolicyRollbackResult {
                    rolled_back_from_revision_id: current_id,
                    active_revision_id: active_revision.id,
                    active_revision,
                    rolled_back_at,
                })
            }
        }
    }
}
