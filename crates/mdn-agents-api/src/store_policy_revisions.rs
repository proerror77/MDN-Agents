use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::Row;
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::store_rows::policy_revision_from_row;
use crate::{
    AppError, AppState, CreatePolicyRevision, PolicyConfig, PolicyRevision, PolicyRevisionGate,
    PolicyRollbackResult, PolicyRuntimeStatus, StagedPolicyRuntime, TenantPolicyRuntimeState,
    enforce_policy_activation_window, policy_revision_rollout_percent,
};

impl AppState {
    pub(crate) async fn list_policy_revisions(&self) -> Result<Vec<PolicyRevision>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut revisions: Vec<_> = inner
                    .read()
                    .await
                    .policy_revisions
                    .iter()
                    .filter(|((existing_tenant, _), _)| *existing_tenant == tenant_id)
                    .map(|(_, revision)| revision.clone())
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
                .bind(tenant_id)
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
        let tenant_id = self.current_tenant_id();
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
                    .iter()
                    .any(|((existing_tenant, _), existing)| {
                        *existing_tenant == tenant_id && existing.name == revision.name
                    })
                {
                    return Err(AppError::bad_request("policy revision name already exists"));
                }
                store
                    .policy_revisions
                    .insert((tenant_id, revision.id), revision.clone());
            }
            StoreBackend::Postgres(pool) => {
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
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .policy_revisions
                .get(&(tenant_id, id))
                .cloned()
                .ok_or_else(|| AppError::not_found("policy revision not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at
                     FROM policy_revisions
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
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
        let tenant_id = self.current_tenant_id();
        let gate_result = serde_json::to_value(gate)?;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let revision = store
                    .policy_revisions
                    .get_mut(&(tenant_id, gate.revision_id))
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
                .bind(tenant_id)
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
                // Single atomic critical section with consistent global lock order:
                // 1) self.policy.write(), 2) inner.write().
                let mut runtime = self.policy.write().await;
                let mut store = inner.write().await;

                let existing = store
                    .policy_revisions
                    .get(&(tenant_id, id))
                    .cloned()
                    .ok_or_else(|| AppError::not_found("policy revision not found"))?;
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

                let baseline = runtime.baseline.clone();
                let entry =
                    runtime
                        .tenants
                        .entry(tenant_id)
                        .or_insert_with(|| TenantPolicyRuntimeState {
                            active_revision_id: None,
                            active: baseline,
                            staged: None,
                        });
                let current_active_id = entry.active_revision_id;
                let current_staged_id = entry.staged.as_ref().map(|staged| staged.revision_id);

                let updated = if rollout_percent >= 100 {
                    for ((existing_tenant, existing_id), revision) in
                        store.policy_revisions.iter_mut()
                    {
                        if *existing_tenant == tenant_id
                            && *existing_id != id
                            && revision.status == "active"
                        {
                            // Preserve existing activated_at so previously 100%-promoted revisions
                            // stay rollback-eligible while never-promoted canaries remain NULL.
                            revision.status = "archived".to_string();
                        }
                    }
                    let revision = store
                        .policy_revisions
                        .get_mut(&(tenant_id, id))
                        .ok_or_else(|| AppError::not_found("policy revision not found"))?;
                    revision.status = "active".to_string();
                    revision.activated_at = Some(now);
                    entry.active_revision_id = Some(id);
                    entry.active = parsed_policy.clone();
                    entry.staged = None;
                    revision.clone()
                } else {
                    if let Some(prev_staged_id) = current_staged_id
                        && prev_staged_id != id
                        && Some(prev_staged_id) != current_active_id
                        && let Some(prev_staged) =
                            store.policy_revisions.get_mut(&(tenant_id, prev_staged_id))
                    {
                        // Preserve prev_staged.activated_at (NULL if never full-promoted; timestamp if previously promoted).
                        prev_staged.status = "archived".to_string();
                    }
                    let revision = store
                        .policy_revisions
                        .get_mut(&(tenant_id, id))
                        .ok_or_else(|| AppError::not_found("policy revision not found"))?;
                    // Preserve revision.activated_at across <100% staging so previously promoted revisions
                    // keep their rollback timestamp while fresh drafts stay NULL until 100% promotion.
                    revision.status = "active".to_string();
                    entry.staged = Some(StagedPolicyRuntime {
                        revision_id: id,
                        rollout_percent,
                        policy: parsed_policy.clone(),
                    });
                    revision.clone()
                };
                Ok((updated, parsed_policy, rollout_percent))
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                // Atomically ensure the tenant state row exists (backfilling any pre-existing active
                // revision without excluding $id) and lock it FIRST before touching policy_revisions.
                // Serializes concurrent first-time activations/rollbacks on PK(tenant_id) and
                // enforces global lock order: tenant_policy_runtime_state -> policy_revisions.
                sqlx::query(
                    "INSERT INTO tenant_policy_runtime_state (tenant_id, active_revision_id, updated_at)
                     VALUES (
                         $1,
                         (SELECT id
                          FROM policy_revisions
                          WHERE tenant_id = $1 AND status = 'active'
                          ORDER BY activated_at DESC NULLS LAST, created_at DESC
                          LIMIT 1),
                         $2
                     )
                     ON CONFLICT (tenant_id) DO NOTHING",
                )
                .bind(tenant_id)
                .bind(now)
                .execute(&mut *tx)
                .await?;

                let state_row = sqlx::query(
                    "SELECT active_revision_id, staged_revision_id
                     FROM tenant_policy_runtime_state
                     WHERE tenant_id = $1
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .fetch_one(&mut *tx)
                .await?;
                let current_active_id: Option<Uuid> = state_row.try_get("active_revision_id")?;
                let current_staged_id: Option<Uuid> = state_row.try_get("staged_revision_id")?;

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
                    // Preserve existing activated_at on archived revisions: previously promoted revisions
                    // keep their timestamp (rollback-eligible), while never-promoted canaries remain NULL.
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
                        "UPDATE tenant_policy_runtime_state
                         SET active_revision_id = $2,
                             staged_revision_id = NULL,
                             staged_rollout_percent = NULL,
                             updated_at = $3
                         WHERE tenant_id = $1",
                    )
                    .bind(tenant_id)
                    .bind(existing.id)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                    policy_revision_from_row(row)?
                } else {
                    if let Some(prev_staged_id) = current_staged_id
                        && prev_staged_id != id
                        && Some(prev_staged_id) != current_active_id
                    {
                        sqlx::query(
                            "UPDATE policy_revisions
                             SET status = 'archived'
                             WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                        )
                        .bind(tenant_id)
                        .bind(prev_staged_id)
                        .execute(&mut *tx)
                        .await?;
                    }
                    // Preserve activated_at when staging at <100%: new drafts stay NULL, while
                    // previously 100%-promoted revisions retain their rollback timestamp.
                    let row = sqlx::query(
                        "UPDATE policy_revisions
                         SET status = 'active'
                         WHERE tenant_id = $1 AND id = $2
                         RETURNING id, name, body, status, created_by, created_at, activated_at, gate_status, gate_result, gated_at",
                    )
                    .bind(tenant_id)
                    .bind(existing.id)
                    .fetch_one(&mut *tx)
                    .await?;
                    sqlx::query(
                        "UPDATE tenant_policy_runtime_state
                         SET staged_revision_id = $2,
                             staged_rollout_percent = $3,
                             updated_at = $4
                         WHERE tenant_id = $1",
                    )
                    .bind(tenant_id)
                    .bind(existing.id)
                    .bind(i16::from(rollout_percent))
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                    policy_revision_from_row(row)?
                };
                tx.commit().await?;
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
                // Single atomic critical section with consistent lock order: self.policy -> inner.
                let mut runtime = self.policy.write().await;
                let mut store = inner.write().await;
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
                if Some(staged.revision_id) != entry.active_revision_id
                    && let Some(revision) = store
                        .policy_revisions
                        .get_mut(&(tenant_id, staged.revision_id))
                    && revision.status == "active"
                {
                    // Preserve activated_at (NULL if never full-promoted; historical timestamp if previously promoted).
                    revision.status = "archived".to_string();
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
                         SET status = 'archived'
                         WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                    )
                    .bind(tenant_id)
                    .bind(staged_id)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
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
                // Single atomic critical section with consistent lock order: self.policy -> inner.
                let mut runtime = self.policy.write().await;
                let mut store = inner.write().await;
                let entry = runtime.tenants.get_mut(&tenant_id).ok_or_else(|| {
                    AppError::bad_request("no active policy revision to roll back")
                })?;
                if entry.staged.is_some() {
                    return Err(AppError::bad_request(
                        "cancel staged policy rollout before rollback",
                    ));
                }
                let current_id = entry.active_revision_id.ok_or_else(|| {
                    AppError::bad_request("no active policy revision to roll back")
                })?;
                match store
                    .policy_revisions
                    .get(&(tenant_id, current_id))
                    .map(|rev| rev.status.as_str())
                {
                    Some("active") => {}
                    Some(_) => {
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
                    .iter()
                    .filter(|((existing_tenant, existing_id), revision)| {
                        *existing_tenant == tenant_id
                            && *existing_id != current_id
                            && revision.status == "archived"
                            && revision.activated_at.is_some()
                    })
                    .max_by_key(|(_, revision)| revision.activated_at)
                    .map(|((_, id), _)| *id)
                    .ok_or_else(|| {
                        AppError::bad_request("no previous policy revision to roll back to")
                    })?;
                // Validate target body before mutating state.
                let target_body = store
                    .policy_revisions
                    .get(&(tenant_id, target_id))
                    .map(|rev| rev.body.clone())
                    .ok_or_else(|| {
                        AppError::not_found("rollback target policy revision not found")
                    })?;
                let target_policy =
                    serde_json::from_value::<PolicyConfig>(target_body).map_err(|error| {
                        AppError::bad_request(format!("invalid rollback policy: {error}"))
                    })?;

                if let Some(current) = store.policy_revisions.get_mut(&(tenant_id, current_id)) {
                    current.status = "archived".to_string();
                }
                let target = store
                    .policy_revisions
                    .get_mut(&(tenant_id, target_id))
                    .ok_or_else(|| {
                        AppError::not_found("rollback target policy revision not found")
                    })?;
                target.status = "active".to_string();
                target.activated_at = Some(rolled_back_at);
                let active_revision = target.clone();
                entry.active_revision_id = Some(active_revision.id);
                entry.active = target_policy;
                entry.staged = None;
                Ok(PolicyRollbackResult {
                    rolled_back_from_revision_id: current_id,
                    active_revision_id: active_revision.id,
                    active_revision,
                    rolled_back_at,
                })
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                // Atomically ensure tenant state row exists (backfilling legacy active row if needed)
                // and lock it FIRST before touching policy_revisions.
                sqlx::query(
                    "INSERT INTO tenant_policy_runtime_state (tenant_id, active_revision_id, updated_at)
                     VALUES (
                         $1,
                         (SELECT id
                          FROM policy_revisions
                          WHERE tenant_id = $1 AND status = 'active'
                          ORDER BY activated_at DESC NULLS LAST, created_at DESC
                          LIMIT 1),
                         $2
                     )
                     ON CONFLICT (tenant_id) DO NOTHING",
                )
                .bind(tenant_id)
                .bind(rolled_back_at)
                .execute(&mut *tx)
                .await?;

                let state_row = sqlx::query(
                    "SELECT active_revision_id, staged_revision_id
                     FROM tenant_policy_runtime_state
                     WHERE tenant_id = $1
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .fetch_one(&mut *tx)
                .await?;

                let staged_revision_id: Option<Uuid> = state_row.try_get("staged_revision_id")?;
                if staged_revision_id.is_some() {
                    return Err(AppError::bad_request(
                        "cancel staged policy rollout before rollback",
                    ));
                }
                let current_id = state_row
                    .try_get::<Option<Uuid>, _>("active_revision_id")?
                    .ok_or_else(|| {
                        AppError::bad_request("no active policy revision to roll back")
                    })?;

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
                    "UPDATE tenant_policy_runtime_state
                     SET active_revision_id = $2,
                         staged_revision_id = NULL,
                         staged_rollout_percent = NULL,
                         updated_at = $3
                     WHERE tenant_id = $1",
                )
                .bind(tenant_id)
                .bind(target.id)
                .bind(rolled_back_at)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                let active_revision = policy_revision_from_row(updated_row)?;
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
