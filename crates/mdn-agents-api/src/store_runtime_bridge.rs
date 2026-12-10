use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::{
    AppError, AppState, AuthenticatedRuntimeBridgeContext, CreateRuntimeBridgeTokenInput,
    RuntimeBridgeToken, RuntimeDelegatedAction, StoreBackend, TaskGrant,
    store_workflows::task_grant_runtime_denial_with_defaults,
};

pub(crate) const RUNTIME_BRIDGE_TOKEN_PREFIX: &str = "mf_rtb_";

const RUNTIME_BRIDGE_TOKEN_COLUMNS: &str = "id, tenant_id, token_hash, workflow_run_id, workflow_step_run_id, session_id, task_grant_id, context_packet_id, parent_bridge_token_id, attempt_id, worker_id, adapter_name, allowed_surface, expires_at, revoked_at, revoked_reason, last_used_at, created_at";
const RUNTIME_DELEGATED_ACTION_COLUMNS: &str = "id, tenant_id, workflow_run_id, workflow_step_run_id, session_id, attempt_id, idempotency_key, action_kind, tool_name, tool_call_id, approval_id, status, response_payload, created_at, updated_at";

pub(crate) fn is_runtime_bridge_token(raw_token: &str) -> bool {
    raw_token.trim().starts_with(RUNTIME_BRIDGE_TOKEN_PREFIX)
}

pub(crate) fn hash_runtime_bridge_token(raw_token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw_token.as_bytes());
    hex::encode(hasher.finalize())
}

fn generate_runtime_bridge_token(token_id: Uuid) -> (String, String) {
    // Two independent OS-backed UUIDv4s provide 256 bits of cryptographic entropy
    // encoded as 64 lowercase hex characters (32 bytes).
    let secret_a = Uuid::new_v4();
    let secret_b = Uuid::new_v4();
    let mut secret_bytes = [0u8; 32];
    secret_bytes[..16].copy_from_slice(secret_a.as_bytes());
    secret_bytes[16..].copy_from_slice(secret_b.as_bytes());
    let raw_token = format!(
        "{RUNTIME_BRIDGE_TOKEN_PREFIX}{}.{}",
        token_id,
        hex::encode(secret_bytes)
    );
    let token_hash = hash_runtime_bridge_token(&raw_token);
    (raw_token, token_hash)
}

fn runtime_bridge_token_from_row(row: PgRow) -> Result<RuntimeBridgeToken, AppError> {
    Ok(RuntimeBridgeToken {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        token_hash: row.try_get("token_hash")?,
        workflow_run_id: row.try_get("workflow_run_id")?,
        workflow_step_run_id: row.try_get("workflow_step_run_id")?,
        session_id: row.try_get("session_id")?,
        task_grant_id: row.try_get("task_grant_id")?,
        context_packet_id: row.try_get("context_packet_id")?,
        parent_bridge_token_id: row.try_get("parent_bridge_token_id")?,
        attempt_id: row.try_get("attempt_id")?,
        worker_id: row.try_get("worker_id")?,
        adapter_name: row.try_get("adapter_name")?,
        allowed_surface: row.try_get("allowed_surface")?,
        expires_at: row.try_get("expires_at")?,
        revoked_at: row.try_get("revoked_at")?,
        revoked_reason: row.try_get("revoked_reason")?,
        last_used_at: row.try_get("last_used_at")?,
        created_at: row.try_get("created_at")?,
    })
}

fn runtime_delegated_action_from_row(row: PgRow) -> Result<RuntimeDelegatedAction, AppError> {
    Ok(RuntimeDelegatedAction {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        workflow_run_id: row.try_get("workflow_run_id")?,
        workflow_step_run_id: row.try_get("workflow_step_run_id")?,
        session_id: row.try_get("session_id")?,
        attempt_id: row.try_get("attempt_id")?,
        idempotency_key: row.try_get("idempotency_key")?,
        action_kind: row.try_get("action_kind")?,
        tool_name: row.try_get("tool_name")?,
        tool_call_id: row.try_get("tool_call_id")?,
        approval_id: row.try_get("approval_id")?,
        status: row.try_get("status")?,
        response_payload: row.try_get("response_payload")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

impl AppState {
    pub(crate) async fn create_runtime_bridge_token(
        &self,
        input: CreateRuntimeBridgeTokenInput,
    ) -> Result<(RuntimeBridgeToken, String), AppError> {
        let now = Utc::now();
        let token_id = Uuid::new_v4();
        let (raw_token, token_hash) = generate_runtime_bridge_token(token_id);
        let ttl_seconds = input.ttl_seconds.clamp(30, 86_400);
        let record = RuntimeBridgeToken {
            id: token_id,
            tenant_id: self.current_tenant_id(),
            token_hash,
            workflow_run_id: input.workflow_run_id,
            workflow_step_run_id: input.workflow_step_run_id,
            session_id: input.session_id,
            task_grant_id: input.task_grant_id,
            context_packet_id: input.context_packet_id,
            parent_bridge_token_id: input.parent_bridge_token_id,
            attempt_id: input.attempt_id,
            worker_id: input.worker_id,
            adapter_name: input.adapter_name,
            allowed_surface: input.allowed_surface,
            expires_at: now + ChronoDuration::seconds(ttl_seconds),
            revoked_at: None,
            revoked_reason: None,
            last_used_at: None,
            created_at: now,
        };
        let stored = match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                store
                    .runtime_bridge_tokens
                    .insert(record.id, record.clone());
                record
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO runtime_bridge_tokens
                        (id, tenant_id, token_hash, workflow_run_id, workflow_step_run_id, session_id, task_grant_id, context_packet_id, parent_bridge_token_id, attempt_id, worker_id, adapter_name, allowed_surface, expires_at, revoked_at, revoked_reason, last_used_at, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NULL, NULL, NULL, $15)
                     RETURNING {RUNTIME_BRIDGE_TOKEN_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(record.id)
                    .bind(record.tenant_id)
                    .bind(&record.token_hash)
                    .bind(record.workflow_run_id)
                    .bind(record.workflow_step_run_id)
                    .bind(record.session_id)
                    .bind(record.task_grant_id)
                    .bind(record.context_packet_id)
                    .bind(record.parent_bridge_token_id)
                    .bind(record.attempt_id)
                    .bind(&record.worker_id)
                    .bind(&record.adapter_name)
                    .bind(&record.allowed_surface)
                    .bind(record.expires_at)
                    .bind(record.created_at)
                    .fetch_one(pool)
                    .await?;
                runtime_bridge_token_from_row(row)?
            }
        };
        Ok((stored, raw_token))
    }

    async fn get_runtime_bridge_token_by_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<RuntimeBridgeToken>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => Ok(inner
                .read()
                .await
                .runtime_bridge_tokens
                .values()
                .find(|token| token.tenant_id == tenant_id && token.token_hash == token_hash)
                .cloned()),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {RUNTIME_BRIDGE_TOKEN_COLUMNS}
                     FROM runtime_bridge_tokens
                     WHERE tenant_id = $1 AND token_hash = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(token_hash)
                    .fetch_optional(pool)
                    .await?;
                row.map(runtime_bridge_token_from_row).transpose()
            }
        }
    }

    async fn touch_runtime_bridge_token_last_used(
        &self,
        token_id: Uuid,
        now: DateTime<Utc>,
    ) -> Result<(), AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                if let Some(token) = inner.write().await.runtime_bridge_tokens.get_mut(&token_id) {
                    token.last_used_at = Some(now);
                }
                Ok(())
            }
            StoreBackend::Postgres(pool) => {
                sqlx::query(
                    "UPDATE runtime_bridge_tokens
                     SET last_used_at = $3
                     WHERE tenant_id = $1 AND id = $2",
                )
                .bind(tenant_id)
                .bind(token_id)
                .bind(now)
                .execute(pool)
                .await?;
                Ok(())
            }
        }
    }

    /// 6-step fail-closed validation for `/api/runtime-bridge/*` requests:
    /// 1. `mf_rtb_` prefix + SHA-256 hash lookup + non-revoked + unexpired
    /// 2. WorkflowRun is non-terminal and delegation_status is not cancelling/terminal
    /// 3. WorkflowStepRun `active_attempt_id` fencing + active worker ownership
    /// 4. TaskGrant is active, unexpired, and within budget
    /// 5. Step `waiting_approval` blocks write actions with `409 Conflict`
    /// 6. Authoritative `(tenant_id, session_id, task_grant_id, context_packet_id)` resolution
    pub(crate) async fn authenticate_runtime_bridge_token(
        &self,
        raw_token: &str,
        is_write_action: bool,
    ) -> Result<AuthenticatedRuntimeBridgeContext, AppError> {
        let trimmed = raw_token.trim();
        if !is_runtime_bridge_token(trimmed) {
            return Err(AppError::unauthorized(
                "runtime bridge requires a scoped mf_rtb_ bearer token",
            ));
        }
        let now = Utc::now();
        let token_hash = hash_runtime_bridge_token(trimmed);
        let token = self
            .get_runtime_bridge_token_by_hash(&token_hash)
            .await?
            .ok_or_else(|| AppError::unauthorized("invalid runtime bridge token"))?;

        // Step 1: revocation and expiration
        if token.revoked_at.is_some() {
            return Err(AppError::unauthorized(format!(
                "runtime bridge token revoked: {}",
                token.revoked_reason.as_deref().unwrap_or("revoked")
            )));
        }
        if token.expires_at <= now {
            return Err(AppError::unauthorized("runtime bridge token expired"));
        }

        // Step 2: workflow run liveness & cancellation gate
        let workflow_run = self
            .get_workflow_run(token.workflow_run_id)
            .await
            .map_err(|_| {
                AppError::unauthorized("runtime bridge workflow run is no longer available")
            })?;
        if matches!(
            workflow_run.status.as_str(),
            "completed" | "failed" | "cancelled"
        ) || matches!(
            workflow_run.delegation_status.as_deref(),
            Some("cancel_requested" | "cancelled" | "failed" | "completed" | "outcome_unknown")
        ) {
            return Err(AppError::forbidden(
                "runtime bridge token rejected: workflow run is cancelling or terminal",
            ));
        }

        // Step 3: step attempt fencing & lease ownership
        let step = self
            .get_workflow_step_run(token.workflow_step_run_id)
            .await
            .map_err(|_| {
                AppError::unauthorized("runtime bridge workflow step run is no longer available")
            })?;
        if step.active_attempt_id != Some(token.attempt_id) {
            return Err(AppError::forbidden(
                "runtime bridge token fenced: attempt_id does not match active step attempt",
            ));
        }
        if matches!(
            step.status.as_str(),
            "completed" | "failed" | "cancelled" | "requires_action"
        ) {
            return Err(AppError::forbidden(format!(
                "runtime bridge token rejected: step is in terminal status '{}'",
                step.status
            )));
        }
        if step.status == "running"
            && step.claimed_by_worker.as_deref() != Some(token.worker_id.as_str())
        {
            return Err(AppError::forbidden(
                "runtime bridge token fenced: step lease is owned by a different worker",
            ));
        }

        // Step 4: active TaskGrant within budget
        let policy_defaults = self.policy_for_session(token.session_id).await?.defaults;
        let task_grant = self
            .get_task_grant(token.task_grant_id)
            .await
            .map_err(|_| AppError::forbidden("runtime bridge task grant not found"))?;
        if let Some((reason, _expire)) =
            task_grant_runtime_denial_with_defaults(&task_grant, now, &policy_defaults)
        {
            return Err(AppError::forbidden(format!(
                "runtime bridge task grant rejected: {reason}"
            )));
        }

        // Step 5: block write actions while step is waiting_approval
        if step.status == "waiting_approval" && is_write_action {
            return Err(AppError::conflict(
                "step_waiting_approval: delegated step is suspended awaiting approval",
            ));
        }

        // Step 6: resolve authoritative session & context packet bound to token
        let session = self
            .get_session(token.session_id)
            .await
            .map_err(|_| AppError::forbidden("runtime bridge session not found"))?;
        if matches!(
            session.status,
            crate::SessionStatus::Terminated | crate::SessionStatus::Failed
        ) {
            return Err(AppError::forbidden(
                "runtime bridge token rejected: bound session is terminal",
            ));
        }
        let context_packet = self
            .get_context_packet(token.context_packet_id)
            .await
            .map_err(|_| AppError::forbidden("runtime bridge context packet not found"))?;
        let _ = self
            .touch_runtime_bridge_token_last_used(token.id, now)
            .await;

        Ok(AuthenticatedRuntimeBridgeContext {
            token,
            workflow_run,
            step,
            task_grant,
            context_packet,
        })
    }

    pub(crate) async fn revoke_runtime_bridge_tokens_for_step(
        &self,
        step_id: Uuid,
        reason: &str,
    ) -> Result<u64, AppError> {
        let now = Utc::now();
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let mut count = 0u64;
                for token in store.runtime_bridge_tokens.values_mut() {
                    if token.tenant_id == tenant_id
                        && token.workflow_step_run_id == step_id
                        && token.revoked_at.is_none()
                    {
                        token.revoked_at = Some(now);
                        token.revoked_reason = Some(reason.to_string());
                        count += 1;
                    }
                }
                Ok(count)
            }
            StoreBackend::Postgres(pool) => {
                let result = sqlx::query(
                    "UPDATE runtime_bridge_tokens
                     SET revoked_at = $3, revoked_reason = $4
                     WHERE tenant_id = $1
                       AND workflow_step_run_id = $2
                       AND revoked_at IS NULL",
                )
                .bind(tenant_id)
                .bind(step_id)
                .bind(now)
                .bind(reason)
                .execute(pool)
                .await?;
                Ok(result.rows_affected())
            }
        }
    }

    pub(crate) async fn revoke_runtime_bridge_tokens_for_run(
        &self,
        workflow_run_id: Uuid,
        reason: &str,
    ) -> Result<u64, AppError> {
        let now = Utc::now();
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let mut count = 0u64;
                for token in store.runtime_bridge_tokens.values_mut() {
                    if token.tenant_id == tenant_id
                        && token.workflow_run_id == workflow_run_id
                        && token.revoked_at.is_none()
                    {
                        token.revoked_at = Some(now);
                        token.revoked_reason = Some(reason.to_string());
                        count += 1;
                    }
                }
                Ok(count)
            }
            StoreBackend::Postgres(pool) => {
                let result = sqlx::query(
                    "UPDATE runtime_bridge_tokens
                     SET revoked_at = $3, revoked_reason = $4
                     WHERE tenant_id = $1
                       AND workflow_run_id = $2
                       AND revoked_at IS NULL",
                )
                .bind(tenant_id)
                .bind(workflow_run_id)
                .bind(now)
                .bind(reason)
                .execute(pool)
                .await?;
                Ok(result.rows_affected())
            }
        }
    }

    pub(crate) async fn list_runtime_bridge_tokens_for_workflow_run(
        &self,
        workflow_run_id: Uuid,
    ) -> Result<Vec<RuntimeBridgeToken>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut tokens: Vec<RuntimeBridgeToken> = inner
                    .read()
                    .await
                    .runtime_bridge_tokens
                    .values()
                    .filter(|token| {
                        token.tenant_id == tenant_id && token.workflow_run_id == workflow_run_id
                    })
                    .cloned()
                    .collect();
                tokens.sort_by(|a, b| {
                    b.created_at
                        .cmp(&a.created_at)
                        .then_with(|| b.id.cmp(&a.id))
                });
                Ok(tokens)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {RUNTIME_BRIDGE_TOKEN_COLUMNS}
                     FROM runtime_bridge_tokens
                     WHERE tenant_id = $1 AND workflow_run_id = $2
                     ORDER BY created_at DESC, id DESC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(workflow_run_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter()
                    .map(runtime_bridge_token_from_row)
                    .collect()
            }
        }
    }

    pub(crate) async fn list_runtime_delegated_actions_for_workflow_run(
        &self,
        workflow_run_id: Uuid,
    ) -> Result<Vec<RuntimeDelegatedAction>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut actions: Vec<RuntimeDelegatedAction> = inner
                    .read()
                    .await
                    .runtime_delegated_actions
                    .values()
                    .filter(|action| {
                        action.tenant_id == tenant_id && action.workflow_run_id == workflow_run_id
                    })
                    .cloned()
                    .collect();
                actions.sort_by(|a, b| {
                    b.created_at
                        .cmp(&a.created_at)
                        .then_with(|| b.id.cmp(&a.id))
                });
                Ok(actions)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {RUNTIME_DELEGATED_ACTION_COLUMNS}
                     FROM runtime_delegated_actions
                     WHERE tenant_id = $1 AND workflow_run_id = $2
                     ORDER BY created_at DESC, id DESC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(workflow_run_id)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter()
                    .map(runtime_delegated_action_from_row)
                    .collect()
            }
        }
    }

    pub(crate) async fn claim_or_get_runtime_delegated_action(
        &self,
        action: RuntimeDelegatedAction,
    ) -> Result<(RuntimeDelegatedAction, bool), AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if let Some(existing) = store.runtime_delegated_actions.values().find(|item| {
                    item.tenant_id == tenant_id
                        && item.session_id == action.session_id
                        && item.idempotency_key == action.idempotency_key
                }) {
                    return Ok((existing.clone(), false));
                }
                let mut action = action;
                if let Some(max_created) = store
                    .runtime_delegated_actions
                    .values()
                    .filter(|item| {
                        item.tenant_id == tenant_id && item.session_id == action.session_id
                    })
                    .map(|item| item.created_at)
                    .max()
                    && action.created_at <= max_created
                {
                    action.created_at = max_created + chrono::Duration::microseconds(1);
                    action.updated_at = action.created_at;
                }
                store
                    .runtime_delegated_actions
                    .insert(action.id, action.clone());
                Ok((action, true))
            }
            StoreBackend::Postgres(pool) => {
                let insert_sql = format!(
                    "INSERT INTO runtime_delegated_actions
                        (id, tenant_id, workflow_run_id, workflow_step_run_id, session_id, attempt_id, idempotency_key, action_kind, tool_name, tool_call_id, approval_id, status, response_payload, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
                     ON CONFLICT (tenant_id, session_id, idempotency_key) DO NOTHING
                     RETURNING {RUNTIME_DELEGATED_ACTION_COLUMNS}"
                );
                let inserted = sqlx::query(&insert_sql)
                    .bind(action.id)
                    .bind(tenant_id)
                    .bind(action.workflow_run_id)
                    .bind(action.workflow_step_run_id)
                    .bind(action.session_id)
                    .bind(action.attempt_id)
                    .bind(&action.idempotency_key)
                    .bind(&action.action_kind)
                    .bind(&action.tool_name)
                    .bind(action.tool_call_id)
                    .bind(action.approval_id)
                    .bind(&action.status)
                    .bind(&action.response_payload)
                    .bind(action.created_at)
                    .bind(action.updated_at)
                    .fetch_optional(pool)
                    .await?;
                if let Some(row) = inserted {
                    return Ok((runtime_delegated_action_from_row(row)?, true));
                }
                let select_sql = format!(
                    "SELECT {RUNTIME_DELEGATED_ACTION_COLUMNS}
                     FROM runtime_delegated_actions
                     WHERE tenant_id = $1 AND session_id = $2 AND idempotency_key = $3"
                );
                let row = sqlx::query(&select_sql)
                    .bind(tenant_id)
                    .bind(action.session_id)
                    .bind(&action.idempotency_key)
                    .fetch_one(pool)
                    .await?;
                Ok((runtime_delegated_action_from_row(row)?, false))
            }
        }
    }

    pub(crate) async fn settle_runtime_delegated_action(
        &self,
        action_id: Uuid,
        status: &str,
        tool_call_id: Option<Uuid>,
        approval_id: Option<Uuid>,
        response_payload: Value,
    ) -> Result<RuntimeDelegatedAction, AppError> {
        let now = Utc::now();
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let action = store
                    .runtime_delegated_actions
                    .get_mut(&action_id)
                    .ok_or_else(|| AppError::not_found("runtime delegated action not found"))?;
                action.status = status.to_string();
                action.tool_call_id = tool_call_id.or(action.tool_call_id);
                action.approval_id = approval_id.or(action.approval_id);
                action.response_payload = response_payload;
                action.updated_at = now;
                Ok(action.clone())
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "UPDATE runtime_delegated_actions
                     SET status = $3,
                         tool_call_id = COALESCE($4, tool_call_id),
                         approval_id = COALESCE($5, approval_id),
                         response_payload = $6,
                         updated_at = $7
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {RUNTIME_DELEGATED_ACTION_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(action_id)
                    .bind(status)
                    .bind(tool_call_id)
                    .bind(approval_id)
                    .bind(response_payload)
                    .bind(now)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("runtime delegated action not found"))?;
                runtime_delegated_action_from_row(row)
            }
        }
    }

    pub(crate) async fn create_subgrant_for_bridge(
        &self,
        parent_grant_id: Uuid,
        child_grant: TaskGrant,
    ) -> Result<TaskGrant, AppError> {
        let now = Utc::now();
        let tenant_id = self.current_tenant_id();
        let policy_defaults = match child_grant.session_id.or(child_grant.grantee_session_id) {
            Some(session_id) => self.policy_for_session(session_id).await?.defaults,
            None => self.active_policy().await?.defaults,
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let parent = store
                    .task_grants
                    .get(&parent_grant_id)
                    .cloned()
                    .ok_or_else(|| AppError::not_found("parent task grant not found"))?;
                if let Some((message, expire)) =
                    task_grant_runtime_denial_with_defaults(&parent, now, &policy_defaults)
                {
                    if expire
                        && let Some(stored) = store.task_grants.get_mut(&parent_grant_id)
                        && stored.status == "active"
                    {
                        stored.status = "expired".to_string();
                        stored.updated_at = now;
                    }
                    return Err(AppError::forbidden(message));
                }
                let mut depth = 1usize;
                let mut seen = std::collections::HashSet::from([parent.id]);
                let mut ancestor_id = parent.parent_grant_id;
                while let Some(id) = ancestor_id {
                    if !seen.insert(id) {
                        return Err(AppError::bad_request("task grant parent cycle detected"));
                    }
                    depth += 1;
                    let ancestor = store
                        .task_grants
                        .get(&id)
                        .ok_or_else(|| AppError::not_found("task grant parent not found"))?;
                    ancestor_id = ancestor.parent_grant_id;
                }
                if depth > policy_defaults.max_delegation_depth {
                    return Err(AppError::forbidden(format!(
                        "task grant delegation depth {depth} exceeds maximum allowed depth {}",
                        policy_defaults.max_delegation_depth
                    )));
                }
                crate::ensure_child_task_grant_within_parent_with_defaults(
                    &parent,
                    &child_grant,
                    &policy_defaults,
                )?;
                store
                    .task_grants
                    .insert(child_grant.id, child_grant.clone());
                Ok(child_grant)
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let select_sql = "SELECT id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at
                     FROM task_grants
                     WHERE tenant_id = $1 AND id = $2
                     FOR UPDATE";
                let row = sqlx::query(select_sql)
                    .bind(tenant_id)
                    .bind(parent_grant_id)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| AppError::not_found("parent task grant not found"))?;
                let parent = crate::store_rows::task_grant_from_row(row)?;
                if let Some((message, expire)) =
                    task_grant_runtime_denial_with_defaults(&parent, now, &policy_defaults)
                {
                    if expire {
                        sqlx::query(
                            "UPDATE task_grants
                             SET status = 'expired', updated_at = $3
                             WHERE tenant_id = $1 AND id = $2 AND status = 'active'",
                        )
                        .bind(tenant_id)
                        .bind(parent_grant_id)
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;
                    }
                    tx.commit().await?;
                    return Err(AppError::forbidden(message));
                }
                let mut depth = 1usize;
                let mut seen = std::collections::HashSet::from([parent.id]);
                let mut ancestor_id = parent.parent_grant_id;
                while let Some(id) = ancestor_id {
                    if !seen.insert(id) {
                        return Err(AppError::bad_request("task grant parent cycle detected"));
                    }
                    depth += 1;
                    let next_parent: Option<Option<Uuid>> = sqlx::query_scalar(
                        "SELECT parent_grant_id FROM task_grants WHERE tenant_id = $1 AND id = $2",
                    )
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await?;
                    ancestor_id = next_parent
                        .ok_or_else(|| AppError::not_found("task grant parent not found"))?;
                }
                if depth > policy_defaults.max_delegation_depth {
                    return Err(AppError::forbidden(format!(
                        "task grant delegation depth {depth} exceeds maximum allowed depth {}",
                        policy_defaults.max_delegation_depth
                    )));
                }
                crate::ensure_child_task_grant_within_parent_with_defaults(
                    &parent,
                    &child_grant,
                    &policy_defaults,
                )?;
                let inserted_row = sqlx::query(
                    "INSERT INTO task_grants
                        (id, tenant_id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35)
                     RETURNING id, workflow_run_id, workflow_step_run_id, session_id, parent_grant_id, source_event_id, source_handoff_id, issuer_subject, grantee_agent_id, grantee_session_id, agent_class, objective, risk_level, status, expires_at, max_turns, max_tool_calls, max_runtime_seconds, max_cost_usd_micros, turns_used, tool_calls_used, cost_usd_micros_used, semantic_scopes, memory_scope, tool_scope, connector_scope, approval_policy, external_effects, context_packet_id, policy_revision_id, immutable_args_hash, audit_trace_id, created_at, updated_at",
                )
                .bind(child_grant.id)
                .bind(tenant_id)
                .bind(child_grant.workflow_run_id)
                .bind(child_grant.workflow_step_run_id)
                .bind(child_grant.session_id)
                .bind(child_grant.parent_grant_id)
                .bind(child_grant.source_event_id)
                .bind(child_grant.source_handoff_id)
                .bind(&child_grant.issuer_subject)
                .bind(child_grant.grantee_agent_id)
                .bind(child_grant.grantee_session_id)
                .bind(&child_grant.agent_class)
                .bind(&child_grant.objective)
                .bind(&child_grant.risk_level)
                .bind(&child_grant.status)
                .bind(child_grant.expires_at)
                .bind(child_grant.max_turns)
                .bind(child_grant.max_tool_calls)
                .bind(child_grant.max_runtime_seconds)
                .bind(child_grant.max_cost_usd_micros)
                .bind(child_grant.turns_used)
                .bind(child_grant.tool_calls_used)
                .bind(child_grant.cost_usd_micros_used)
                .bind(&child_grant.semantic_scopes)
                .bind(&child_grant.memory_scope)
                .bind(&child_grant.tool_scope)
                .bind(&child_grant.connector_scope)
                .bind(&child_grant.approval_policy)
                .bind(&child_grant.external_effects)
                .bind(child_grant.context_packet_id)
                .bind(child_grant.policy_revision_id)
                .bind(&child_grant.immutable_args_hash)
                .bind(child_grant.audit_trace_id)
                .bind(child_grant.created_at)
                .bind(child_grant.updated_at)
                .fetch_one(&mut *tx)
                .await?;
                let stored = crate::store_rows::task_grant_from_row(inserted_row)?;
                tx.commit().await?;
                Ok(stored)
            }
        }
    }
}
