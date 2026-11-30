use std::collections::HashMap;
use std::sync::Arc;

use serde_json::Value;
use sqlx::Row;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::{
    AppError, AppState, PolicyConfig, PolicyRevision, PolicyRuntime, PolicyRuntimeStatus,
    StagedPolicyRuntime, TenantPolicyRuntimeState,
};

pub(crate) fn runtime_policy(policy: PolicyConfig) -> Arc<RwLock<PolicyRuntime>> {
    Arc::new(RwLock::new(PolicyRuntime {
        baseline: policy,
        tenants: HashMap::new(),
    }))
}

fn session_rollout_bucket(session_id: Uuid) -> u8 {
    (session_id.as_u128() % 100) as u8
}

fn parse_persisted_policy_config_body(
    body: Value,
    context: &str,
) -> Result<PolicyConfig, AppError> {
    serde_json::from_value::<PolicyConfig>(body)
        .map_err(|error| AppError::internal(format!("corrupt {context} policy body: {error}")))
}

impl AppState {
    pub(crate) async fn baseline_policy(&self) -> PolicyConfig {
        self.policy.read().await.baseline.clone()
    }

    pub(crate) async fn load_tenant_policy_runtime(
        &self,
    ) -> Result<TenantPolicyRuntimeState, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(_) => {
                let runtime = self.policy.read().await;
                Ok(runtime.tenants.get(&tenant_id).cloned().unwrap_or_else(|| {
                    TenantPolicyRuntimeState {
                        active_revision_id: None,
                        active: runtime.baseline.clone(),
                        staged: None,
                    }
                }))
            }
            StoreBackend::Postgres(pool) => {
                let baseline = self.baseline_policy().await;
                let row = sqlx::query(
                    "SELECT
                         s.active_revision_id,
                         active_rev.body AS active_body,
                         s.staged_revision_id,
                         s.staged_rollout_percent,
                         staged_rev.body AS staged_body
                     FROM tenant_policy_runtime_state s
                     LEFT JOIN policy_revisions active_rev
                         ON active_rev.id = s.active_revision_id
                        AND active_rev.tenant_id = s.tenant_id
                     LEFT JOIN policy_revisions staged_rev
                         ON staged_rev.id = s.staged_revision_id
                        AND staged_rev.tenant_id = s.tenant_id
                     WHERE s.tenant_id = $1",
                )
                .bind(tenant_id)
                .fetch_optional(pool)
                .await?;

                if let Some(row) = row {
                    let active_revision_id: Option<Uuid> = row.try_get("active_revision_id")?;
                    let active_body: Option<Value> = row.try_get("active_body")?;
                    let active = match (active_revision_id, active_body) {
                        (Some(_), Some(body)) => {
                            parse_persisted_policy_config_body(body, "active")?
                        }
                        (Some(id), None) => {
                            return Err(AppError::internal(format!(
                                "active policy revision {id} body missing for tenant {tenant_id}"
                            )));
                        }
                        (None, _) => baseline,
                    };

                    let staged_revision_id: Option<Uuid> = row.try_get("staged_revision_id")?;
                    let staged_rollout_percent: Option<i16> =
                        row.try_get("staged_rollout_percent")?;
                    let staged_body: Option<Value> = row.try_get("staged_body")?;
                    let staged = match (staged_revision_id, staged_rollout_percent) {
                        (Some(revision_id), Some(pct)) => {
                            let rollout_percent = u8::try_from(pct)
                                .ok()
                                .filter(|value| *value <= 99)
                                .ok_or_else(|| {
                                    AppError::internal(format!(
                                        "invalid staged_rollout_percent {pct} for tenant {tenant_id}"
                                    ))
                                })?;
                            let body = staged_body.ok_or_else(|| {
                                AppError::internal(format!(
                                    "staged policy revision {revision_id} body missing for tenant {tenant_id}"
                                ))
                            })?;
                            let policy = parse_persisted_policy_config_body(body, "staged")?;
                            Some(StagedPolicyRuntime {
                                revision_id,
                                rollout_percent,
                                policy,
                            })
                        }
                        _ => None,
                    };

                    return Ok(TenantPolicyRuntimeState {
                        active_revision_id,
                        active,
                        staged,
                    });
                }

                // Fallback only when no tenant_policy_runtime_state row exists yet (e.g., pre-existing active revision).
                let legacy_active = sqlx::query(
                    "SELECT id, body
                     FROM policy_revisions
                     WHERE tenant_id = $1 AND status = 'active'
                     ORDER BY activated_at DESC NULLS LAST, created_at DESC
                     LIMIT 1",
                )
                .bind(tenant_id)
                .fetch_optional(pool)
                .await?;

                if let Some(row) = legacy_active {
                    let id: Uuid = row.try_get("id")?;
                    let body: Value = row.try_get("body")?;
                    let active = parse_persisted_policy_config_body(body, "active")?;
                    Ok(TenantPolicyRuntimeState {
                        active_revision_id: Some(id),
                        active,
                        staged: None,
                    })
                } else {
                    Ok(TenantPolicyRuntimeState {
                        active_revision_id: None,
                        active: baseline,
                        staged: None,
                    })
                }
            }
        }
    }

    pub(crate) async fn active_policy(&self) -> Result<PolicyConfig, AppError> {
        Ok(self.load_tenant_policy_runtime().await?.active)
    }

    pub(crate) async fn policy_for_session(
        &self,
        session_id: Uuid,
    ) -> Result<PolicyConfig, AppError> {
        let tenant_state = self.load_tenant_policy_runtime().await?;
        if let Some(staged) = tenant_state.staged.as_ref()
            && session_rollout_bucket(session_id) < staged.rollout_percent
        {
            return Ok(staged.policy.clone());
        }
        Ok(tenant_state.active)
    }

    pub(crate) async fn activate_runtime_policy(
        &self,
        revision_id: Uuid,
        policy: PolicyConfig,
        rollout_percent: u8,
    ) {
        let tenant_id = self.current_tenant_id();
        let mut runtime = self.policy.write().await;
        let baseline = runtime.baseline.clone();
        let entry = runtime
            .tenants
            .entry(tenant_id)
            .or_insert_with(|| TenantPolicyRuntimeState {
                active_revision_id: None,
                active: baseline,
                staged: None,
            });
        if rollout_percent >= 100 {
            entry.active_revision_id = Some(revision_id);
            entry.active = policy;
            entry.staged = None;
        } else {
            entry.staged = Some(StagedPolicyRuntime {
                revision_id,
                rollout_percent,
                policy,
            });
        }
    }

    pub(crate) async fn policy_runtime_status(&self) -> Result<PolicyRuntimeStatus, AppError> {
        let tenant_state = self.load_tenant_policy_runtime().await?;
        Ok(PolicyRuntimeStatus {
            active_revision_id: tenant_state.active_revision_id,
            staged_revision_id: tenant_state
                .staged
                .as_ref()
                .map(|staged| staged.revision_id),
            staged_rollout_percent: tenant_state
                .staged
                .as_ref()
                .map(|staged| staged.rollout_percent),
            rollout_active: tenant_state.staged.is_some(),
        })
    }

    pub(crate) async fn clear_staged_runtime_policy_mirror(&self) {
        let tenant_id = self.current_tenant_id();
        let mut runtime = self.policy.write().await;
        if let Some(entry) = runtime.tenants.get_mut(&tenant_id) {
            entry.staged = None;
        }
    }

    pub(crate) async fn rollback_runtime_policy(
        &self,
        revision: &PolicyRevision,
    ) -> Result<(), AppError> {
        let policy = serde_json::from_value::<PolicyConfig>(revision.body.clone())
            .map_err(|error| AppError::bad_request(format!("invalid rollback policy: {error}")))?;
        let tenant_id = self.current_tenant_id();
        let mut runtime = self.policy.write().await;
        runtime.tenants.insert(
            tenant_id,
            TenantPolicyRuntimeState {
                active_revision_id: Some(revision.id),
                active: policy,
                staged: None,
            },
        );
        Ok(())
    }
}
