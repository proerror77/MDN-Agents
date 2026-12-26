//! Local exception for a named Workbench caller. Nothing here changes a role,
//! the global permission table, or access to administrative routes.
use axum::{Json, extract::State, http::HeaderMap};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{authorize_resource, ensure_run_visible_to_principal};
use crate::{
    AppError, AppState, CreateEvolveFleetRunRequest, EvolveFleetRunDetail, EvolveFleetTargetInput,
    McpServerRecord, Permission, Principal, ResumeEvolveFleetRunRequest, Role,
    principal_from_request,
};

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Action {
    Catalog,
    Preview,
    Create,
    Execute,
    Resume,
    Cancel,
}

/// A single exact tuple, never a cross product of independently allowed values.
/// Dataset records have tenant scope only. An omitted list delegates none.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    tenant_id: Uuid,
    subject: String,
    team_id: Uuid,
    mcp_server_id: Uuid,
    ontology: String,
    actions: Vec<Action>,
    #[serde(default)]
    dataset_ids: Vec<Uuid>,
}

fn denied() -> AppError {
    AppError::forbidden("AIP Evolve action is outside the configured operator grant")
}

impl Grant {
    async fn load(
        state: &AppState,
        principal: &Principal,
        action: Action,
    ) -> Result<Self, AppError> {
        if !principal.roles.contains(&Role::Operator) || crate::trusted_ingress_token()?.is_none() {
            return Err(denied());
        }
        let raw = std::env::var("MDN_AGENTS_EVOLVE_OPERATOR_GRANT").map_err(|_| denied())?;
        let grant: Self = serde_json::from_str(&raw).map_err(|_| denied())?;
        if !grant.actions.contains(&action)
            || grant.tenant_id.is_nil()
            || grant.team_id.is_nil()
            || grant.mcp_server_id.is_nil()
            || grant.dataset_ids.iter().any(Uuid::is_nil)
            || grant.tenant_id != state.current_tenant_id()
            || grant.tenant_id != principal.tenant_id
            || grant.subject != principal.subject_id
            || crate::validate_human_requester_subject(&grant.subject)? != grant.subject
            || crate::validate_ontology_scope_filter(&grant.ontology, "ontology")
                .map_err(|_| denied())?
                != grant.ontology
        {
            return Err(denied());
        }

        // The principal's roles are tenant-wide. A viewer in this team must
        // not inherit an operator role held only in another team or project.
        authorize_resource(
            state,
            principal,
            Permission::AgentsRead,
            "team",
            Some(grant.team_id),
        )
        .await?;
        let team = state.get_team(grant.team_id).await?;
        if team.archived_at.is_some()
            || !state
                .list_memberships(team.organization_id)
                .await?
                .iter()
                .any(|member| {
                    member.user_id == grant.subject
                        && member.role == "operator"
                        && member.team_id == Some(grant.team_id)
                        && member.project_id.is_none()
                })
        {
            return Err(denied());
        }
        Ok(grant)
    }

    fn require_target(
        &self,
        mcp: Uuid,
        ontology: Option<&str>,
        dataset: Option<Uuid>,
    ) -> Result<(), AppError> {
        if mcp != self.mcp_server_id
            || ontology != Some(self.ontology.as_str())
            || dataset.is_some_and(|id| !self.dataset_ids.contains(&id))
        {
            return Err(denied());
        }
        Ok(())
    }
}

pub(super) struct Access {
    pub(super) principal: Principal,
    grant: Option<Grant>,
}

impl Access {
    pub(super) async fn authorize(
        state: &AppState,
        headers: &HeaderMap,
        action: Action,
        run_id: Option<Uuid>,
    ) -> Result<Self, AppError> {
        let principal = principal_from_request(state, headers).await?;
        let (grant, permission) =
            if principal.roles.contains(&Role::Admin) && action != Action::Catalog {
                (None, Permission::Admin)
            } else {
                let grant = Grant::load(state, &principal, action).await?;
                let permission = if action == Action::Catalog {
                    Permission::AgentsRead
                } else {
                    Permission::SessionsRun
                };
                (Some(grant), permission)
            };
        let resource = if run_id.is_some() {
            "evolve_fleet_run"
        } else {
            "evolve_fleet_runs"
        };
        authorize_resource(state, &principal, permission, resource, run_id).await?;
        Ok(Self { principal, grant })
    }

    async fn server(&self, state: &AppState, id: Uuid) -> Result<McpServerRecord, AppError> {
        let permission = if self.grant.is_some() {
            Permission::ToolsExecute
        } else {
            Permission::Admin
        };
        authorize_resource(state, &self.principal, permission, "mcp_server", Some(id)).await?;
        let server = state.get_mcp_server_by_id(id).await?;
        if let Some(grant) = &self.grant
            && (server.id != grant.mcp_server_id
                || server.team_id != grant.team_id
                || server.status != "active"
                || server.config.get("pinned_ontology").and_then(Value::as_str)
                    != Some(grant.ontology.as_str()))
        {
            return Err(denied());
        }
        Ok(server)
    }

    pub(super) async fn target(
        &self,
        state: &AppState,
        target: &EvolveFleetTargetInput,
        dataset: Option<Uuid>,
    ) -> Result<McpServerRecord, AppError> {
        if let Some(grant) = &self.grant {
            grant.require_target(
                target.mcp_server_id,
                target.target_ontology.as_deref(),
                dataset,
            )?;
        }
        self.server(state, target.mcp_server_id).await
    }

    pub(super) async fn create_target(
        &self,
        state: &AppState,
        input: &CreateEvolveFleetRunRequest,
    ) -> Result<McpServerRecord, AppError> {
        if let Some(grant) = &self.grant {
            if input.team_id.is_some_and(|id| id != grant.team_id)
                || input.agent_id.is_some()
                || input.environment_id.is_some()
                || input.constraints.as_ref().is_some_and(|c| {
                    !c.zero_safety_regression || c.max_quality_regression != Some(0.0)
                })
            {
                return Err(denied());
            }
        } else {
            for (kind, id, permission) in [
                ("team", input.team_id, Permission::Admin),
                ("agent", input.agent_id, Permission::AgentsRead),
                ("environment", input.environment_id, Permission::Admin),
            ] {
                if let Some(id) = id {
                    authorize_resource(state, &self.principal, permission, kind, Some(id)).await?;
                }
            }
        }
        self.target(state, &input.target, input.validation.dataset_id)
            .await
    }

    pub(super) async fn for_run(
        state: &AppState,
        headers: &HeaderMap,
        id: Uuid,
        action: Action,
    ) -> Result<(Self, i64), AppError> {
        let access = Self::authorize(state, headers, action, Some(id)).await?;
        let run = state.get_evolve_fleet_run(id).await?;
        ensure_run_visible_to_principal(state, &access.principal, &run).await?;
        if let Some(grant) = &access.grant {
            grant.require_target(
                run.target.mcp_server_id,
                run.target.target_ontology.as_deref(),
                run.validation.dataset_id,
            )?;
            if run.created_by != grant.subject
                || run.team_id != grant.team_id
                || run.tenant_id != grant.tenant_id
                || (action == Action::Resume
                    && !crate::evolve_fleet::operator_resume_budget_available(&run))
            {
                return Err(denied());
            }
            let session = state.get_session(run.session_id).await?;
            if session.mode.as_deref() != Some("evolve")
                || session.environment_id.is_some()
                || session.mcp_server_id != Some(grant.mcp_server_id)
                || session.target_ontology.as_deref() != Some(grant.ontology.as_str())
            {
                return Err(denied());
            }
            // Cancel acts only on this owner's pinned run and session. It
            // never invokes an agent, and must survive a pack replacement.
            if action != Action::Cancel
                && !crate::evolve_fleet::is_evolve_orchestrator(
                    state,
                    grant.team_id,
                    grant.mcp_server_id,
                    session.agent_id,
                )
                .await?
            {
                return Err(denied());
            }
            access.server(state, run.target.mcp_server_id).await?;
        } else if action != Action::Cancel {
            authorize_resource(
                state,
                &access.principal,
                Permission::Admin,
                "mcp_server",
                Some(run.target.mcp_server_id),
            )
            .await?;
        }
        Ok((access, run.version))
    }

    /// Await exactly one execution. Dropping an HTTP response must not drop
    /// an operator's in-flight lease cleanup. An explicit cancel still uses
    /// the run's CAS transition, while admin requests keep running inline.
    pub(super) async fn finish_execution<F>(
        self,
        operation: impl FnOnce(Principal) -> F,
    ) -> Result<EvolveFleetRunDetail, AppError>
    where
        F: std::future::Future<Output = Result<EvolveFleetRunDetail, AppError>> + Send + 'static,
    {
        let tenant_id = self.principal.tenant_id;
        let execution = Box::pin(operation(self.principal));
        if self.grant.is_none() {
            return execution.await;
        }
        // Tokio tasks do not inherit the request's task-local tenant.
        tokio::spawn(crate::request_auth::scope_request_tenant_id(
            tenant_id, execution,
        ))
        .await
        .map_err(|_| AppError::internal("AIP Evolve execution task did not finish"))?
    }

    pub(super) fn require_execute(&self, has_overrides: bool) -> Result<(), AppError> {
        if self.grant.is_some() && has_overrides {
            return Err(denied());
        }
        Ok(())
    }

    pub(super) fn require_resume(
        &self,
        input: &ResumeEvolveFleetRunRequest,
    ) -> Result<(), AppError> {
        if let Some(grant) = &self.grant
            && (input.additional_spend_usd.is_some()
                || input.max_additional_iterations.is_some()
                || input.rebase_base_revision.is_some()
                || (input.auto_execute.unwrap_or(true)
                    && !grant.actions.contains(&Action::Execute)))
        {
            return Err(denied());
        }
        Ok(())
    }
}

pub(super) async fn catalog(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, AppError> {
    let access = Access::authorize(&state, &headers, Action::Catalog, None).await?;
    let grant = access.grant.as_ref().ok_or_else(denied)?;
    access.server(&state, grant.mcp_server_id).await?;
    let mut datasets = Vec::new();
    for id in &grant.dataset_ids {
        let dataset = state.get_eval_dataset(*id).await?;
        datasets.push(json!({"id":dataset.id,"name":dataset.name}));
    }
    let mut packs = Vec::new();
    if let Some((id, _)) = crate::evolve_fleet::applicable_orchestrator_pack(
        &state,
        grant.team_id,
        grant.mcp_server_id,
    )
    .await?
    {
        let pack = state.get_workflow_pack_installation(id).await?;
        packs.push(json!({"pack_id":pack.pack_id,"status":pack.status}));
    }
    Ok(Json(json!({"datasets":datasets,"packs":packs})))
}
