use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::{AppError, AppState, FoundryDependencyFilter, FoundryOntologyDependency};

const FOUNDRY_ONTOLOGY_DEPENDENCY_COLUMNS: &str = "id, tenant_id, team_id, mcp_server_id, ontology_name, target_kind, target_id, resource_kind, resource_ref, required_for_gate, policy_name, created_by, created_at";

fn foundry_ontology_dependency_from_row(row: PgRow) -> Result<FoundryOntologyDependency, AppError> {
    Ok(FoundryOntologyDependency {
        id: row.try_get("id")?,
        tenant_id: row.try_get("tenant_id")?,
        team_id: row.try_get("team_id")?,
        mcp_server_id: row.try_get("mcp_server_id")?,
        ontology_name: row.try_get("ontology_name")?,
        target_kind: row.try_get("target_kind")?,
        target_id: row.try_get("target_id")?,
        resource_kind: row.try_get("resource_kind")?,
        resource_ref: row.try_get("resource_ref")?,
        required_for_gate: row.try_get("required_for_gate")?,
        policy_name: row.try_get("policy_name")?,
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
    })
}

impl AppState {
    pub(crate) async fn create_foundry_ontology_dependency(
        &self,
        dependency: FoundryOntologyDependency,
    ) -> Result<FoundryOntologyDependency, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut guard = inner.write().await;
                let duplicate = guard
                    .foundry_ontology_dependencies
                    .values()
                    .any(|existing| {
                        existing.tenant_id == dependency.tenant_id
                            && existing.mcp_server_id == dependency.mcp_server_id
                            && existing.ontology_name == dependency.ontology_name
                            && existing.target_kind == dependency.target_kind
                            && existing.target_id == dependency.target_id
                            && existing.resource_kind == dependency.resource_kind
                            && existing.resource_ref == dependency.resource_ref
                    });
                if duplicate {
                    return Err(AppError::conflict(
                        "foundry ontology dependency binding already exists",
                    ));
                }
                guard
                    .foundry_ontology_dependencies
                    .insert(dependency.id, dependency.clone());
                Ok(dependency)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "INSERT INTO foundry_ontology_dependencies
                        ({FOUNDRY_ONTOLOGY_DEPENDENCY_COLUMNS})
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                     RETURNING {FOUNDRY_ONTOLOGY_DEPENDENCY_COLUMNS}"
                );
                let result = sqlx::query(&sql)
                    .bind(dependency.id)
                    .bind(dependency.tenant_id)
                    .bind(dependency.team_id)
                    .bind(dependency.mcp_server_id)
                    .bind(&dependency.ontology_name)
                    .bind(&dependency.target_kind)
                    .bind(dependency.target_id)
                    .bind(&dependency.resource_kind)
                    .bind(&dependency.resource_ref)
                    .bind(dependency.required_for_gate)
                    .bind(&dependency.policy_name)
                    .bind(&dependency.created_by)
                    .bind(dependency.created_at)
                    .fetch_one(pool)
                    .await;
                match result {
                    Ok(row) => foundry_ontology_dependency_from_row(row),
                    Err(sqlx::Error::Database(db_err))
                        if db_err.code().as_deref() == Some("23505") =>
                    {
                        Err(AppError::conflict(
                            "foundry ontology dependency binding already exists",
                        ))
                    }
                    Err(err) => Err(err.into()),
                }
            }
        }
    }

    pub(crate) async fn list_foundry_ontology_dependencies(
        &self,
        filter: &FoundryDependencyFilter,
    ) -> Result<Vec<FoundryOntologyDependency>, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut rows: Vec<FoundryOntologyDependency> = inner
                    .read()
                    .await
                    .foundry_ontology_dependencies
                    .values()
                    .filter(|dep| dep.tenant_id == tenant_id)
                    .filter(|dep| {
                        filter
                            .mcp_server_id
                            .is_none_or(|server_id| dep.mcp_server_id == server_id)
                    })
                    .filter(|dep| {
                        filter
                            .ontology_name
                            .as_deref()
                            .is_none_or(|name| dep.ontology_name == name)
                    })
                    .filter(|dep| {
                        filter
                            .target_kind
                            .as_deref()
                            .is_none_or(|kind| dep.target_kind == kind)
                    })
                    .filter(|dep| {
                        filter
                            .target_id
                            .is_none_or(|target_id| dep.target_id == target_id)
                    })
                    .filter(|dep| {
                        filter
                            .resource_kind
                            .as_deref()
                            .is_none_or(|kind| dep.resource_kind == kind)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|left, right| {
                    left.ontology_name
                        .cmp(&right.ontology_name)
                        .then_with(|| left.target_kind.cmp(&right.target_kind))
                        .then_with(|| left.resource_kind.cmp(&right.resource_kind))
                        .then_with(|| left.resource_ref.cmp(&right.resource_ref))
                        .then_with(|| left.id.cmp(&right.id))
                });
                Ok(rows)
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {FOUNDRY_ONTOLOGY_DEPENDENCY_COLUMNS}
                     FROM foundry_ontology_dependencies
                     WHERE tenant_id = $1
                       AND ($2::uuid IS NULL OR mcp_server_id = $2)
                       AND ($3::text IS NULL OR ontology_name = $3)
                       AND ($4::text IS NULL OR target_kind = $4)
                       AND ($5::uuid IS NULL OR target_id = $5)
                       AND ($6::text IS NULL OR resource_kind = $6)
                     ORDER BY ontology_name ASC, target_kind ASC, resource_kind ASC, resource_ref ASC, id ASC"
                );
                let rows = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(filter.mcp_server_id)
                    .bind(&filter.ontology_name)
                    .bind(&filter.target_kind)
                    .bind(filter.target_id)
                    .bind(&filter.resource_kind)
                    .fetch_all(pool)
                    .await?;
                rows.into_iter()
                    .map(foundry_ontology_dependency_from_row)
                    .collect()
            }
        }
    }

    pub(crate) async fn get_foundry_ontology_dependency(
        &self,
        id: Uuid,
    ) -> Result<FoundryOntologyDependency, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .foundry_ontology_dependencies
                .get(&id)
                .filter(|dep| dep.tenant_id == tenant_id)
                .cloned()
                .ok_or_else(|| AppError::not_found("foundry ontology dependency not found")),
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "SELECT {FOUNDRY_ONTOLOGY_DEPENDENCY_COLUMNS}
                     FROM foundry_ontology_dependencies
                     WHERE tenant_id = $1 AND id = $2"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("foundry ontology dependency not found"))?;
                foundry_ontology_dependency_from_row(row)
            }
        }
    }

    pub(crate) async fn delete_foundry_ontology_dependency(
        &self,
        id: Uuid,
    ) -> Result<FoundryOntologyDependency, AppError> {
        let tenant_id = self.current_tenant_id();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut guard = inner.write().await;
                let matches_tenant = guard
                    .foundry_ontology_dependencies
                    .get(&id)
                    .is_some_and(|dep| dep.tenant_id == tenant_id);
                if !matches_tenant {
                    return Err(AppError::not_found("foundry ontology dependency not found"));
                }
                guard
                    .foundry_ontology_dependencies
                    .remove(&id)
                    .ok_or_else(|| AppError::not_found("foundry ontology dependency not found"))
            }
            StoreBackend::Postgres(pool) => {
                let sql = format!(
                    "DELETE FROM foundry_ontology_dependencies
                     WHERE tenant_id = $1 AND id = $2
                     RETURNING {FOUNDRY_ONTOLOGY_DEPENDENCY_COLUMNS}"
                );
                let row = sqlx::query(&sql)
                    .bind(tenant_id)
                    .bind(id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| AppError::not_found("foundry ontology dependency not found"))?;
                foundry_ontology_dependency_from_row(row)
            }
        }
    }
}
