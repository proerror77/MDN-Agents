use std::collections::HashSet;

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::Row;
use uuid::Uuid;

use crate::store_backend::StoreBackend;
use crate::store_rows::{
    semantic_link_from_row, semantic_object_from_row, semantic_source_from_row,
};
use crate::{
    AppError, AppState, CreateSemanticLink, CreateSemanticObject, CreateSemanticSource,
    SemanticLink, SemanticObject, SemanticSource, UpdateSemanticLink, UpdateSemanticObject,
    UpdateSemanticSource, new_audit_log,
};

pub(crate) struct FoundrySyncObjectUpsert {
    pub(crate) object_type: String,
    pub(crate) object_key: String,
    pub(crate) title: String,
    pub(crate) summary: String,
    pub(crate) content: Value,
    pub(crate) semantic_scopes: Value,
    pub(crate) source_uri: String,
    pub(crate) provenance: Value,
}

pub(crate) struct FoundrySyncPersistenceInput {
    pub(crate) source_id: Uuid,
    pub(crate) items: Vec<FoundrySyncObjectUpsert>,
    pub(crate) mark_missing_stale_for_fingerprint: Option<(String, String)>,
    pub(crate) pages_fetched: u32,
    pub(crate) has_more: bool,
    pub(crate) source_provenance_updates: Map<String, Value>,
    pub(crate) synced_at: DateTime<Utc>,
    pub(crate) max_staleness_secs: u64,
    pub(crate) valid_until: DateTime<Utc>,
    pub(crate) release_id: Option<String>,
    pub(crate) audit_subject: String,
    pub(crate) audit_mcp_server_id: Uuid,
    pub(crate) audit_mcp_server_name: String,
    pub(crate) audit_foundry_object_type: String,
    pub(crate) audit_pinned_ontology: Option<String>,
}

pub(crate) struct FoundrySyncPersistenceOutcome {
    pub(crate) source: SemanticSource,
    pub(crate) objects: Vec<SemanticObject>,
    pub(crate) created_count: usize,
    pub(crate) updated_count: usize,
    pub(crate) marked_stale_count: usize,
}

impl AppState {
    pub(crate) async fn list_semantic_sources(&self) -> Result<Vec<SemanticSource>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut sources: Vec<_> = inner
                    .read()
                    .await
                    .semantic_sources
                    .values()
                    .filter(|source| source.archived_at.is_none())
                    .cloned()
                    .collect();
                sources.sort_by_key(|source| source.created_at);
                Ok(sources)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, source_type, source_uri, display_name, owner_type, owner_id, metadata, provenance, freshness, status, last_ingested_at, created_at, updated_at, archived_at
                     FROM semantic_sources
                     WHERE tenant_id = $1 AND archived_at IS NULL
                     ORDER BY created_at ASC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(semantic_source_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_semantic_source(&self, id: Uuid) -> Result<SemanticSource, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .semantic_sources
                .get(&id)
                .filter(|source| source.archived_at.is_none())
                .cloned()
                .ok_or_else(|| AppError::not_found("semantic source not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, source_type, source_uri, display_name, owner_type, owner_id, metadata, provenance, freshness, status, last_ingested_at, created_at, updated_at, archived_at
                     FROM semantic_sources
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic source not found"))?;
                semantic_source_from_row(row)
            }
        }
    }

    pub(crate) async fn create_semantic_source(
        &self,
        input: CreateSemanticSource,
    ) -> Result<SemanticSource, AppError> {
        let now = Utc::now();
        let (owner_type, owner_id) =
            normalize_semantic_source_owner(input.owner_type, input.owner_id)?;
        let source = SemanticSource {
            id: Uuid::new_v4(),
            source_type: normalize_semantic_source_type(&input.source_type)?,
            source_uri: normalize_required_text(&input.source_uri, "semantic source_uri")?,
            display_name: normalize_required_text(&input.display_name, "semantic display_name")?,
            owner_type,
            owner_id,
            metadata: validate_json_object(input.metadata, "semantic source metadata")?,
            provenance: validate_json_object(input.provenance, "semantic source provenance")?,
            freshness: validate_json_object(input.freshness, "semantic source freshness")?,
            status: normalize_semantic_source_status(&input.status)?,
            last_ingested_at: input.last_ingested_at,
            created_at: now,
            updated_at: now,
            archived_at: None,
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if store.semantic_sources.values().any(|existing| {
                    existing.archived_at.is_none()
                        && existing.source_uri.eq_ignore_ascii_case(&source.source_uri)
                }) {
                    return Err(AppError::bad_request(format!(
                        "semantic source already exists: {}",
                        source.source_uri
                    )));
                }
                store.semantic_sources.insert(source.id, source.clone());
                Ok(source)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "INSERT INTO semantic_sources
                        (id, tenant_id, source_type, source_uri, display_name, owner_type, owner_id, metadata, provenance, freshness, status, last_ingested_at, created_at, updated_at, archived_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NULL)
                     RETURNING id, source_type, source_uri, display_name, owner_type, owner_id, metadata, provenance, freshness, status, last_ingested_at, created_at, updated_at, archived_at",
                )
                .bind(source.id)
                .bind(self.current_tenant_id())
                .bind(&source.source_type)
                .bind(&source.source_uri)
                .bind(&source.display_name)
                .bind(&source.owner_type)
                .bind(source.owner_id)
                .bind(&source.metadata)
                .bind(&source.provenance)
                .bind(&source.freshness)
                .bind(&source.status)
                .bind(source.last_ingested_at)
                .bind(source.created_at)
                .bind(source.updated_at)
                .fetch_one(pool)
                .await?;
                semantic_source_from_row(row)
            }
        }
    }

    pub(crate) async fn update_semantic_source(
        &self,
        id: Uuid,
        input: UpdateSemanticSource,
    ) -> Result<SemanticSource, AppError> {
        let mut source = self.get_semantic_source(id).await?;
        if let Some(display_name) = input.display_name {
            source.display_name = normalize_required_text(&display_name, "semantic display_name")?;
        }
        if let Some(owner_type) = input.owner_type {
            source.owner_type = owner_type.and_then(normalize_optional_text);
        }
        if let Some(owner_id) = input.owner_id {
            source.owner_id = owner_id;
        }
        let (owner_type, owner_id) =
            normalize_semantic_source_owner(source.owner_type.take(), source.owner_id)?;
        source.owner_type = owner_type;
        source.owner_id = owner_id;
        if let Some(metadata) = input.metadata {
            source.metadata = validate_json_object(metadata, "semantic source metadata")?;
        }
        if let Some(provenance) = input.provenance {
            source.provenance = validate_json_object(provenance, "semantic source provenance")?;
        }
        if let Some(freshness) = input.freshness {
            source.freshness = validate_json_object(freshness, "semantic source freshness")?;
        }
        if let Some(status) = input.status {
            source.status = normalize_semantic_source_status(&status)?;
        }
        if let Some(last_ingested_at) = input.last_ingested_at {
            source.last_ingested_at = last_ingested_at;
        }
        source.updated_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .semantic_sources
                    .insert(source.id, source.clone());
                Ok(source)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE semantic_sources
                     SET display_name = $3,
                         owner_type = $4,
                         owner_id = $5,
                         metadata = $6,
                         provenance = $7,
                         freshness = $8,
                         status = $9,
                         last_ingested_at = $10,
                         updated_at = $11
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                     RETURNING id, source_type, source_uri, display_name, owner_type, owner_id, metadata, provenance, freshness, status, last_ingested_at, created_at, updated_at, archived_at",
                )
                .bind(self.current_tenant_id())
                .bind(source.id)
                .bind(&source.display_name)
                .bind(&source.owner_type)
                .bind(source.owner_id)
                .bind(&source.metadata)
                .bind(&source.provenance)
                .bind(&source.freshness)
                .bind(&source.status)
                .bind(source.last_ingested_at)
                .bind(source.updated_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic source not found"))?;
                semantic_source_from_row(row)
            }
        }
    }

    pub(crate) async fn archive_semantic_source(
        &self,
        id: Uuid,
    ) -> Result<SemanticSource, AppError> {
        let mut source = self.get_semantic_source(id).await?;
        let archived_at = Utc::now();
        source.status = "archived".to_string();
        source.updated_at = archived_at;
        source.archived_at = Some(archived_at);
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .semantic_sources
                    .insert(source.id, source.clone());
                Ok(source)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE semantic_sources
                     SET status = 'archived', updated_at = $3, archived_at = $3
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                     RETURNING id, source_type, source_uri, display_name, owner_type, owner_id, metadata, provenance, freshness, status, last_ingested_at, created_at, updated_at, archived_at",
                )
                .bind(self.current_tenant_id())
                .bind(source.id)
                .bind(archived_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic source not found"))?;
                semantic_source_from_row(row)
            }
        }
    }

    pub(crate) async fn list_semantic_objects(&self) -> Result<Vec<SemanticObject>, AppError> {
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut objects: Vec<_> = inner
                    .read()
                    .await
                    .semantic_objects
                    .values()
                    .filter(|object| object.archived_at.is_none())
                    .cloned()
                    .map(|object| crate::apply_effective_semantic_object_freshness(object, now))
                    .collect();
                objects.sort_by_key(|object| object.created_at);
                Ok(objects)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at
                     FROM semantic_objects
                     WHERE tenant_id = $1 AND archived_at IS NULL
                     ORDER BY created_at ASC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter()
                    .map(|row| {
                        semantic_object_from_row(row).map(|object| {
                            crate::apply_effective_semantic_object_freshness(object, now)
                        })
                    })
                    .collect()
            }
        }
    }

    pub(crate) async fn list_semantic_objects_for_source(
        &self,
        source_id: Uuid,
    ) -> Result<Vec<SemanticObject>, AppError> {
        self.get_semantic_source(source_id).await?;
        let now = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut objects: Vec<_> = inner
                    .read()
                    .await
                    .semantic_objects
                    .values()
                    .filter(|object| {
                        object.source_id == Some(source_id) && object.archived_at.is_none()
                    })
                    .cloned()
                    .map(|object| crate::apply_effective_semantic_object_freshness(object, now))
                    .collect();
                objects.sort_by_key(|object| object.created_at);
                Ok(objects)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at
                     FROM semantic_objects
                     WHERE tenant_id = $1 AND source_id = $2 AND archived_at IS NULL
                     ORDER BY created_at ASC",
                )
                .bind(self.current_tenant_id())
                .bind(source_id)
                .fetch_all(pool)
                .await?;
                rows.into_iter()
                    .map(|row| {
                        semantic_object_from_row(row).map(|object| {
                            crate::apply_effective_semantic_object_freshness(object, now)
                        })
                    })
                    .collect()
            }
        }
    }

    async fn get_raw_semantic_object(&self, id: Uuid) -> Result<SemanticObject, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .semantic_objects
                .get(&id)
                .filter(|object| object.archived_at.is_none())
                .cloned()
                .ok_or_else(|| AppError::not_found("semantic object not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at
                     FROM semantic_objects
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic object not found"))?;
                semantic_object_from_row(row)
            }
        }
    }

    pub(crate) async fn get_semantic_object(&self, id: Uuid) -> Result<SemanticObject, AppError> {
        let object = self.get_raw_semantic_object(id).await?;
        Ok(crate::apply_effective_semantic_object_freshness(
            object,
            Utc::now(),
        ))
    }

    pub(crate) async fn create_semantic_object(
        &self,
        input: CreateSemanticObject,
    ) -> Result<SemanticObject, AppError> {
        let object = self.prepare_semantic_object(input).await?;
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let key_lower = object.object_key.to_lowercase();
                if store.semantic_objects.values().any(|existing| {
                    existing.archived_at.is_none()
                        && existing.object_key.to_lowercase() == key_lower
                }) {
                    return Err(AppError::bad_request(format!(
                        "semantic object already exists: {}",
                        object.object_key
                    )));
                }
                store.semantic_objects.insert(object.id, object.clone());
                Ok(object)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "INSERT INTO semantic_objects
                        (id, tenant_id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, NULL)
                     RETURNING id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at",
                )
                .bind(object.id)
                .bind(self.current_tenant_id())
                .bind(object.source_id)
                .bind(&object.object_type)
                .bind(&object.object_key)
                .bind(&object.title)
                .bind(&object.summary)
                .bind(&object.content)
                .bind(&object.semantic_scopes)
                .bind(&object.source_uri)
                .bind(&object.provenance)
                .bind(&object.trust_level)
                .bind(&object.freshness)
                .bind(&object.status)
                .bind(object.created_at)
                .bind(object.updated_at)
                .fetch_one(pool)
                .await?;
                semantic_object_from_row(row)
            }
        }
    }

    pub(crate) async fn prepare_semantic_object(
        &self,
        input: CreateSemanticObject,
    ) -> Result<SemanticObject, AppError> {
        let source_uri = match (input.source_id, input.source_uri) {
            (Some(source_id), maybe_uri) => {
                let source = self.get_semantic_source(source_id).await?;
                Some(match maybe_uri.and_then(normalize_optional_text) {
                    Some(uri) => uri,
                    None => source.source_uri,
                })
            }
            (None, Some(uri)) => Some(normalize_required_text(&uri, "semantic object source_uri")?),
            (None, None) => {
                return Err(AppError::bad_request(
                    "semantic object requires source_id or source_uri",
                ));
            }
        };
        let now = Utc::now();
        let object = SemanticObject {
            id: Uuid::new_v4(),
            source_id: input.source_id,
            object_type: normalize_semantic_object_type(&input.object_type)?,
            object_key: normalize_required_text(&input.object_key, "semantic object_key")?,
            title: normalize_required_text(&input.title, "semantic title")?,
            summary: normalize_required_text(&input.summary, "semantic summary")?,
            content: validate_json_object(input.content, "semantic object content")?,
            semantic_scopes: validate_json_object(
                input.semantic_scopes,
                "semantic object semantic_scopes",
            )?,
            source_uri,
            provenance: validate_json_object(input.provenance, "semantic object provenance")?,
            trust_level: normalize_semantic_trust_level(&input.trust_level)?,
            freshness: normalize_semantic_freshness(&input.freshness)?,
            status: normalize_semantic_record_status(&input.status)?,
            created_at: now,
            updated_at: now,
            archived_at: None,
        };
        Ok(object)
    }

    pub(crate) async fn update_semantic_object(
        &self,
        id: Uuid,
        input: UpdateSemanticObject,
    ) -> Result<SemanticObject, AppError> {
        let mut object = self.get_raw_semantic_object(id).await?;
        if let Some(title) = input.title {
            object.title = normalize_required_text(&title, "semantic title")?;
        }
        if let Some(summary) = input.summary {
            object.summary = normalize_required_text(&summary, "semantic summary")?;
        }
        if let Some(content) = input.content {
            object.content = validate_json_object(content, "semantic object content")?;
        }
        if let Some(semantic_scopes) = input.semantic_scopes {
            object.semantic_scopes =
                validate_json_object(semantic_scopes, "semantic object semantic_scopes")?;
        }
        if let Some(source_uri) = input.source_uri {
            object.source_uri = source_uri
                .map(|value| normalize_required_text(&value, "semantic object source_uri"))
                .transpose()?;
        }
        if let Some(provenance) = input.provenance {
            object.provenance = validate_json_object(provenance, "semantic object provenance")?;
        }
        if let Some(trust_level) = input.trust_level {
            object.trust_level = normalize_semantic_trust_level(&trust_level)?;
        }
        if let Some(freshness) = input.freshness {
            object.freshness = normalize_semantic_freshness(&freshness)?;
        }
        if let Some(status) = input.status {
            object.status = normalize_semantic_record_status(&status)?;
        }
        let now = Utc::now();
        object.updated_at = now;
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .semantic_objects
                    .insert(object.id, object.clone());
                Ok(crate::apply_effective_semantic_object_freshness(
                    object, now,
                ))
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE semantic_objects
                     SET title = $3,
                         summary = $4,
                         content = $5,
                         semantic_scopes = $6,
                         source_uri = $7,
                         provenance = $8,
                         trust_level = $9,
                         freshness = $10,
                         status = $11,
                         updated_at = $12
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                     RETURNING id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at",
                )
                .bind(self.current_tenant_id())
                .bind(object.id)
                .bind(&object.title)
                .bind(&object.summary)
                .bind(&object.content)
                .bind(&object.semantic_scopes)
                .bind(&object.source_uri)
                .bind(&object.provenance)
                .bind(&object.trust_level)
                .bind(&object.freshness)
                .bind(&object.status)
                .bind(object.updated_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic object not found"))?;
                let persisted = semantic_object_from_row(row)?;
                Ok(crate::apply_effective_semantic_object_freshness(
                    persisted, now,
                ))
            }
        }
    }

    pub(crate) async fn persist_foundry_semantic_sync(
        &self,
        input: FoundrySyncPersistenceInput,
    ) -> Result<FoundrySyncPersistenceOutcome, AppError> {
        let tenant_id = self.current_tenant_id();
        let synced_keys_lower: HashSet<String> = input
            .items
            .iter()
            .map(|item| item.object_key.to_lowercase())
            .collect();
        let synced_keys_vec: Vec<String> = synced_keys_lower.iter().cloned().collect();

        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let mut source = store
                    .semantic_sources
                    .get(&input.source_id)
                    .filter(|s| s.archived_at.is_none())
                    .cloned()
                    .ok_or_else(|| AppError::not_found("semantic source not found"))?;
                if source.status == "archived" {
                    return Err(AppError::bad_request(
                        "archived semantic source cannot be synced from MDN Foundry",
                    ));
                }

                // Pre-check all cross-source ownership conflicts atomically under the write lock.
                let mut existing_ids: Vec<Option<Uuid>> = Vec::with_capacity(input.items.len());
                for item in &input.items {
                    let key_lower = item.object_key.to_lowercase();
                    let found = store.semantic_objects.values().find(|obj| {
                        obj.archived_at.is_none() && obj.object_key.to_lowercase() == key_lower
                    });
                    if let Some(existing) = found {
                        if existing.source_id != Some(input.source_id) {
                            return Err(AppError::conflict(format!(
                                "projected semantic object key '{}' is already owned by a different semantic source",
                                item.object_key
                            )));
                        }
                        existing_ids.push(Some(existing.id));
                    } else {
                        existing_ids.push(None);
                    }
                }

                let mut created_count = 0usize;
                let mut updated_count = 0usize;
                let mut synced_objects = Vec::with_capacity(input.items.len());

                for (item, existing_id) in input.items.into_iter().zip(existing_ids) {
                    let persisted = if let Some(obj_id) = existing_id {
                        updated_count += 1;
                        let existing = store
                            .semantic_objects
                            .get_mut(&obj_id)
                            .expect("checked existing object under write lock");
                        existing.object_type = item.object_type;
                        existing.title = item.title;
                        existing.summary = item.summary;
                        existing.content = item.content;
                        existing.semantic_scopes = item.semantic_scopes;
                        existing.source_uri = Some(item.source_uri);
                        existing.provenance = item.provenance;
                        existing.trust_level = "source_attested".to_string();
                        existing.freshness = "current".to_string();
                        existing.status = "active".to_string();
                        existing.updated_at = input.synced_at;
                        existing.clone()
                    } else {
                        created_count += 1;
                        let created = SemanticObject {
                            id: Uuid::new_v4(),
                            source_id: Some(input.source_id),
                            object_type: item.object_type,
                            object_key: item.object_key,
                            title: item.title,
                            summary: item.summary,
                            content: item.content,
                            semantic_scopes: item.semantic_scopes,
                            source_uri: Some(item.source_uri),
                            provenance: item.provenance,
                            trust_level: "source_attested".to_string(),
                            freshness: "current".to_string(),
                            status: "active".to_string(),
                            created_at: input.synced_at,
                            updated_at: input.synced_at,
                            archived_at: None,
                        };
                        store.semantic_objects.insert(created.id, created.clone());
                        created
                    };
                    synced_objects.push(persisted);
                }

                let mut marked_stale_count = 0usize;
                if let Some((projection_kind, fingerprint)) =
                    input.mark_missing_stale_for_fingerprint.as_ref()
                {
                    for obj in store.semantic_objects.values_mut() {
                        if obj.archived_at.is_some()
                            || obj.source_id != Some(input.source_id)
                            || obj.status != "active"
                            || obj.freshness == "stale"
                        {
                            continue;
                        }
                        let matches_projection =
                            obj.provenance.get("projection").and_then(Value::as_str)
                                == Some(projection_kind.as_str())
                                && obj
                                    .provenance
                                    .get("foundry_query_fingerprint")
                                    .and_then(Value::as_str)
                                    == Some(fingerprint.as_str());
                        if matches_projection
                            && !synced_keys_lower.contains(&obj.object_key.to_lowercase())
                        {
                            obj.freshness = "stale".to_string();
                            obj.updated_at = input.synced_at;
                            marked_stale_count += 1;
                        }
                    }
                }

                let mut updated_freshness =
                    source.freshness.as_object().cloned().unwrap_or_default();
                updated_freshness.insert("last_synced_at".to_string(), json!(input.synced_at));
                updated_freshness.insert(
                    "observed_at".to_string(),
                    json!(input.synced_at.to_rfc3339()),
                );
                updated_freshness.insert(
                    "max_staleness_secs".to_string(),
                    json!(input.max_staleness_secs),
                );
                updated_freshness.insert(
                    "valid_until".to_string(),
                    json!(input.valid_until.to_rfc3339()),
                );
                if let Some(ref release_id) = input.release_id {
                    updated_freshness.insert("release_id".to_string(), json!(release_id));
                }
                updated_freshness.insert("pages_fetched".to_string(), json!(input.pages_fetched));
                updated_freshness.insert("created_count".to_string(), json!(created_count));
                updated_freshness.insert("updated_count".to_string(), json!(updated_count));
                updated_freshness
                    .insert("marked_stale_count".to_string(), json!(marked_stale_count));
                updated_freshness.insert("has_more".to_string(), json!(input.has_more));

                let mut updated_provenance =
                    source.provenance.as_object().cloned().unwrap_or_default();
                for (k, v) in input.source_provenance_updates {
                    updated_provenance.insert(k, v);
                }

                source.freshness = Value::Object(updated_freshness);
                source.provenance = Value::Object(updated_provenance);
                source.status = "ingested".to_string();
                source.last_ingested_at = Some(input.synced_at);
                source.updated_at = input.synced_at;
                store.semantic_sources.insert(source.id, source.clone());

                let audit = new_audit_log(
                    None,
                    "user",
                    None,
                    "semantic_source.foundry_synced",
                    "semantic_source",
                    Some(source.id),
                    json!({
                        "subject": input.audit_subject,
                        "source_id": source.id,
                        "mcp_server_id": input.audit_mcp_server_id,
                        "mcp_server_name": input.audit_mcp_server_name,
                        "foundry_object_type": input.audit_foundry_object_type,
                        "pinned_ontology": input.audit_pinned_ontology,
                        "pages_fetched": input.pages_fetched,
                        "created_count": created_count,
                        "updated_count": updated_count,
                        "marked_stale_count": marked_stale_count,
                        "has_more": input.has_more,
                        "max_staleness_secs": input.max_staleness_secs,
                        "valid_until": input.valid_until,
                        "release_id": input.release_id,
                    }),
                );
                store.audit_logs.insert(audit.id, audit);

                Ok(FoundrySyncPersistenceOutcome {
                    source,
                    objects: synced_objects,
                    created_count,
                    updated_count,
                    marked_stale_count,
                })
            }
            StoreBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let source_row = sqlx::query(
                    "SELECT id, source_type, source_uri, display_name, owner_type, owner_id, metadata, provenance, freshness, status, last_ingested_at, created_at, updated_at, archived_at
                     FROM semantic_sources
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                     FOR UPDATE",
                )
                .bind(tenant_id)
                .bind(input.source_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::not_found("semantic source not found"))?;
                let source = semantic_source_from_row(source_row)?;
                if source.status == "archived" {
                    return Err(AppError::bad_request(
                        "archived semantic source cannot be synced from MDN Foundry",
                    ));
                }

                let mut created_count = 0usize;
                let mut updated_count = 0usize;
                let mut synced_objects = Vec::with_capacity(input.items.len());

                for item in input.items {
                    let existing_row = sqlx::query(
                        "SELECT id, source_id
                         FROM semantic_objects
                         WHERE tenant_id = $1 AND lower(object_key) = lower($2) AND archived_at IS NULL
                         FOR UPDATE",
                    )
                    .bind(tenant_id)
                    .bind(&item.object_key)
                    .fetch_optional(&mut *tx)
                    .await?;

                    let row = if let Some(existing) = existing_row {
                        let existing_id: Uuid = existing.try_get("id")?;
                        let existing_source_id: Option<Uuid> = existing.try_get("source_id")?;
                        if existing_source_id != Some(input.source_id) {
                            return Err(AppError::conflict(format!(
                                "projected semantic object key '{}' is already owned by a different semantic source",
                                item.object_key
                            )));
                        }
                        updated_count += 1;
                        sqlx::query(
                            "UPDATE semantic_objects
                             SET object_type = $3,
                                 title = $4,
                                 summary = $5,
                                 content = $6,
                                 semantic_scopes = $7,
                                 source_uri = $8,
                                 provenance = $9,
                                 trust_level = 'source_attested',
                                 freshness = 'current',
                                 status = 'active',
                                 updated_at = $10
                             WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                             RETURNING id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at",
                        )
                        .bind(tenant_id)
                        .bind(existing_id)
                        .bind(&item.object_type)
                        .bind(&item.title)
                        .bind(&item.summary)
                        .bind(&item.content)
                        .bind(&item.semantic_scopes)
                        .bind(&item.source_uri)
                        .bind(&item.provenance)
                        .bind(input.synced_at)
                        .fetch_one(&mut *tx)
                        .await?
                    } else {
                        created_count += 1;
                        let new_id = Uuid::new_v4();
                        sqlx::query(
                            "INSERT INTO semantic_objects
                                (id, tenant_id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at)
                             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'source_attested', 'current', 'active', $12, $12, NULL)
                             RETURNING id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at",
                        )
                        .bind(new_id)
                        .bind(tenant_id)
                        .bind(input.source_id)
                        .bind(&item.object_type)
                        .bind(&item.object_key)
                        .bind(&item.title)
                        .bind(&item.summary)
                        .bind(&item.content)
                        .bind(&item.semantic_scopes)
                        .bind(&item.source_uri)
                        .bind(&item.provenance)
                        .bind(input.synced_at)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(|err| {
                            if let sqlx::Error::Database(ref db_err) = err
                                && db_err.code().as_deref() == Some("23505")
                            {
                                return AppError::conflict(format!(
                                    "projected semantic object key '{}' conflicted with an active semantic object",
                                    item.object_key
                                ));
                            }
                            AppError::from(err)
                        })?
                    };
                    synced_objects.push(semantic_object_from_row(row)?);
                }

                let mut marked_stale_count = 0usize;
                if let Some((projection_kind, fingerprint)) =
                    input.mark_missing_stale_for_fingerprint.as_ref()
                {
                    let res = sqlx::query(
                        "UPDATE semantic_objects
                         SET freshness = 'stale', updated_at = $5
                         WHERE tenant_id = $1
                           AND source_id = $2
                           AND archived_at IS NULL
                           AND status = 'active'
                           AND freshness <> 'stale'
                           AND provenance->>'projection' = $3
                           AND provenance->>'foundry_query_fingerprint' = $4
                           AND NOT (lower(object_key) = ANY($6::text[]))",
                    )
                    .bind(tenant_id)
                    .bind(input.source_id)
                    .bind(projection_kind)
                    .bind(fingerprint)
                    .bind(input.synced_at)
                    .bind(&synced_keys_vec)
                    .execute(&mut *tx)
                    .await?;
                    marked_stale_count = res.rows_affected() as usize;
                }

                let mut updated_freshness =
                    source.freshness.as_object().cloned().unwrap_or_default();
                updated_freshness.insert("last_synced_at".to_string(), json!(input.synced_at));
                updated_freshness.insert(
                    "observed_at".to_string(),
                    json!(input.synced_at.to_rfc3339()),
                );
                updated_freshness.insert(
                    "max_staleness_secs".to_string(),
                    json!(input.max_staleness_secs),
                );
                updated_freshness.insert(
                    "valid_until".to_string(),
                    json!(input.valid_until.to_rfc3339()),
                );
                if let Some(ref release_id) = input.release_id {
                    updated_freshness.insert("release_id".to_string(), json!(release_id));
                }
                updated_freshness.insert("pages_fetched".to_string(), json!(input.pages_fetched));
                updated_freshness.insert("created_count".to_string(), json!(created_count));
                updated_freshness.insert("updated_count".to_string(), json!(updated_count));
                updated_freshness
                    .insert("marked_stale_count".to_string(), json!(marked_stale_count));
                updated_freshness.insert("has_more".to_string(), json!(input.has_more));

                let mut updated_provenance =
                    source.provenance.as_object().cloned().unwrap_or_default();
                for (k, v) in input.source_provenance_updates {
                    updated_provenance.insert(k, v);
                }

                let updated_source_row = sqlx::query(
                    "UPDATE semantic_sources
                     SET provenance = $3,
                         freshness = $4,
                         status = 'ingested',
                         last_ingested_at = $5,
                         updated_at = $5
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                     RETURNING id, source_type, source_uri, display_name, owner_type, owner_id, metadata, provenance, freshness, status, last_ingested_at, created_at, updated_at, archived_at",
                )
                .bind(tenant_id)
                .bind(input.source_id)
                .bind(Value::Object(updated_provenance))
                .bind(Value::Object(updated_freshness))
                .bind(input.synced_at)
                .fetch_one(&mut *tx)
                .await?;
                let updated_source = semantic_source_from_row(updated_source_row)?;

                let audit = new_audit_log(
                    None,
                    "user",
                    None,
                    "semantic_source.foundry_synced",
                    "semantic_source",
                    Some(updated_source.id),
                    json!({
                        "subject": input.audit_subject,
                        "source_id": updated_source.id,
                        "mcp_server_id": input.audit_mcp_server_id,
                        "mcp_server_name": input.audit_mcp_server_name,
                        "foundry_object_type": input.audit_foundry_object_type,
                        "pinned_ontology": input.audit_pinned_ontology,
                        "pages_fetched": input.pages_fetched,
                        "created_count": created_count,
                        "updated_count": updated_count,
                        "marked_stale_count": marked_stale_count,
                        "has_more": input.has_more,
                        "max_staleness_secs": input.max_staleness_secs,
                        "valid_until": input.valid_until,
                        "release_id": input.release_id,
                    }),
                );
                sqlx::query(
                    "INSERT INTO audit_logs
                        (id, tenant_id, session_id, actor_type, actor_id, action, resource_type, resource_id, details, created_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                )
                .bind(audit.id)
                .bind(tenant_id)
                .bind(audit.session_id)
                .bind(&audit.actor_type)
                .bind(audit.actor_id)
                .bind(&audit.action)
                .bind(&audit.resource_type)
                .bind(audit.resource_id)
                .bind(&audit.details)
                .bind(audit.created_at)
                .execute(&mut *tx)
                .await?;

                tx.commit().await?;

                Ok(FoundrySyncPersistenceOutcome {
                    source: updated_source,
                    objects: synced_objects,
                    created_count,
                    updated_count,
                    marked_stale_count,
                })
            }
        }
    }

    pub(crate) async fn archive_semantic_object(
        &self,
        id: Uuid,
    ) -> Result<SemanticObject, AppError> {
        let mut object = self.get_raw_semantic_object(id).await?;
        let archived_at = Utc::now();
        object.status = "archived".to_string();
        object.updated_at = archived_at;
        object.archived_at = Some(archived_at);
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .semantic_objects
                    .insert(object.id, object.clone());
                Ok(object)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE semantic_objects
                     SET status = 'archived', updated_at = $3, archived_at = $3
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                     RETURNING id, source_id, object_type, object_key, title, summary, content, semantic_scopes, source_uri, provenance, trust_level, freshness, status, created_at, updated_at, archived_at",
                )
                .bind(self.current_tenant_id())
                .bind(object.id)
                .bind(archived_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic object not found"))?;
                semantic_object_from_row(row)
            }
        }
    }

    pub(crate) async fn list_semantic_links(&self) -> Result<Vec<SemanticLink>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut links: Vec<_> = inner
                    .read()
                    .await
                    .semantic_links
                    .values()
                    .filter(|link| link.archived_at.is_none())
                    .cloned()
                    .collect();
                links.sort_by_key(|link| link.created_at);
                Ok(links)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, from_entity_type, from_entity_id, relation_type, to_entity_type, to_entity_id, metadata, provenance, confidence, status, created_at, updated_at, archived_at
                     FROM semantic_links
                     WHERE tenant_id = $1 AND archived_at IS NULL
                     ORDER BY created_at ASC",
                )
                .bind(self.current_tenant_id())
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(semantic_link_from_row).collect()
            }
        }
    }

    pub(crate) async fn get_semantic_link(&self, id: Uuid) -> Result<SemanticLink, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => inner
                .read()
                .await
                .semantic_links
                .get(&id)
                .filter(|link| link.archived_at.is_none())
                .cloned()
                .ok_or_else(|| AppError::not_found("semantic link not found")),
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, from_entity_type, from_entity_id, relation_type, to_entity_type, to_entity_id, metadata, provenance, confidence, status, created_at, updated_at, archived_at
                     FROM semantic_links
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL",
                )
                .bind(self.current_tenant_id())
                .bind(id)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic link not found"))?;
                semantic_link_from_row(row)
            }
        }
    }

    pub(crate) async fn create_semantic_link(
        &self,
        input: CreateSemanticLink,
    ) -> Result<SemanticLink, AppError> {
        let now = Utc::now();
        let link = SemanticLink {
            id: Uuid::new_v4(),
            from_entity_type: normalize_semantic_entity_type(&input.from_entity_type)?,
            from_entity_id: normalize_required_text(&input.from_entity_id, "from_entity_id")?,
            relation_type: normalize_semantic_relation_type(&input.relation_type)?,
            to_entity_type: normalize_semantic_entity_type(&input.to_entity_type)?,
            to_entity_id: normalize_required_text(&input.to_entity_id, "to_entity_id")?,
            metadata: validate_json_object(input.metadata, "semantic link metadata")?,
            provenance: validate_json_object(input.provenance, "semantic link provenance")?,
            confidence: validate_semantic_confidence(input.confidence)?,
            status: normalize_semantic_record_status(&input.status)?,
            created_at: now,
            updated_at: now,
            archived_at: None,
        };
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if store.semantic_links.values().any(|existing| {
                    existing.archived_at.is_none()
                        && existing
                            .from_entity_type
                            .eq_ignore_ascii_case(&link.from_entity_type)
                        && existing.from_entity_id == link.from_entity_id
                        && existing
                            .relation_type
                            .eq_ignore_ascii_case(&link.relation_type)
                        && existing
                            .to_entity_type
                            .eq_ignore_ascii_case(&link.to_entity_type)
                        && existing.to_entity_id == link.to_entity_id
                }) {
                    return Err(AppError::bad_request("semantic link already exists"));
                }
                store.semantic_links.insert(link.id, link.clone());
                Ok(link)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "INSERT INTO semantic_links
                        (id, tenant_id, from_entity_type, from_entity_id, relation_type, to_entity_type, to_entity_id, metadata, provenance, confidence, status, created_at, updated_at, archived_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NULL)
                     RETURNING id, from_entity_type, from_entity_id, relation_type, to_entity_type, to_entity_id, metadata, provenance, confidence, status, created_at, updated_at, archived_at",
                )
                .bind(link.id)
                .bind(self.current_tenant_id())
                .bind(&link.from_entity_type)
                .bind(&link.from_entity_id)
                .bind(&link.relation_type)
                .bind(&link.to_entity_type)
                .bind(&link.to_entity_id)
                .bind(&link.metadata)
                .bind(&link.provenance)
                .bind(link.confidence)
                .bind(&link.status)
                .bind(link.created_at)
                .bind(link.updated_at)
                .fetch_one(pool)
                .await?;
                semantic_link_from_row(row)
            }
        }
    }

    pub(crate) async fn update_semantic_link(
        &self,
        id: Uuid,
        input: UpdateSemanticLink,
    ) -> Result<SemanticLink, AppError> {
        let mut link = self.get_semantic_link(id).await?;
        if let Some(metadata) = input.metadata {
            link.metadata = validate_json_object(metadata, "semantic link metadata")?;
        }
        if let Some(provenance) = input.provenance {
            link.provenance = validate_json_object(provenance, "semantic link provenance")?;
        }
        if let Some(confidence) = input.confidence {
            link.confidence = validate_semantic_confidence(confidence)?;
        }
        if let Some(status) = input.status {
            link.status = normalize_semantic_record_status(&status)?;
        }
        link.updated_at = Utc::now();
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .semantic_links
                    .insert(link.id, link.clone());
                Ok(link)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE semantic_links
                     SET metadata = $3,
                         provenance = $4,
                         confidence = $5,
                         status = $6,
                         updated_at = $7
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                     RETURNING id, from_entity_type, from_entity_id, relation_type, to_entity_type, to_entity_id, metadata, provenance, confidence, status, created_at, updated_at, archived_at",
                )
                .bind(self.current_tenant_id())
                .bind(link.id)
                .bind(&link.metadata)
                .bind(&link.provenance)
                .bind(link.confidence)
                .bind(&link.status)
                .bind(link.updated_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic link not found"))?;
                semantic_link_from_row(row)
            }
        }
    }

    pub(crate) async fn archive_semantic_link(&self, id: Uuid) -> Result<SemanticLink, AppError> {
        let mut link = self.get_semantic_link(id).await?;
        let archived_at = Utc::now();
        link.status = "archived".to_string();
        link.updated_at = archived_at;
        link.archived_at = Some(archived_at);
        match &self.store {
            StoreBackend::Memory(inner) => {
                inner
                    .write()
                    .await
                    .semantic_links
                    .insert(link.id, link.clone());
                Ok(link)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "UPDATE semantic_links
                     SET status = 'archived', updated_at = $3, archived_at = $3
                     WHERE tenant_id = $1 AND id = $2 AND archived_at IS NULL
                     RETURNING id, from_entity_type, from_entity_id, relation_type, to_entity_type, to_entity_id, metadata, provenance, confidence, status, created_at, updated_at, archived_at",
                )
                .bind(self.current_tenant_id())
                .bind(link.id)
                .bind(archived_at)
                .fetch_optional(pool)
                .await?
                .ok_or_else(|| AppError::not_found("semantic link not found"))?;
                semantic_link_from_row(row)
            }
        }
    }
}

fn normalize_required_text(value: &str, label: &str) -> Result<String, AppError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        Err(AppError::bad_request(format!("{label} cannot be empty")))
    } else {
        Ok(trimmed.to_string())
    }
}

fn normalize_optional_text(value: String) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn normalize_semantic_source_owner(
    owner_type: Option<String>,
    owner_id: Option<Uuid>,
) -> Result<(Option<String>, Option<Uuid>), AppError> {
    let owner_type = owner_type
        .and_then(normalize_optional_text)
        .map(|value| value.to_ascii_lowercase().replace('-', "_"));
    match (owner_type, owner_id) {
        (None, None) => Ok((None, None)),
        (None, Some(_)) | (Some(_), None) => Err(AppError::bad_request(
            "semantic source owner_type and owner_id must be provided together",
        )),
        (Some(owner_type), Some(owner_id))
            if matches!(
                owner_type.as_str(),
                "project"
                    | "team"
                    | "agent"
                    | "session"
                    | "work_item"
                    | "workflow_pack_installation"
            ) =>
        {
            Ok((Some(owner_type), Some(owner_id)))
        }
        (Some(_), Some(_)) => Err(AppError::bad_request(
            "semantic source owner_type is not supported",
        )),
    }
}

fn validate_json_object(value: Value, label: &str) -> Result<Value, AppError> {
    if value.is_object() {
        Ok(value)
    } else {
        Err(AppError::bad_request(format!(
            "{label} must be a JSON object"
        )))
    }
}

fn normalize_semantic_source_type(value: &str) -> Result<String, AppError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "repo_doc" | "session_history" | "artifact" | "workflow_pack" | "mcp_source" | "feishu"
        | "lark" | "github" | "upload" | "external" | "memory" => Ok(normalized),
        _ => Err(AppError::bad_request(
            "semantic source_type must be repo_doc, session_history, artifact, workflow_pack, mcp_source, feishu, lark, github, upload, external, or memory",
        )),
    }
}

fn normalize_semantic_source_status(value: &str) -> Result<String, AppError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "active" | "discovered" | "ingested" | "stale" | "archived" => Ok(normalized),
        _ => Err(AppError::bad_request(
            "semantic source status must be active, discovered, ingested, stale, or archived",
        )),
    }
}

pub(crate) fn normalize_semantic_object_type(value: &str) -> Result<String, AppError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "action" | "agent" | "connector" | "decision" | "eval" | "profile" | "release_gate"
        | "runbook" | "schema" | "skill" | "code_module" | "workflow" | "policy" | "memory"
        | "artifact" | "project" | "repo" | "service" | "pack" | "work_item"
        | "business_object" | "business_metric" => Ok(normalized),
        _ => Err(AppError::bad_request(
            "semantic object_type must be action, agent, connector, decision, eval, profile, release_gate, runbook, schema, skill, code_module, workflow, policy, memory, artifact, project, repo, service, pack, work_item, business_object, or business_metric",
        )),
    }
}

fn normalize_semantic_entity_type(value: &str) -> Result<String, AppError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "action" | "agent" | "connector" | "eval" | "profile" | "release_gate" | "schema"
        | "skill" | "project" | "repo" | "service" | "workflow" | "policy" | "pack" | "memory"
        | "artifact" | "session" | "manager_plan" | "runtime_profile" | "semantic_source"
        | "semantic_object" => Ok(normalized),
        _ => Err(AppError::bad_request(
            "semantic entity type is not supported by the minimal semantic kernel",
        )),
    }
}

fn normalize_semantic_relation_type(value: &str) -> Result<String, AppError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    if normalized.is_empty() {
        Err(AppError::bad_request(
            "semantic relation_type cannot be empty",
        ))
    } else {
        Ok(normalized)
    }
}

fn normalize_semantic_trust_level(value: &str) -> Result<String, AppError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "unverified" | "source_attested" | "human_verified" | "system_verified" => Ok(normalized),
        _ => Err(AppError::bad_request(
            "semantic trust_level must be unverified, source_attested, human_verified, or system_verified",
        )),
    }
}

fn normalize_semantic_freshness(value: &str) -> Result<String, AppError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "unknown" | "current" | "stale" | "expired" => Ok(normalized),
        _ => Err(AppError::bad_request(
            "semantic freshness must be unknown, current, stale, or expired",
        )),
    }
}

fn normalize_semantic_record_status(value: &str) -> Result<String, AppError> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "active" | "archived" => Ok(normalized),
        _ => Err(AppError::bad_request(
            "semantic record status must be active or archived",
        )),
    }
}

fn validate_semantic_confidence(value: f64) -> Result<f64, AppError> {
    if (0.0..=1.0).contains(&value) {
        Ok(value)
    } else {
        Err(AppError::bad_request(
            "semantic link confidence must be between 0.0 and 1.0",
        ))
    }
}
