use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::{AppError, AppState, store_backend::StoreBackend};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct FoundryBridgeCursorRecord {
    pub(crate) id: Uuid,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) stream_kind: String,
    pub(crate) stream_key: String,
    pub(crate) session_id: Uuid,
    pub(crate) cursor_value: String,
    pub(crate) revision: i64,
    pub(crate) last_event_id: Option<String>,
    pub(crate) last_event_digest: Option<String>,
    pub(crate) last_triage_verdict: Option<String>,
    pub(crate) dispatched_count: i64,
    pub(crate) dropped_count: i64,
    pub(crate) last_accepted_at: Option<DateTime<Utc>>,
    pub(crate) last_polled_at: Option<DateTime<Utc>>,
    pub(crate) triage_state: Value,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct FoundryBridgeCursorFilter {
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) stream_kind: Option<String>,
    #[serde(default)]
    pub(crate) session_id: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub(crate) struct UpsertFoundryBridgeCursor {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) stream_kind: String,
    pub(crate) stream_key: String,
    pub(crate) session_id: Uuid,
    pub(crate) cursor_value: String,
    /// Optimistic CAS revision observed before polling the Foundry stream:
    /// - `None` requires that no cursor row exists yet (inserts with `revision = 1`).
    /// - `Some(rev)` requires `revision == rev` (updates atomically to `rev + 1`).
    ///
    /// Prevents slower overlapping ingestion requests from reverting a newer cursor
    /// or overwriting newer duplicate/digest/cooldown triage state.
    pub(crate) expected_revision: Option<i64>,
    pub(crate) last_event_id: Option<String>,
    pub(crate) last_event_digest: Option<String>,
    pub(crate) last_triage_verdict: Option<String>,
    pub(crate) dispatched_delta: i64,
    pub(crate) dropped_delta: i64,
    pub(crate) last_accepted_at: Option<DateTime<Utc>>,
    pub(crate) last_polled_at: Option<DateTime<Utc>>,
    pub(crate) triage_state: Value,
}

fn foundry_bridge_cursor_from_row(row: PgRow) -> Result<FoundryBridgeCursorRecord, AppError> {
    Ok(FoundryBridgeCursorRecord {
        id: row.try_get("id")?,
        mcp_server_id: row.try_get("mcp_server_id")?,
        stream_kind: row.try_get("stream_kind")?,
        stream_key: row.try_get("stream_key")?,
        session_id: row.try_get("session_id")?,
        cursor_value: row.try_get("cursor_value")?,
        revision: row.try_get("revision")?,
        last_event_id: row.try_get("last_event_id")?,
        last_event_digest: row.try_get("last_event_digest")?,
        last_triage_verdict: row.try_get("last_triage_verdict")?,
        dispatched_count: row.try_get("dispatched_count")?,
        dropped_count: row.try_get("dropped_count")?,
        last_accepted_at: row.try_get("last_accepted_at")?,
        last_polled_at: row.try_get("last_polled_at")?,
        triage_state: row.try_get("triage_state")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

impl AppState {
    pub(crate) async fn get_foundry_bridge_cursor(
        &self,
        mcp_server_id: Uuid,
        stream_kind: &str,
        stream_key: &str,
        session_id: Uuid,
    ) -> Result<Option<FoundryBridgeCursorRecord>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                Ok(store
                    .foundry_bridge_cursors
                    .values()
                    .find(|cursor| {
                        cursor.mcp_server_id == mcp_server_id
                            && cursor.stream_kind == stream_kind
                            && cursor.stream_key == stream_key
                            && cursor.session_id == session_id
                    })
                    .cloned())
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT id, mcp_server_id, stream_kind, stream_key, session_id,
                            cursor_value, revision, last_event_id, last_event_digest, last_triage_verdict,
                            dispatched_count, dropped_count, last_accepted_at, last_polled_at,
                            triage_state, created_at, updated_at
                     FROM foundry_bridge_cursors
                     WHERE tenant_id = $1
                       AND mcp_server_id = $2
                       AND stream_kind = $3
                       AND stream_key = $4
                       AND session_id = $5",
                )
                .bind(self.current_tenant_id())
                .bind(mcp_server_id)
                .bind(stream_kind)
                .bind(stream_key)
                .bind(session_id)
                .fetch_optional(pool)
                .await?;
                row.map(foundry_bridge_cursor_from_row).transpose()
            }
        }
    }

    pub(crate) async fn list_foundry_bridge_cursors(
        &self,
        filter: &FoundryBridgeCursorFilter,
    ) -> Result<Vec<FoundryBridgeCursorRecord>, AppError> {
        match &self.store {
            StoreBackend::Memory(inner) => {
                let store = inner.read().await;
                let mut rows: Vec<FoundryBridgeCursorRecord> = store
                    .foundry_bridge_cursors
                    .values()
                    .filter(|cursor| {
                        filter
                            .mcp_server_id
                            .is_none_or(|server_id| cursor.mcp_server_id == server_id)
                            && filter
                                .stream_kind
                                .as_deref()
                                .is_none_or(|kind| cursor.stream_kind == kind)
                            && filter
                                .session_id
                                .is_none_or(|session_id| cursor.session_id == session_id)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    b.updated_at
                        .cmp(&a.updated_at)
                        .then_with(|| a.id.cmp(&b.id))
                });
                Ok(rows)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, mcp_server_id, stream_kind, stream_key, session_id,
                            cursor_value, revision, last_event_id, last_event_digest, last_triage_verdict,
                            dispatched_count, dropped_count, last_accepted_at, last_polled_at,
                            triage_state, created_at, updated_at
                     FROM foundry_bridge_cursors
                     WHERE tenant_id = $1
                       AND ($2::uuid IS NULL OR mcp_server_id = $2)
                       AND ($3::text IS NULL OR stream_kind = $3)
                       AND ($4::uuid IS NULL OR session_id = $4)
                     ORDER BY updated_at DESC, id ASC",
                )
                .bind(self.current_tenant_id())
                .bind(filter.mcp_server_id)
                .bind(filter.stream_kind.as_deref())
                .bind(filter.session_id)
                .fetch_all(pool)
                .await?;
                rows.into_iter()
                    .map(foundry_bridge_cursor_from_row)
                    .collect()
            }
        }
    }

    /// Commits cursor & triage state advancement using optimistic revision CAS so
    /// slower overlapping ingestion requests can never revert a newer cursor or
    /// clobber newer duplicate/digest/cooldown suppression history.
    pub(crate) async fn upsert_foundry_bridge_cursor(
        &self,
        input: UpsertFoundryBridgeCursor,
    ) -> Result<FoundryBridgeCursorRecord, AppError> {
        let now = Utc::now();
        let triage_state = if input.triage_state.is_object() {
            input.triage_state
        } else {
            json!({})
        };
        let dispatched_delta = input.dispatched_delta.max(0);
        let dropped_delta = input.dropped_delta.max(0);
        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let existing_id = store
                    .foundry_bridge_cursors
                    .values()
                    .find(|cursor| {
                        cursor.mcp_server_id == input.mcp_server_id
                            && cursor.stream_kind == input.stream_kind
                            && cursor.stream_key == input.stream_key
                            && cursor.session_id == input.session_id
                    })
                    .map(|cursor| cursor.id);
                match (existing_id, input.expected_revision) {
                    (Some(_), None) => Err(AppError::conflict(
                        "stale foundry bridge cursor revision: concurrent ingestion already initialized stream cursor",
                    )),
                    (None, Some(_)) => Err(AppError::conflict(
                        "stale foundry bridge cursor revision: expected stream cursor no longer exists",
                    )),
                    (Some(id), Some(expected_rev)) => {
                        let cursor =
                            store.foundry_bridge_cursors.get_mut(&id).ok_or_else(|| {
                                AppError::not_found("foundry bridge cursor not found")
                            })?;
                        if cursor.revision != expected_rev {
                            return Err(AppError::conflict(format!(
                                "stale foundry bridge cursor revision: expected {expected_rev}, current {}",
                                cursor.revision
                            )));
                        }
                        cursor.cursor_value = input.cursor_value;
                        cursor.revision = cursor.revision.saturating_add(1);
                        if input.last_event_id.is_some() {
                            cursor.last_event_id = input.last_event_id;
                        }
                        if input.last_event_digest.is_some() {
                            cursor.last_event_digest = input.last_event_digest;
                        }
                        if input.last_triage_verdict.is_some() {
                            cursor.last_triage_verdict = input.last_triage_verdict;
                        }
                        cursor.dispatched_count =
                            cursor.dispatched_count.saturating_add(dispatched_delta);
                        cursor.dropped_count = cursor.dropped_count.saturating_add(dropped_delta);
                        if input.last_accepted_at.is_some() {
                            cursor.last_accepted_at = input.last_accepted_at;
                        }
                        cursor.last_polled_at = input.last_polled_at.or(Some(now));
                        cursor.triage_state = triage_state;
                        cursor.updated_at = now;
                        Ok(cursor.clone())
                    }
                    (None, None) => {
                        let record = FoundryBridgeCursorRecord {
                            id: Uuid::new_v4(),
                            mcp_server_id: input.mcp_server_id,
                            stream_kind: input.stream_kind,
                            stream_key: input.stream_key,
                            session_id: input.session_id,
                            cursor_value: input.cursor_value,
                            revision: 1,
                            last_event_id: input.last_event_id,
                            last_event_digest: input.last_event_digest,
                            last_triage_verdict: input.last_triage_verdict,
                            dispatched_count: dispatched_delta,
                            dropped_count: dropped_delta,
                            last_accepted_at: input.last_accepted_at,
                            last_polled_at: input.last_polled_at.or(Some(now)),
                            triage_state,
                            created_at: now,
                            updated_at: now,
                        };
                        store
                            .foundry_bridge_cursors
                            .insert(record.id, record.clone());
                        Ok(record)
                    }
                }
            }
            StoreBackend::Postgres(pool) => {
                let tenant_id = self.current_tenant_id();
                let row = match input.expected_revision {
                    None => sqlx::query(
                        "INSERT INTO foundry_bridge_cursors (
                            id, tenant_id, mcp_server_id, stream_kind, stream_key, session_id,
                            cursor_value, revision, last_event_id, last_event_digest, last_triage_verdict,
                            dispatched_count, dropped_count, last_accepted_at, last_polled_at,
                            triage_state, created_at, updated_at
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, $9, $10, $11, $12, $13, $14, $15, $16, $16)
                        ON CONFLICT (tenant_id, mcp_server_id, stream_kind, stream_key, session_id)
                        DO NOTHING
                        RETURNING id, mcp_server_id, stream_kind, stream_key, session_id,
                                  cursor_value, revision, last_event_id, last_event_digest, last_triage_verdict,
                                  dispatched_count, dropped_count, last_accepted_at, last_polled_at,
                                  triage_state, created_at, updated_at",
                    )
                    .bind(Uuid::new_v4())
                    .bind(tenant_id)
                    .bind(input.mcp_server_id)
                    .bind(&input.stream_kind)
                    .bind(&input.stream_key)
                    .bind(input.session_id)
                    .bind(&input.cursor_value)
                    .bind(input.last_event_id.as_deref())
                    .bind(input.last_event_digest.as_deref())
                    .bind(input.last_triage_verdict.as_deref())
                    .bind(dispatched_delta)
                    .bind(dropped_delta)
                    .bind(input.last_accepted_at)
                    .bind(input.last_polled_at.or(Some(now)))
                    .bind(&triage_state)
                    .bind(now)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| {
                        AppError::conflict(
                            "stale foundry bridge cursor revision: concurrent ingestion already initialized stream cursor",
                        )
                    })?,
                    Some(expected_rev) => sqlx::query(
                        "UPDATE foundry_bridge_cursors
                         SET cursor_value = $6,
                             revision = foundry_bridge_cursors.revision + 1,
                             last_event_id = COALESCE($7, foundry_bridge_cursors.last_event_id),
                             last_event_digest = COALESCE($8, foundry_bridge_cursors.last_event_digest),
                             last_triage_verdict = COALESCE($9, foundry_bridge_cursors.last_triage_verdict),
                             dispatched_count = foundry_bridge_cursors.dispatched_count + $10,
                             dropped_count = foundry_bridge_cursors.dropped_count + $11,
                             last_accepted_at = COALESCE($12, foundry_bridge_cursors.last_accepted_at),
                             last_polled_at = COALESCE($13, now()),
                             triage_state = $14,
                             updated_at = $15
                         WHERE tenant_id = $1
                           AND mcp_server_id = $2
                           AND stream_kind = $3
                           AND stream_key = $4
                           AND session_id = $5
                           AND revision = $16
                         RETURNING id, mcp_server_id, stream_kind, stream_key, session_id,
                                   cursor_value, revision, last_event_id, last_event_digest, last_triage_verdict,
                                   dispatched_count, dropped_count, last_accepted_at, last_polled_at,
                                   triage_state, created_at, updated_at",
                    )
                    .bind(tenant_id)
                    .bind(input.mcp_server_id)
                    .bind(&input.stream_kind)
                    .bind(&input.stream_key)
                    .bind(input.session_id)
                    .bind(&input.cursor_value)
                    .bind(input.last_event_id.as_deref())
                    .bind(input.last_event_digest.as_deref())
                    .bind(input.last_triage_verdict.as_deref())
                    .bind(dispatched_delta)
                    .bind(dropped_delta)
                    .bind(input.last_accepted_at)
                    .bind(input.last_polled_at.or(Some(now)))
                    .bind(&triage_state)
                    .bind(now)
                    .bind(expected_rev)
                    .fetch_optional(pool)
                    .await?
                    .ok_or_else(|| {
                        AppError::conflict(format!(
                            "stale foundry bridge cursor revision: expected {expected_rev}, concurrent ingestion already advanced stream cursor"
                        ))
                    })?,
                };
                foundry_bridge_cursor_from_row(row)
            }
        }
    }
}
