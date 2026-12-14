//! Durable query projection store for normalized runtime adapter turns (`runtime_turns`).
//!
//! `session_events` remains the append-only source of truth; this projection table is populated
//! alongside `record_runtime_adapter_turn_metadata` and Codex App Server turn transitions and
//! served via `GET /api/sessions/{id}/runtime-turns`.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use crate::{AppError, AppState, store_backend::StoreBackend};

const DEFAULT_RUNTIME_TURNS_LIMIT: usize = 100;
const MAX_RUNTIME_TURNS_LIMIT: usize = 500;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct RuntimeTurn {
    pub(crate) id: Uuid,
    pub(crate) session_id: Uuid,
    pub(crate) profile: String,
    pub(crate) runtime_type: String,
    pub(crate) turn_id: Option<String>,
    pub(crate) status: String,
    pub(crate) resume_handle: Option<Value>,
    pub(crate) output_schema: Option<Value>,
    pub(crate) output_schema_validation: Option<Value>,
    pub(crate) usage: Option<Value>,
    pub(crate) timing: Option<Value>,
    pub(crate) duration_ms: Option<i64>,
    pub(crate) item_count: i32,
    pub(crate) tool_call_count: i32,
    pub(crate) recorded_event_count: i32,
    pub(crate) final_artifact_id: Option<Uuid>,
    pub(crate) started_event_id: Option<Uuid>,
    pub(crate) completed_event_id: Option<Uuid>,
    pub(crate) started_at: Option<DateTime<Utc>>,
    pub(crate) completed_at: Option<DateTime<Utc>>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct RuntimeTurnListFilter {
    #[serde(default)]
    pub(crate) runtime_type: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(default)]
    pub(crate) limit: Option<usize>,
}

pub(crate) fn normalize_runtime_turn_status(raw: Option<&str>, has_completed: bool) -> String {
    match raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("running" | "in_progress" | "started" | "queued" | "pending") => "running".to_string(),
        Some("completed" | "success" | "succeeded" | "done" | "ok") => "completed".to_string(),
        Some("failed" | "failure" | "error") => "failed".to_string(),
        Some("cancelled" | "canceled") => "cancelled".to_string(),
        Some("interrupted" | "aborted") => "interrupted".to_string(),
        Some(_) => "unknown".to_string(),
        None if has_completed => "completed".to_string(),
        None => "running".to_string(),
    }
}

fn runtime_turn_from_row(row: PgRow) -> Result<RuntimeTurn, AppError> {
    Ok(RuntimeTurn {
        id: row.try_get("id")?,
        session_id: row.try_get("session_id")?,
        profile: row.try_get("profile")?,
        runtime_type: row.try_get("runtime_type")?,
        turn_id: row.try_get("turn_id")?,
        status: row.try_get("status")?,
        resume_handle: row.try_get("resume_handle")?,
        output_schema: row.try_get("output_schema")?,
        output_schema_validation: row.try_get("output_schema_validation")?,
        usage: row.try_get("usage")?,
        timing: row.try_get("timing")?,
        duration_ms: row.try_get("duration_ms")?,
        item_count: row.try_get("item_count")?,
        tool_call_count: row.try_get("tool_call_count")?,
        recorded_event_count: row.try_get("recorded_event_count")?,
        final_artifact_id: row.try_get("final_artifact_id")?,
        started_event_id: row.try_get("started_event_id")?,
        completed_event_id: row.try_get("completed_event_id")?,
        started_at: row.try_get("started_at")?,
        completed_at: row.try_get("completed_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

impl AppState {
    pub(crate) async fn record_runtime_turn_projection(
        &self,
        mut turn: RuntimeTurn,
    ) -> Result<RuntimeTurn, AppError> {
        turn.status =
            normalize_runtime_turn_status(Some(&turn.status), turn.completed_at.is_some());
        turn.duration_ms = turn.duration_ms.map(|ms| ms.max(0));
        turn.item_count = turn.item_count.max(0);
        turn.tool_call_count = turn.tool_call_count.max(0);
        turn.recorded_event_count = turn.recorded_event_count.max(0);

        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                if let Some(existing) = store.runtime_turns.get_mut(&turn.id) {
                    let preserved_started_event =
                        existing.started_event_id.or(turn.started_event_id);
                    let preserved_started_at = existing.started_at.or(turn.started_at);
                    let preserved_created_at = existing.created_at;
                    let preserved_session_id = existing.session_id;
                    let preserved_profile = existing.profile.clone();
                    let preserved_runtime_type = existing.runtime_type.clone();
                    let preserved_turn_id =
                        turn.turn_id.clone().or_else(|| existing.turn_id.clone());
                    let preserved_duration_ms = turn.duration_ms.or(existing.duration_ms);
                    let preserved_resume = turn
                        .resume_handle
                        .clone()
                        .or_else(|| existing.resume_handle.clone());
                    let preserved_schema = turn
                        .output_schema
                        .clone()
                        .or_else(|| existing.output_schema.clone());
                    let preserved_validation = turn
                        .output_schema_validation
                        .clone()
                        .or_else(|| existing.output_schema_validation.clone());
                    let preserved_usage = turn.usage.clone().or_else(|| existing.usage.clone());
                    let preserved_timing = turn.timing.clone().or_else(|| existing.timing.clone());
                    let preserved_artifact = turn.final_artifact_id.or(existing.final_artifact_id);
                    let preserved_completed_event =
                        turn.completed_event_id.or(existing.completed_event_id);
                    let preserved_completed_at = turn.completed_at.or(existing.completed_at);

                    turn.session_id = preserved_session_id;
                    turn.profile = preserved_profile;
                    turn.runtime_type = preserved_runtime_type;
                    turn.turn_id = preserved_turn_id;
                    turn.duration_ms = preserved_duration_ms;
                    turn.started_event_id = preserved_started_event;
                    turn.started_at = preserved_started_at;
                    turn.created_at = preserved_created_at;
                    turn.resume_handle = preserved_resume;
                    turn.output_schema = preserved_schema;
                    turn.output_schema_validation = preserved_validation;
                    turn.usage = preserved_usage;
                    turn.timing = preserved_timing;
                    turn.final_artifact_id = preserved_artifact;
                    turn.completed_event_id = preserved_completed_event;
                    turn.completed_at = preserved_completed_at;
                    turn.item_count = existing.item_count.max(turn.item_count);
                    turn.tool_call_count = existing.tool_call_count.max(turn.tool_call_count);
                    turn.recorded_event_count =
                        existing.recorded_event_count.max(turn.recorded_event_count);
                    *existing = turn.clone();
                } else {
                    store.runtime_turns.insert(turn.id, turn.clone());
                }
                Ok(turn)
            }
            StoreBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "INSERT INTO runtime_turns (
                        id, tenant_id, session_id, profile, runtime_type, turn_id, status,
                        resume_handle, output_schema, output_schema_validation, usage, timing,
                        duration_ms, item_count, tool_call_count, recorded_event_count,
                        final_artifact_id, started_event_id, completed_event_id,
                        started_at, completed_at, created_at, updated_at
                    ) VALUES (
                        $1, $2, $3, $4, $5, $6, $7,
                        $8, $9, $10, $11, $12,
                        $13, $14, $15, $16,
                        $17, $18, $19,
                        $20, $21, $22, $23
                    )
                    ON CONFLICT (id) DO UPDATE SET
                        status = EXCLUDED.status,
                        turn_id = COALESCE(EXCLUDED.turn_id, runtime_turns.turn_id),
                        resume_handle = COALESCE(EXCLUDED.resume_handle, runtime_turns.resume_handle),
                        output_schema = COALESCE(EXCLUDED.output_schema, runtime_turns.output_schema),
                        output_schema_validation = COALESCE(EXCLUDED.output_schema_validation, runtime_turns.output_schema_validation),
                        usage = COALESCE(EXCLUDED.usage, runtime_turns.usage),
                        timing = COALESCE(EXCLUDED.timing, runtime_turns.timing),
                        duration_ms = COALESCE(EXCLUDED.duration_ms, runtime_turns.duration_ms),
                        item_count = GREATEST(runtime_turns.item_count, EXCLUDED.item_count),
                        tool_call_count = GREATEST(runtime_turns.tool_call_count, EXCLUDED.tool_call_count),
                        recorded_event_count = GREATEST(runtime_turns.recorded_event_count, EXCLUDED.recorded_event_count),
                        final_artifact_id = COALESCE(EXCLUDED.final_artifact_id, runtime_turns.final_artifact_id),
                        started_event_id = COALESCE(runtime_turns.started_event_id, EXCLUDED.started_event_id),
                        completed_event_id = COALESCE(EXCLUDED.completed_event_id, runtime_turns.completed_event_id),
                        started_at = COALESCE(runtime_turns.started_at, EXCLUDED.started_at),
                        completed_at = COALESCE(EXCLUDED.completed_at, runtime_turns.completed_at),
                        updated_at = EXCLUDED.updated_at
                    WHERE runtime_turns.tenant_id = EXCLUDED.tenant_id
                    RETURNING
                        id, session_id, profile, runtime_type, turn_id, status,
                        resume_handle, output_schema, output_schema_validation, usage, timing,
                        duration_ms, item_count, tool_call_count, recorded_event_count,
                        final_artifact_id, started_event_id, completed_event_id,
                        started_at, completed_at, created_at, updated_at",
                )
                .bind(turn.id)
                .bind(self.current_tenant_id())
                .bind(turn.session_id)
                .bind(&turn.profile)
                .bind(&turn.runtime_type)
                .bind(&turn.turn_id)
                .bind(&turn.status)
                .bind(&turn.resume_handle)
                .bind(&turn.output_schema)
                .bind(&turn.output_schema_validation)
                .bind(&turn.usage)
                .bind(&turn.timing)
                .bind(turn.duration_ms)
                .bind(turn.item_count)
                .bind(turn.tool_call_count)
                .bind(turn.recorded_event_count)
                .bind(turn.final_artifact_id)
                .bind(turn.started_event_id)
                .bind(turn.completed_event_id)
                .bind(turn.started_at)
                .bind(turn.completed_at)
                .bind(turn.created_at)
                .bind(turn.updated_at)
                .fetch_one(pool)
                .await?;
                runtime_turn_from_row(row)
            }
        }
    }

    pub(crate) async fn list_runtime_turns(
        &self,
        session_id: Uuid,
        filter: &RuntimeTurnListFilter,
    ) -> Result<Vec<RuntimeTurn>, AppError> {
        let limit = filter
            .limit
            .unwrap_or(DEFAULT_RUNTIME_TURNS_LIMIT)
            .clamp(1, MAX_RUNTIME_TURNS_LIMIT);
        let runtime_type = filter
            .runtime_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        let status = filter
            .status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        match &self.store {
            StoreBackend::Memory(inner) => {
                let mut turns: Vec<RuntimeTurn> = inner
                    .read()
                    .await
                    .runtime_turns
                    .values()
                    .filter(|turn| turn.session_id == session_id)
                    .filter(|turn| {
                        runtime_type
                            .as_deref()
                            .is_none_or(|rt| turn.runtime_type.eq_ignore_ascii_case(rt))
                    })
                    .filter(|turn| {
                        status
                            .as_deref()
                            .is_none_or(|st| turn.status.eq_ignore_ascii_case(st))
                    })
                    .cloned()
                    .collect();
                turns.sort_by(|a, b| {
                    a.created_at
                        .cmp(&b.created_at)
                        .then_with(|| a.id.cmp(&b.id))
                });
                turns.truncate(limit);
                Ok(turns)
            }
            StoreBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT
                        id, session_id, profile, runtime_type, turn_id, status,
                        resume_handle, output_schema, output_schema_validation, usage, timing,
                        duration_ms, item_count, tool_call_count, recorded_event_count,
                        final_artifact_id, started_event_id, completed_event_id,
                        started_at, completed_at, created_at, updated_at
                     FROM runtime_turns
                     WHERE tenant_id = $1
                       AND session_id = $2
                       AND ($3::text IS NULL OR lower(runtime_type) = $3)
                       AND ($4::text IS NULL OR lower(status) = $4)
                     ORDER BY created_at ASC, id ASC
                     LIMIT $5",
                )
                .bind(self.current_tenant_id())
                .bind(session_id)
                .bind(runtime_type)
                .bind(status)
                .bind(limit as i64)
                .fetch_all(pool)
                .await?;
                rows.into_iter().map(runtime_turn_from_row).collect()
            }
        }
    }
}
