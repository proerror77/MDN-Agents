use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use axum::http::HeaderMap;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::*;

pub(crate) const CONTEXT_PACKET_REFRESH_DEFERRED_EVENT: &str = "context_packet.refresh_deferred";
pub(crate) const CONTEXT_PACKET_REFRESH_COMPLETED_EVENT: &str = "context_packet.refresh_completed";

fn context_packet_refresh_is_deferred(events: &[SessionEvent]) -> bool {
    events
        .iter()
        .rev()
        .find(|event| {
            matches!(
                event.event_type.as_str(),
                CONTEXT_PACKET_REFRESH_DEFERRED_EVENT | CONTEXT_PACKET_REFRESH_COMPLETED_EVENT
            )
        })
        .is_some_and(|event| event.event_type == CONTEXT_PACKET_REFRESH_DEFERRED_EVENT)
}

/// Derive a bounded model-visible summary from the claimed job and stored tool call.
/// The adapter response may contain arbitrary provider data.
async fn native_connector_readbacks(
    state: &AppState,
    events: &[&SessionEvent],
    jobs: &HashMap<Uuid, &execution_queue::ExecutionJob>,
    task_grant_id: Option<Uuid>,
) -> Result<Vec<provider::NativeConnectorReadback>, AppError> {
    let mut seen = HashSet::new();
    let mut outcomes = Vec::new();
    for event in events.iter().rev() {
        let job = match event.event_type.as_str() {
            "tool.result" if event.actor_type == "tool" => event.payload["execution_job_id"]
                .as_str()
                .and_then(|id| Uuid::parse_str(id).ok())
                .and_then(|id| jobs.get(&id))
                .filter(|job| {
                    event.actor_id == Some(job.tool_call_id)
                        && job.status == ExecutionJobStatus::Completed
                }),
            // build_harness_context checks these events against their durable jobs.
            "execution.completed" | "execution.failed" | "execution.outcome_unknown" => {
                event.actor_id.and_then(|id| jobs.get(&id))
            }
            _ => None,
        };
        let Some(job) = job else { continue };
        if job.tool_name != "native.connector.call" || !seen.insert(job.tool_call_id) {
            continue;
        }
        let call = state.get_tool_call(job.tool_call_id).await?;
        if task_grant_id.is_some() && call.task_grant_id != task_grant_id {
            continue;
        }
        let result = call.result.as_ref();
        let status = call
            .error
            .as_ref()
            .and_then(|error| error["status"].as_str())
            .or_else(|| result.and_then(|result| result["status"].as_str()));
        let status = if status == Some("native_connector_committed") {
            result.and_then(|result| result["adapter_result"]["status"].as_str())
        } else {
            status
        };
        let status = match (&job.status, status) {
            (ExecutionJobStatus::OutcomeUnknown, _) => "outcome_unknown",
            (_, Some("dry_run_prepared")) => "dry_run_prepared",
            (_, Some("live_disabled")) => "live_disabled",
            (_, Some("provider_rejected")) => "provider_rejected",
            (_, Some("provider_responded" | "live_called")) => "provider_responded",
            _ => "outcome_unknown",
        };
        outcomes.push(provider::NativeConnectorReadback {
            tool_call_id: call.id,
            status,
        });
        if outcomes.len() == 10 {
            break;
        }
    }
    Ok(outcomes)
}

pub(crate) const MAX_HARNESS_TOOL_RESULTS: usize = 10;
pub(crate) const MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES: usize = 16 * 1024;
pub(crate) const MAX_HARNESS_FOUNDRY_CHANGES: usize = 10;
pub(crate) const MAX_HARNESS_FOUNDRY_CHANGE_PAYLOAD_BYTES: usize = 8 * 1024;
const MAX_HARNESS_EXECUTION_EVENTS: usize = 10;
const MAX_HARNESS_EXECUTION_EVENT_PAYLOAD_BYTES: usize = 8 * 1024;
const MAX_HARNESS_EXECUTION_EVENTS_TOTAL_BYTES: usize = 32 * 1024;
const MAX_HARNESS_CUSTOM_TOOL_RESULTS: usize = 10;
const MAX_HARNESS_CUSTOM_TOOL_RESULT_PAYLOAD_BYTES: usize = 8 * 1024;
const MAX_HARNESS_CUSTOM_TOOL_RESULTS_TOTAL_BYTES: usize = 32 * 1024;
const MAX_HARNESS_GOAL_EVENTS: usize = 10;
const MAX_HARNESS_GOAL_EVENT_PAYLOAD_BYTES: usize = 8 * 1024;
const MAX_HARNESS_GOAL_EVENTS_TOTAL_BYTES: usize = 32 * 1024;
const MAX_HARNESS_LAST_USER_MESSAGE_BYTES: usize = 32 * 1024;
const MAX_HARNESS_LATEST_GOAL_EVENT_BYTES: usize = 8 * 1024;

/// Returns the largest byte index `<= max_bytes` on a valid UTF-8 char boundary.
pub(crate) fn utf8_floor_char_boundary(input: &str, max_bytes: usize) -> usize {
    if max_bytes >= input.len() {
        return input.len();
    }
    let mut boundary = max_bytes;
    while boundary > 0 && !input.is_char_boundary(boundary) {
        boundary -= 1;
    }
    boundary
}

/// Truncates a UTF-8 string so its byte length never exceeds `max_bytes`,
/// strictly honoring UTF-8 character boundaries and appending a marker when space permits.
pub(crate) fn truncate_utf8_str_bytes(input: &str, max_bytes: usize) -> (String, bool) {
    if input.len() <= max_bytes {
        return (input.to_string(), false);
    }
    const SUFFIX: &str = "...[truncated]";
    if max_bytes <= SUFFIX.len() {
        let end = utf8_floor_char_boundary(input, max_bytes);
        return (input[..end].to_string(), true);
    }
    let end = utf8_floor_char_boundary(input, max_bytes - SUFFIX.len());
    let mut out = String::with_capacity(end + SUFFIX.len());
    out.push_str(&input[..end]);
    out.push_str(SUFFIX);
    (out, true)
}

pub(crate) fn bound_harness_json_value(content: &Value, max_bytes: usize) -> (Value, bool) {
    let serialized = serde_json::to_string(content).unwrap_or_default();
    if serialized.len() <= max_bytes {
        return (content.clone(), false);
    }
    let original_bytes = serialized.len();
    let empty_wrapper_bytes = serde_json::to_string(&json!({
        "truncated": true,
        "original_bytes": original_bytes,
        "preview": "",
    }))
    .map(|value| value.len())
    .unwrap_or(64);
    if max_bytes < empty_wrapper_bytes {
        let minimal_marker = json!({"truncated": true});
        if serde_json::to_string(&minimal_marker).is_ok_and(|value| value.len() <= max_bytes) {
            return (minimal_marker, true);
        }
        if max_bytes >= 2 {
            return (json!(""), true);
        }
        if max_bytes == 1 {
            return (json!(0), true);
        }
        return (Value::Null, true);
    }
    let available_escaped_bytes = max_bytes.saturating_sub(empty_wrapper_bytes);
    let mut end = 0usize;
    let mut escaped_bytes = 0usize;
    for (idx, ch) in serialized.char_indices() {
        let char_escaped_len = match ch {
            '"' | '\\' | '\u{08}' | '\u{0C}' | '\n' | '\r' | '\t' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        };
        if escaped_bytes + char_escaped_len > available_escaped_bytes {
            break;
        }
        escaped_bytes += char_escaped_len;
        end = idx + ch.len_utf8();
    }
    (
        json!({
            "truncated": true,
            "original_bytes": original_bytes,
            "preview": &serialized[..end],
        }),
        true,
    )
}

pub(crate) fn bound_harness_tool_result_content(content: &Value, max_bytes: usize) -> Value {
    bound_harness_json_value(content, max_bytes).0
}

fn bound_harness_array_total_bytes(
    items: Vec<Value>,
    max_total_bytes: usize,
) -> (Vec<Value>, usize) {
    let mut kept = Vec::new();
    let mut used_bytes = 2usize; // `[]`
    let mut dropped = 0usize;
    for item in items {
        let item_bytes = serde_json::to_string(&item)
            .map(|s| s.len() + 1)
            .unwrap_or(max_total_bytes + 1);
        if used_bytes + item_bytes > max_total_bytes {
            dropped += 1;
            continue;
        }
        used_bytes += item_bytes;
        kept.push(item);
    }
    (kept, dropped)
}

fn serialized_vec_bytes(items: &[Value]) -> usize {
    if items.is_empty() {
        return 0;
    }
    serde_json::to_string(items).map(|s| s.len()).unwrap_or(0)
}

fn harness_context_serialized_bytes(context: &HarnessContext) -> usize {
    serde_json::to_string(context).map(|s| s.len()).unwrap_or(0)
}

fn harness_context_wire_bytes(context: &HarnessContext) -> usize {
    harness_context_serialized_bytes(context)
        .saturating_add(crate::provider::render_harness_system_prompt(&context.system_prompt).len())
}

#[cfg(test)]
pub(crate) fn enforce_harness_context_byte_budget(
    context: &mut HarnessContext,
    max_bytes: usize,
    truncated_fields: BTreeSet<String>,
    dropped_history_items: BTreeMap<String, usize>,
) {
    enforce_harness_context_byte_budget_measured(
        context,
        max_bytes,
        truncated_fields,
        dropped_history_items,
        harness_context_serialized_bytes,
    );
}

pub(crate) fn enforce_harness_wire_byte_budget(
    context: &mut HarnessContext,
    max_wire_bytes: usize,
    truncated_fields: BTreeSet<String>,
    dropped_history_items: BTreeMap<String, usize>,
) {
    enforce_harness_context_byte_budget_measured(
        context,
        max_wire_bytes,
        truncated_fields,
        dropped_history_items,
        harness_context_wire_bytes,
    );
}

fn enforce_harness_context_byte_budget_measured(
    context: &mut HarnessContext,
    max_bytes: usize,
    mut truncated_fields: BTreeSet<String>,
    mut dropped_history_items: BTreeMap<String, usize>,
    measure_bytes: fn(&HarnessContext) -> usize,
) {
    let original_bytes = measure_bytes(context);
    let mut trimmed_for_total_cap = false;

    loop {
        let current_bytes = measure_bytes(context);
        if current_bytes <= max_bytes {
            break;
        }
        trimmed_for_total_cap = true;
        // Drop the oldest item (tail of rev-ordered history vecs) from the largest history array first.
        let candidates = [
            (
                "recent_tool_results",
                serialized_vec_bytes(&context.recent_tool_results),
            ),
            (
                "recent_foundry_changes",
                serialized_vec_bytes(&context.recent_foundry_changes),
            ),
            (
                "recent_custom_tool_results",
                serialized_vec_bytes(&context.recent_custom_tool_results),
            ),
            (
                "recent_execution_completed",
                serialized_vec_bytes(&context.recent_execution_completed),
            ),
            (
                "recent_execution_failed",
                serialized_vec_bytes(&context.recent_execution_failed),
            ),
            (
                "recent_goal_events",
                serialized_vec_bytes(&context.recent_goal_events),
            ),
        ];
        if let Some((largest_field, largest_size)) = candidates
            .into_iter()
            .filter(|(_, size)| *size > 0)
            .max_by_key(|(_, size)| *size)
            && largest_size > 0
        {
            match largest_field {
                "recent_tool_results" => {
                    context.recent_tool_results.pop();
                }
                "recent_foundry_changes" => {
                    context.recent_foundry_changes.pop();
                }
                "recent_custom_tool_results" => {
                    context.recent_custom_tool_results.pop();
                }
                "recent_execution_completed" => {
                    context.recent_execution_completed.pop();
                }
                "recent_execution_failed" => {
                    context.recent_execution_failed.pop();
                }
                "recent_goal_events" => {
                    context.recent_goal_events.pop();
                }
                _ => {}
            }
            truncated_fields.insert(largest_field.to_string());
            *dropped_history_items
                .entry(largest_field.to_string())
                .or_insert(0) += 1;
            continue;
        }

        // All history arrays are empty; trim remaining large scalar/JSON fields deterministically.
        let mut made_progress = false;
        if let Some(goal) = context.latest_goal_event.take() {
            let goal_len = serde_json::to_string(&goal).map(|s| s.len()).unwrap_or(0);
            if goal_len > 256 {
                let (bounded, _) = bound_harness_json_value(&goal, 256);
                let bounded_len = serde_json::to_string(&bounded)
                    .map(|s| s.len())
                    .unwrap_or(goal_len);
                if bounded_len < goal_len {
                    context.latest_goal_event = Some(bounded);
                }
            }
            truncated_fields.insert("latest_goal_event".to_string());
            made_progress = true;
        } else if let Some(msg) = context.last_user_message.as_ref()
            && msg.len() > 128
        {
            let target = (msg.len() / 2).max(128);
            let (bounded, _) = truncate_utf8_str_bytes(msg, target);
            if bounded.len() < msg.len() {
                context.last_user_message = Some(bounded);
                truncated_fields.insert("last_user_message".to_string());
                made_progress = true;
            }
        } else if let Some(packet) = context.rendered_context_packet.take() {
            let packet_len = serde_json::to_string(&packet).map(|s| s.len()).unwrap_or(0);
            if packet_len > 512 {
                let target = (packet_len / 2).max(256);
                let (bounded, _) = bound_harness_json_value(&packet, target);
                let bounded_len = serde_json::to_string(&bounded)
                    .map(|s| s.len())
                    .unwrap_or(packet_len);
                if bounded_len < packet_len {
                    context.rendered_context_packet = Some(bounded);
                }
            }
            truncated_fields.insert("rendered_context_packet".to_string());
            made_progress = true;
        } else if context.system_prompt.len() > 256 {
            let target = (context.system_prompt.len() / 2).max(256);
            let (bounded, _) = truncate_utf8_str_bytes(&context.system_prompt, target);
            if bounded.len() < context.system_prompt.len() {
                context.system_prompt = bounded;
                truncated_fields.insert("system_prompt".to_string());
                made_progress = true;
            }
        } else if let Some(msg) = context.last_user_message.as_ref()
            && !msg.is_empty()
        {
            let (bounded, _) = truncate_utf8_str_bytes(msg, msg.len() / 2);
            if bounded.len() < msg.len() {
                context.last_user_message = Some(bounded);
                truncated_fields.insert("last_user_message".to_string());
                made_progress = true;
            }
        } else if !context.system_prompt.is_empty() {
            let (bounded, _) =
                truncate_utf8_str_bytes(&context.system_prompt, context.system_prompt.len() / 2);
            if bounded.len() < context.system_prompt.len() {
                context.system_prompt = bounded;
                truncated_fields.insert("system_prompt".to_string());
                made_progress = true;
            }
        }

        if !made_progress {
            break;
        }
    }

    if trimmed_for_total_cap || !truncated_fields.is_empty() || !dropped_history_items.is_empty() {
        let build_full_metadata = |fields: &BTreeSet<String>, dropped: &BTreeMap<String, usize>| {
            json!({
                "truncated": true,
                "max_context_bytes": max_bytes,
                "original_bytes": original_bytes,
                "truncated_fields": fields.iter().cloned().collect::<Vec<_>>(),
                "dropped_history_items": dropped,
            })
        };
        context.truncation_metadata = Some(build_full_metadata(
            &truncated_fields,
            &dropped_history_items,
        ));
        // Ensure adding truncation_metadata itself never pushes measured bytes over the cap.
        let minimal_metadata = json!({"truncated": true});
        let mut metadata_minimized = false;
        let mut metadata_dirty = false;
        while measure_bytes(context) > max_bytes {
            if !context.recent_tool_results.is_empty() {
                context.recent_tool_results.pop();
                truncated_fields.insert("recent_tool_results".to_string());
                *dropped_history_items
                    .entry("recent_tool_results".to_string())
                    .or_insert(0) += 1;
                metadata_dirty = true;
            } else if !context.recent_foundry_changes.is_empty() {
                context.recent_foundry_changes.pop();
                truncated_fields.insert("recent_foundry_changes".to_string());
                *dropped_history_items
                    .entry("recent_foundry_changes".to_string())
                    .or_insert(0) += 1;
                metadata_dirty = true;
            } else if !context.recent_custom_tool_results.is_empty() {
                context.recent_custom_tool_results.pop();
                truncated_fields.insert("recent_custom_tool_results".to_string());
                *dropped_history_items
                    .entry("recent_custom_tool_results".to_string())
                    .or_insert(0) += 1;
                metadata_dirty = true;
            } else if !context.recent_execution_completed.is_empty() {
                context.recent_execution_completed.pop();
                truncated_fields.insert("recent_execution_completed".to_string());
                *dropped_history_items
                    .entry("recent_execution_completed".to_string())
                    .or_insert(0) += 1;
                metadata_dirty = true;
            } else if !context.recent_execution_failed.is_empty() {
                context.recent_execution_failed.pop();
                truncated_fields.insert("recent_execution_failed".to_string());
                *dropped_history_items
                    .entry("recent_execution_failed".to_string())
                    .or_insert(0) += 1;
                metadata_dirty = true;
            } else if !context.recent_goal_events.is_empty() {
                context.recent_goal_events.pop();
                truncated_fields.insert("recent_goal_events".to_string());
                *dropped_history_items
                    .entry("recent_goal_events".to_string())
                    .or_insert(0) += 1;
                metadata_dirty = true;
            } else if context.rendered_context_packet.is_some() {
                context.rendered_context_packet = None;
                truncated_fields.insert("rendered_context_packet".to_string());
                metadata_dirty = true;
            } else if context.latest_goal_event.is_some() {
                context.latest_goal_event = None;
                truncated_fields.insert("latest_goal_event".to_string());
                metadata_dirty = true;
            } else if context.system_prompt.len() > 64 {
                let (bounded, _) = truncate_utf8_str_bytes(
                    &context.system_prompt,
                    context.system_prompt.len() / 2,
                );
                context.system_prompt = bounded;
                truncated_fields.insert("system_prompt".to_string());
                metadata_dirty = true;
            } else if let Some(msg) = context.last_user_message.as_ref()
                && msg.len() > 64
            {
                let (bounded, _) = truncate_utf8_str_bytes(msg, msg.len() / 2);
                context.last_user_message = Some(bounded);
                truncated_fields.insert("last_user_message".to_string());
                metadata_dirty = true;
            } else if context.truncation_metadata.is_some()
                && context.truncation_metadata.as_ref() != Some(&minimal_metadata)
            {
                context.truncation_metadata = Some(minimal_metadata.clone());
                metadata_minimized = true;
            } else if !context.system_prompt.is_empty() {
                let (bounded, _) = truncate_utf8_str_bytes(
                    &context.system_prompt,
                    context.system_prompt.len() / 2,
                );
                context.system_prompt = bounded;
            } else if let Some(msg) = context.last_user_message.as_ref()
                && !msg.is_empty()
            {
                let (bounded, _) = truncate_utf8_str_bytes(msg, msg.len() / 2);
                context.last_user_message = if bounded.is_empty() {
                    None
                } else {
                    Some(bounded)
                };
            } else if context.truncation_metadata.is_some() {
                context.truncation_metadata = None;
                metadata_minimized = true;
            } else {
                break;
            }
        }
        if metadata_dirty && !metadata_minimized && context.truncation_metadata.is_some() {
            context.truncation_metadata = Some(build_full_metadata(
                &truncated_fields,
                &dropped_history_items,
            ));
            if measure_bytes(context) > max_bytes {
                context.truncation_metadata = Some(minimal_metadata);
                if measure_bytes(context) > max_bytes {
                    context.truncation_metadata = None;
                }
            }
        }
    }
}

/// Recursively sorts JSON object keys so semantically identical arguments
/// produce the exact same canonical JSON digest regardless of key insertion order.
pub(crate) fn canonicalize_json_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut sorted = BTreeMap::new();
            for (key, val) in map {
                sorted.insert(key.clone(), canonicalize_json_value(val));
            }
            let mut out = serde_json::Map::new();
            for (key, val) in sorted {
                out.insert(key, val);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json_value).collect()),
        other => other.clone(),
    }
}

pub(crate) fn canonical_json_args_sha256(args: &Value) -> String {
    let canonical = canonicalize_json_value(args);
    let serialized = serde_json::to_string(&canonical).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(serialized.as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) fn normalize_tool_error_signature(message: &str) -> String {
    let collapsed = message
        .trim()
        .to_ascii_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    truncate_utf8_str_bytes(&collapsed, 256).0
}

pub(crate) fn extract_tool_result_error_signature(result: &Value) -> Option<String> {
    let top_is_error = result.get("isError").and_then(Value::as_bool) == Some(true);
    let nested_result = result.get("result");
    let nested_is_error = nested_result
        .and_then(|value| value.get("isError"))
        .and_then(Value::as_bool)
        == Some(true);
    let status_is_error = result
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|status| matches!(status, "failed" | "error" | "denied" | "circuit_broken"));
    if !top_is_error && !nested_is_error && !status_is_error {
        return None;
    }
    let error_text = result
        .get("error")
        .and_then(Value::as_str)
        .or_else(|| result.get("reason").and_then(Value::as_str))
        .or_else(|| result.get("message").and_then(Value::as_str))
        .or_else(|| {
            nested_result
                .and_then(|value| value.get("error"))
                .and_then(Value::as_str)
        })
        .or_else(|| {
            nested_result
                .and_then(|value| value.get("content"))
                .and_then(Value::as_array)
                .and_then(|items| items.first())
                .and_then(|item| item.get("text"))
                .and_then(Value::as_str)
        })
        .or_else(|| {
            result
                .get("content")
                .and_then(Value::as_array)
                .and_then(|items| items.first())
                .and_then(|item| item.get("text"))
                .and_then(Value::as_str)
        })
        .map(str::to_string)
        .unwrap_or_else(|| serde_json::to_string(result).unwrap_or_default());
    Some(normalize_tool_error_signature(&error_text))
}

fn harness_recent_tool_results(
    events: &[SessionEvent],
    execution_jobs: &[execution_queue::ExecutionJob],
    trusted: &impl Fn(&&SessionEvent) -> bool,
    in_window: &impl Fn(&&SessionEvent) -> bool,
    pending_event_seq_start: Option<i64>,
    pending_event_seq_end: Option<i64>,
) -> Vec<Value> {
    let native_connector_tool_calls: HashSet<_> = execution_jobs
        .iter()
        .filter(|job| job.tool_name.eq_ignore_ascii_case("native.connector.call"))
        .map(|job| job.tool_call_id)
        .collect();
    let native_connector_jobs: HashSet<_> = execution_jobs
        .iter()
        .filter(|job| job.tool_name.eq_ignore_ascii_case("native.connector.call"))
        .map(|job| job.id)
        .collect();
    let has_window = pending_event_seq_start.is_some() && pending_event_seq_end.is_some();
    events
        .iter()
        .rev()
        .filter(|event| event.event_type == "tool.result")
        .filter(|event| pending_event_seq_end.is_none_or(|end| event.seq <= end))
        .filter(|event| trusted(event))
        .filter_map(|event| {
            let tool_name = event.payload.get("tool").and_then(Value::as_str);
            let origin = event.payload.get("origin").and_then(Value::as_str);
            let payload_tool_call_id = event
                .payload
                .get("tool_call_id")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value).ok());
            let payload_execution_job_id = event
                .payload
                .get("execution_job_id")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value).ok());
            let tool_call_id = payload_tool_call_id.or(event.actor_id);
            let is_native_connector = tool_name
                .is_some_and(|name| name.eq_ignore_ascii_case("native.connector.call"))
                || event
                    .actor_id
                    .is_some_and(|id| native_connector_tool_calls.contains(&id))
                || payload_tool_call_id.is_some_and(|id| native_connector_tool_calls.contains(&id))
                || payload_execution_job_id.is_some_and(|id| native_connector_jobs.contains(&id));
            let is_internal_complete_task = tool_name
                .is_some_and(|name| name.eq_ignore_ascii_case("complete_task"))
                && origin == Some("session_loop");
            if is_native_connector || is_internal_complete_task {
                return None;
            }
            let raw_content = event.payload.get("content").unwrap_or(&event.payload);
            let mut item = serde_json::Map::new();
            item.insert("event_id".to_string(), json!(event.id));
            item.insert("seq".to_string(), json!(event.seq));
            item.insert("created_at".to_string(), json!(event.created_at));
            if let Some(id) = tool_call_id {
                item.insert("tool_call_id".to_string(), json!(id));
            }
            if let Some(tool) = tool_name {
                item.insert("tool".to_string(), json!(tool));
            }
            if let Some(origin) = origin {
                item.insert("origin".to_string(), json!(origin));
            }
            if let Some(job_id) = event
                .payload
                .get("execution_job_id")
                .filter(|v| !v.is_null())
            {
                item.insert("execution_job_id".to_string(), job_id.clone());
            }
            item.insert(
                "in_pending_window".to_string(),
                json!(!has_window || in_window(&event)),
            );
            item.insert(
                "content".to_string(),
                bound_harness_tool_result_content(
                    raw_content,
                    MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES,
                ),
            );
            Some(Value::Object(item))
        })
        .take(MAX_HARNESS_TOOL_RESULTS)
        .collect()
}

fn harness_recent_foundry_changes(
    events: &[SessionEvent],
    in_window: &impl Fn(&&SessionEvent) -> bool,
    pending_event_seq_start: Option<i64>,
    pending_event_seq_end: Option<i64>,
) -> Vec<Value> {
    let has_window = pending_event_seq_start.is_some() && pending_event_seq_end.is_some();
    events
        .iter()
        .rev()
        .filter(|event| is_foundry_change_wake_event(&event.event_type))
        .filter(|event| pending_event_seq_end.is_none_or(|end| event.seq <= end))
        .map(|event| {
            json!({
                "event_id": event.id,
                "seq": event.seq,
                "event_type": event.event_type,
                "created_at": event.created_at,
                "in_pending_window": !has_window || in_window(&event),
                "payload": bound_harness_tool_result_content(
                    &event.payload,
                    MAX_HARNESS_FOUNDRY_CHANGE_PAYLOAD_BYTES,
                ),
            })
        })
        .take(MAX_HARNESS_FOUNDRY_CHANGES)
        .collect()
}

pub(crate) async fn build_harness_context(
    state: &AppState,
    session_id: Uuid,
    pending_event_seq_start: Option<i64>,
    pending_event_seq_end: Option<i64>,
) -> Result<HarnessContext, AppError> {
    let agent_version = state.agent_version_for_session(session_id).await?;
    let history = state
        .load_harness_events(session_id, pending_event_seq_start, pending_event_seq_end)
        .await?;
    let events = &history.events;
    let execution_jobs = state.execution_queue.list_for_session(session_id).await?;
    let jobs_by_id: HashMap<_, _> = execution_jobs.iter().map(|job| (job.id, job)).collect();
    let completed_jobs: HashSet<_> = events
        .iter()
        .filter_map(|event| {
            let job = jobs_by_id.get(&event.actor_id?)?;
            execution_completion_event_matches_job(event, job).then_some(job.id)
        })
        .collect();
    let hidden_execution_tool_calls: HashSet<_> = execution_jobs
        .iter()
        .filter(|job| !completed_jobs.contains(&job.id))
        .map(|job| job.tool_call_id)
        .collect();
    let trusted = |event: &&SessionEvent| match event.event_type.as_str() {
        "tool.result" => {
            let actor_allowed = event
                .actor_id
                .is_none_or(|id| !hidden_execution_tool_calls.contains(&id));
            let payload_tool_call_allowed = event
                .payload
                .get("tool_call_id")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value).ok())
                .is_none_or(|id| !hidden_execution_tool_calls.contains(&id));
            let payload_job_allowed = match event.payload.get("execution_job_id") {
                None | Some(Value::Null) => true,
                Some(value) => value
                    .as_str()
                    .and_then(|id| Uuid::parse_str(id).ok())
                    .filter(|job_id| completed_jobs.contains(job_id))
                    .and_then(|job_id| jobs_by_id.get(&job_id))
                    .is_some_and(|job| {
                        event.actor_id.is_none_or(|id| id == job.tool_call_id)
                            && event
                                .payload
                                .get("tool_call_id")
                                .is_none_or(|id| *id == json!(job.tool_call_id))
                            && event
                                .payload
                                .get("attempt_count")
                                .is_none_or(|attempt| *attempt == json!(job.attempt_count))
                            && event
                                .payload
                                .get("claim_generation")
                                .is_none_or(|claim_gen| {
                                    claim_gen.as_i64().is_some_and(|generation| {
                                        generation <= job.claim_generation
                                    })
                                })
                    }),
            };
            actor_allowed && payload_tool_call_allowed && payload_job_allowed
        }
        "execution.completed" => event
            .actor_id
            .and_then(|id| jobs_by_id.get(&id))
            .is_some_and(|job| execution_completion_event_matches_job(event, job)),
        "execution.failed" => event
            .actor_id
            .and_then(|id| jobs_by_id.get(&id))
            .is_some_and(|job| execution_failure_event_matches_job(event, job)),
        "execution.outcome_unknown" => event
            .actor_id
            .and_then(|id| jobs_by_id.get(&id))
            .is_some_and(|job| {
                event.actor_type == "worker"
                    && event.session_id == job.session_id
                    && job.status == ExecutionJobStatus::OutcomeUnknown
                    && event.payload["execution_job_id"] == json!(job.id)
                    && event.payload["tool_call_id"] == json!(job.tool_call_id)
                    && event.payload["attempt_count"] == json!(job.attempt_count)
            }),
        _ => true,
    };
    let in_window = |event: &&SessionEvent| {
        pending_event_seq_start
            .zip(pending_event_seq_end)
            .is_some_and(|(start, end)| event.seq >= start && event.seq <= end)
    };
    let rejected_pending = events
        .iter()
        .filter(in_window)
        .filter(|event| !trusted(event))
        .count();
    let pending_events: Vec<_> = events.iter().filter(in_window).filter(trusted).collect();
    let context_events: Vec<&SessionEvent> =
        if pending_event_seq_start.is_some() && pending_event_seq_end.is_some() {
            pending_events.clone()
        } else {
            events.iter().filter(trusted).collect()
        };
    let mut truncated_fields = BTreeSet::new();
    let mut dropped_history_items = BTreeMap::new();
    let policy = state.policy_for_session(session_id).await?;
    let raw_last_user_message = if context_events
        .iter()
        .any(|event| event.event_type == "user.message")
    {
        context_events
            .iter()
            .rev()
            .find(|event| event.event_type == "user.message")
            .and_then(|event| event.payload.get("message"))
            .and_then(Value::as_str)
            .map(str::to_string)
    } else {
        events
            .iter()
            .rev()
            .find(|event| event.event_type == "user.message")
            .and_then(|event| event.payload.get("message"))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let last_user_message = raw_last_user_message.map(|message| {
        let (bounded, was_truncated) =
            truncate_utf8_str_bytes(&message, MAX_HARNESS_LAST_USER_MESSAGE_BYTES);
        if was_truncated {
            truncated_fields.insert("last_user_message".to_string());
        }
        bounded
    });
    let approved_event_result_count = context_events
        .iter()
        .filter(|event| {
            event.event_type == "tool.result"
                && event
                    .payload
                    .get("content")
                    .and_then(|content| content.get("approval"))
                    .and_then(Value::as_str)
                    == Some("approved")
        })
        .count();
    let rejected_event_result_count = context_events
        .iter()
        .filter(|event| {
            event.event_type == "tool.result"
                && event
                    .payload
                    .get("content")
                    .and_then(|content| content.get("approval"))
                    .and_then(Value::as_str)
                    .is_some_and(|decision| matches!(decision, "rejected" | "expired"))
        })
        .count();
    let manual_tool_result_count = context_events
        .iter()
        .filter(|event| {
            event.event_type == "tool.result"
                && event.payload.get("origin").and_then(Value::as_str) == Some("manual")
        })
        .count();
    let mut execution_completed_any_truncated = false;
    let raw_execution_completed_events = context_events
        .iter()
        .filter(|event| event.event_type == "execution.completed")
        .rev()
        .take(MAX_HARNESS_EXECUTION_EVENTS)
        .map(|event| {
            let (payload, truncated) =
                bound_harness_json_value(&event.payload, MAX_HARNESS_EXECUTION_EVENT_PAYLOAD_BYTES);
            if truncated {
                execution_completed_any_truncated = true;
            }
            json!({
                "event_id": event.id,
                "created_at": event.created_at,
                "payload": payload,
            })
        })
        .collect::<Vec<_>>();
    let execution_completed_count = raw_execution_completed_events.len();
    let (execution_completed_events, dropped_exec_completed) = bound_harness_array_total_bytes(
        raw_execution_completed_events,
        MAX_HARNESS_EXECUTION_EVENTS_TOTAL_BYTES,
    );
    if execution_completed_any_truncated || dropped_exec_completed > 0 {
        truncated_fields.insert("recent_execution_completed".to_string());
    }
    if dropped_exec_completed > 0 {
        dropped_history_items.insert(
            "recent_execution_completed".to_string(),
            dropped_exec_completed,
        );
    }

    let mut execution_failed_any_truncated = false;
    let raw_execution_failed_events = context_events
        .iter()
        .filter(|event| event.event_type == "execution.failed")
        .rev()
        .take(MAX_HARNESS_EXECUTION_EVENTS)
        .map(|event| {
            let (payload, truncated) =
                bound_harness_json_value(&event.payload, MAX_HARNESS_EXECUTION_EVENT_PAYLOAD_BYTES);
            if truncated {
                execution_failed_any_truncated = true;
            }
            json!({
                "event_id": event.id,
                "created_at": event.created_at,
                "payload": payload,
            })
        })
        .collect::<Vec<_>>();
    let execution_failed_count = raw_execution_failed_events.len();
    let (execution_failed_events, dropped_exec_failed) = bound_harness_array_total_bytes(
        raw_execution_failed_events,
        MAX_HARNESS_EXECUTION_EVENTS_TOTAL_BYTES,
    );
    if execution_failed_any_truncated || dropped_exec_failed > 0 {
        truncated_fields.insert("recent_execution_failed".to_string());
    }
    if dropped_exec_failed > 0 {
        dropped_history_items.insert("recent_execution_failed".to_string(), dropped_exec_failed);
    }

    let recent_tool_results = harness_recent_tool_results(
        events,
        &execution_jobs,
        &trusted,
        &in_window,
        pending_event_seq_start,
        pending_event_seq_end,
    );
    let mut recent_foundry_changes = harness_recent_foundry_changes(
        events,
        &in_window,
        pending_event_seq_start,
        pending_event_seq_end,
    );

    if crate::readonly_wake::configured(&agent_version) {
        recent_foundry_changes.retain(|event| event["in_pending_window"] == true);
    }
    let mut custom_tool_any_truncated = false;
    let raw_custom_tool_results = context_events
        .iter()
        .filter(|event| event.event_type == "user.custom_tool_result")
        .rev()
        .take(MAX_HARNESS_CUSTOM_TOOL_RESULTS)
        .map(|event| {
            let (payload, truncated) = bound_harness_json_value(
                &event.payload,
                MAX_HARNESS_CUSTOM_TOOL_RESULT_PAYLOAD_BYTES,
            );
            if truncated {
                custom_tool_any_truncated = true;
            }
            json!({
                "event_id": event.id,
                "created_at": event.created_at,
                "payload": payload,
            })
        })
        .collect::<Vec<_>>();
    let custom_tool_result_count = raw_custom_tool_results.len();
    let (recent_custom_tool_results, dropped_custom_tools) = bound_harness_array_total_bytes(
        raw_custom_tool_results,
        MAX_HARNESS_CUSTOM_TOOL_RESULTS_TOTAL_BYTES,
    );
    if custom_tool_any_truncated || dropped_custom_tools > 0 {
        truncated_fields.insert("recent_custom_tool_results".to_string());
    }
    if dropped_custom_tools > 0 {
        dropped_history_items.insert(
            "recent_custom_tool_results".to_string(),
            dropped_custom_tools,
        );
    }

    let mut goal_events_any_truncated = false;
    let raw_goal_events = context_events
        .iter()
        .filter(|event| is_session_goal_event(&event.event_type))
        .rev()
        .take(MAX_HARNESS_GOAL_EVENTS)
        .map(|event| {
            let (payload, truncated) =
                bound_harness_json_value(&event.payload, MAX_HARNESS_GOAL_EVENT_PAYLOAD_BYTES);
            if truncated {
                goal_events_any_truncated = true;
            }
            json!({
                "event_id": event.id,
                "event_type": event.event_type,
                "created_at": event.created_at,
                "payload": payload,
            })
        })
        .collect::<Vec<_>>();
    let (recent_goal_events, dropped_goal_events) =
        bound_harness_array_total_bytes(raw_goal_events, MAX_HARNESS_GOAL_EVENTS_TOTAL_BYTES);
    if goal_events_any_truncated || dropped_goal_events > 0 {
        truncated_fields.insert("recent_goal_events".to_string());
    }
    if dropped_goal_events > 0 {
        dropped_history_items.insert("recent_goal_events".to_string(), dropped_goal_events);
    }

    let latest_goal_event = recent_goal_events.first().cloned().or_else(|| {
        events
            .iter()
            .rev()
            .find(|event| is_session_goal_event(&event.event_type))
            .map(|event| {
                let (payload, truncated) =
                    bound_harness_json_value(&event.payload, MAX_HARNESS_LATEST_GOAL_EVENT_BYTES);
                if truncated {
                    truncated_fields.insert("latest_goal_event".to_string());
                }
                json!({
                    "event_id": event.id,
                    "event_type": event.event_type,
                    "created_at": event.created_at,
                    "payload": payload,
                })
            })
    });
    let refresh_context = pending_events.iter().any(|event| {
        event.event_type == "user.message" || is_foundry_change_wake_event(&event.event_type)
    }) || context_packet_refresh_is_deferred(events);
    let (task_grant_id, context_packet_id, rendered_context_packet, provider_tool_names) =
        build_provider_context_packet(state, session_id, refresh_context).await?;
    let step_output = active_step_output_contract(state, session_id, task_grant_id).await?;
    let session = state.get_session(session_id).await?;
    let effective_mode_id = context_events
        .iter()
        .rev()
        .find(|event| event.event_type == "user.message" && event.payload.get("mode").is_some())
        .and_then(|event| event.payload.get("mode").and_then(Value::as_str))
        .or_else(|| {
            events
                .iter()
                .rev()
                .find(|event| {
                    event.event_type == "user.message" && event.payload.get("mode").is_some()
                })
                .and_then(|event| event.payload.get("mode").and_then(Value::as_str))
        })
        .or(session.mode.as_deref());
    let active_fde_mode_profile = effective_mode_id.and_then(crate::find_fde_mode);
    let readonly_wake = if crate::readonly_wake::configured(&agent_version) {
        Some(crate::readonly_wake::binding(
            state.current_tenant_id(),
            &agent_version,
        )?)
    } else {
        None
    };
    let effective_system_prompt = match active_fde_mode_profile.as_ref() {
        Some(profile) => {
            crate::build_mode_augmented_system_prompt(&agent_version.system_prompt, profile)
        }
        None => agent_version.system_prompt,
    };
    let fde_mode = active_fde_mode_profile
        .as_ref()
        .map(crate::FdeModeRuntimeContext::from);
    let interaction = if agent_version
        .runtime_config
        .get("session_interaction")
        .is_some()
    {
        if session.agent_version_id == Some(agent_version.id) {
            let definition = crate::session_interaction::InteractionContract::from_config(
                &agent_version.runtime_config,
            )?;
            let events = crate::session_interaction_view::worker_interaction_events(
                state,
                session_id,
                pending_event_seq_start,
                pending_event_seq_end,
            )
            .await?;
            Some(
                crate::session_interaction_view::InteractionSnapshot::from_events(
                    definition.as_ref(),
                    session.agent_version_id,
                    events,
                )?,
            )
        } else {
            None
        }
    } else {
        None
    };
    let handoff_result_schema = specialist_handoff_for_session(state, session_id)
        .await?
        .map(|(_, handoff)| handoff.result_schema.unwrap_or_else(|| json!({})));
    let mut context = HarnessContext {
        readonly_wake,
        handoff_result_schema,
        interaction,
        step_output,
        session_id,
        agent_version_id: agent_version.id,
        agent_version: agent_version.version,
        system_prompt: effective_system_prompt,
        fde_mode,
        task_grant_id,
        context_packet_id,
        rendered_context_packet,
        provider_tool_names,
        event_count: history.event_count,
        pending_event_seq_start,
        pending_event_seq_end,
        pending_event_count: history.pending_event_count.saturating_sub(rejected_pending),
        last_user_message,
        latest_goal_event,
        approved_tool_result_count: approved_event_result_count,
        rejected_tool_result_count: rejected_event_result_count,
        manual_tool_result_count,
        execution_completed_count,
        execution_failed_count,
        custom_tool_result_count,
        recent_native_connector_outcomes: native_connector_readbacks(
            state,
            &context_events,
            &jobs_by_id,
            task_grant_id,
        )
        .await?,
        recent_tool_results,
        recent_foundry_changes,
        recent_custom_tool_results,
        recent_execution_completed: execution_completed_events,
        recent_execution_failed: execution_failed_events,
        recent_goal_events,
        truncation_metadata: None,
        max_output_tokens: Some(policy.defaults.max_output_tokens),
        max_context_bytes: Some(policy.defaults.max_context_bytes),
    };
    enforce_harness_wire_byte_budget(
        &mut context,
        policy.defaults.max_context_bytes,
        truncated_fields,
        dropped_history_items,
    );
    let final_wire_bytes = serde_json::to_vec(&context)?.len().saturating_add(
        crate::provider::render_harness_system_prompt(&context.system_prompt).len(),
    );
    if final_wire_bytes > policy.defaults.max_context_bytes {
        return Err(AppError::bad_request(
            "required harness context exceeds the configured byte budget",
        ));
    }
    Ok(context)
}

pub(crate) async fn build_provider_context_packet(
    state: &AppState,
    session_id: Uuid,
    refresh_requested: bool,
) -> Result<(Option<Uuid>, Option<Uuid>, Option<Value>, Vec<String>), AppError> {
    let active_task_grant = active_task_grant_for_session(state, session_id).await?;
    let task_grant_id = active_task_grant.as_ref().map(|(_, grant)| grant.id);
    let mut context_task_grant = active_task_grant.as_ref().map(|(_, grant)| grant.clone());
    let agent_version = state.agent_version_for_session(session_id).await?;
    let agent = state.get_agent(agent_version.agent_id).await?;
    let policy = state.policy_for_session(session_id).await?;
    let oag = policy.effective_oag_policy();
    let lane = crate::oag_policy::execution_lane_for_agent(&agent, Some(&agent_version))?;
    if context_task_grant.is_none()
        && lane == crate::policy::ExecutionLane::Oag
        && oag.mode != crate::policy::OagMode::Off
        && oag.require_task_grant_in_oag
    {
        crate::oag_policy::record_oag_session_loop_grant_violation(
            state, &policy, session_id, &agent,
        )
        .await?;
    }
    let mut provider_tool_names = provider_tool_names_for_session_policy(
        context_task_grant.as_ref(),
        &agent,
        &agent_version,
        &policy,
    );
    let mut packet = if let Some((_, grant)) = active_task_grant.as_ref() {
        if let Some(context_packet_id) = grant.context_packet_id {
            Some(state.get_context_packet(context_packet_id).await?)
        } else {
            None
        }
    } else {
        None
    };
    if packet.is_none() {
        packet = state
            .list_context_packets(session_id)
            .await?
            .into_iter()
            .max_by_key(|packet| packet.version);
    }
    let refresh_events = if refresh_requested {
        state.list_events(session_id).await?
    } else {
        Vec::new()
    };
    let mut refresh_blockers = Vec::new();
    if refresh_requested {
        if let Some((_, grant)) = active_task_grant.as_ref()
            && state
                .list_workflow_step_runs(grant.workflow_run_id)
                .await?
                .iter()
                .any(|step| step.session_id == Some(session_id) && step.status == "running")
        {
            refresh_blockers.push("workflow_step_running");
        }
        if state
            .list_approvals()
            .await?
            .iter()
            .any(|approval| approval.session_id == session_id && approval.status == "pending")
        {
            refresh_blockers.push("approval_pending");
        }
        if state
            .list_tool_calls(Some(session_id))
            .await?
            .iter()
            .any(|call| {
                matches!(
                    call.status.as_str(),
                    "running" | "waiting_approval" | "outcome_unknown"
                )
            })
        {
            refresh_blockers.push("tool_call_unresolved");
        }
    }
    let refresh_allowed =
        refresh_requested && active_task_grant.is_some() && refresh_blockers.is_empty();
    if refresh_requested
        && active_task_grant.is_some()
        && !refresh_allowed
        && !context_packet_refresh_is_deferred(&refresh_events)
    {
        state
            .append_event(
                "system",
                task_grant_id,
                session_id,
                CONTEXT_PACKET_REFRESH_DEFERRED_EVENT,
                json!({
                    "status": "deferred",
                    "task_grant_id": task_grant_id,
                    "blockers": refresh_blockers,
                }),
            )
            .await?;
    }
    if refresh_allowed {
        packet = None;
    }
    if packet.is_none() && active_task_grant.is_some() && (!refresh_requested || refresh_allowed) {
        let generated_packet = generate_and_persist_context_packet(state, session_id).await?;
        if let Some((_, grant)) = active_task_grant.as_ref() {
            let grant = state
                .update_task_grant_context_packet(grant.id, generated_packet.id)
                .await?;
            record_task_grant_checked(state, &grant, session_id, "session_loop.context_packet")
                .await?;
            context_task_grant = Some(grant);
            provider_tool_names = provider_tool_names_for_session_policy(
                context_task_grant.as_ref(),
                &agent,
                &agent_version,
                &policy,
            );
        }
        if refresh_requested {
            state
                .append_event(
                    "system",
                    task_grant_id,
                    session_id,
                    CONTEXT_PACKET_REFRESH_COMPLETED_EVENT,
                    json!({
                        "status": "completed",
                        "task_grant_id": task_grant_id,
                        "context_packet_id": generated_packet.id,
                    }),
                )
                .await?;
        }
        packet = Some(generated_packet);
    }
    let Some(packet) = packet else {
        return Ok((task_grant_id, None, None, provider_tool_names));
    };
    let context_packet_id = packet.id;
    let mut rendered = render_execution_context_for_packet(
        state,
        &packet,
        RenderContextPacketRequest {
            max_prompt_tokens: Some(1_500),
            max_objects: Some(5),
            max_summary_chars: Some(280),
            max_policy_reminders: Some(3),
            allow_full_content: Some(false),
            allow_on_demand_fetch: Some(true),
        },
    )
    .await?;
    if let Some(grant) = context_task_grant.as_ref() {
        rendered
            .available_tools
            .retain(|tool| task_grant_allows_tool(grant, tool));
        if !rendered
            .available_tools
            .iter()
            .any(|tool| tool == "semantic_object.fetch")
        {
            rendered.fetchable_object_ids.clear();
        }
    }
    let rendered = serde_json::to_value(rendered).map_err(|error| {
        AppError::bad_request(format!(
            "failed to serialize rendered context packet: {error}"
        ))
    })?;
    Ok((
        task_grant_id,
        Some(context_packet_id),
        Some(rendered),
        provider_tool_names,
    ))
}

pub(crate) fn provider_tool_names_for_session_policy(
    grant: Option<&TaskGrant>,
    agent: &Agent,
    agent_version: &AgentVersion,
    policy: &PolicyConfig,
) -> Vec<String> {
    let mut names = provider_tool_names_for_grant_and_agent_version(grant, agent_version);
    if names.is_empty() {
        return names;
    }
    let oag = policy.effective_oag_policy();
    if oag.mode != crate::policy::OagMode::Strict {
        return names;
    }
    let lane = crate::oag_policy::execution_lane_for_agent(agent, Some(agent_version))
        .unwrap_or(crate::policy::ExecutionLane::Oag);
    match lane {
        crate::policy::ExecutionLane::CodingSandbox => {
            if !oag.allow_coding_sandbox_lane {
                names.retain(|tool| tool == "complete_task");
            }
        }
        crate::policy::ExecutionLane::Oag => {
            if grant.is_none() && oag.require_task_grant_in_oag {
                names.retain(|tool| tool == "complete_task");
            } else {
                names.retain(|tool| tool == "complete_task" || oag.allows_builtin_tool(tool));
            }
        }
    }
    names
}

pub(crate) fn provider_tool_names_for_grant_and_agent_version(
    grant: Option<&TaskGrant>,
    agent_version: &AgentVersion,
) -> Vec<String> {
    if crate::readonly_wake::configured(agent_version) {
        return Vec::new();
    }
    let names = default_provider_tool_names();
    let agent_allowed = agent_version
        .tools
        .iter()
        .chain(agent_version.tool_names.iter())
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let names = names
        .into_iter()
        .filter(|tool| agent_allowed.contains(tool.as_str()))
        .collect::<Vec<_>>();
    let mut names: Vec<String> = if let Some(grant) = grant {
        names
            .into_iter()
            .filter(|tool| task_grant_allows_tool(grant, tool))
            .collect()
    } else {
        names
            .into_iter()
            .filter(|tool| tool != "mcp.call")
            .collect()
    };
    if !names.iter().any(|tool| tool == "complete_task") {
        names.push("complete_task".to_string());
    }
    names
}

async fn active_step_output_contract(
    state: &AppState,
    session_id: Uuid,
    grant_id: Option<Uuid>,
) -> Result<Option<crate::provider::StepOutputContract>, AppError> {
    let Some(grant_id) = grant_id else {
        return Ok(None);
    };
    let steps = state
        .list_active_workflow_steps_for_session(session_id)
        .await?;
    let candidates: Vec<_> = steps
        .iter()
        .filter(|step| step.task_grant_id == Some(grant_id))
        .collect();
    let running = candidates.iter().any(|step| step.status == "running");
    let mut active = candidates
        .into_iter()
        .filter(|step| !running || step.status == "running");
    let Some(step) = active.next() else {
        return Ok(None);
    };
    if let Some(other) = active.next() {
        if [step, other]
            .into_iter()
            .chain(active)
            .any(|s| s.input_payload["graph_step"].get("output_schema").is_some())
        {
            return Err(AppError::conflict(
                "cannot bind a typed output to multiple active steps",
            ));
        }
        return Ok(None);
    }
    Ok(crate::workflow_output::step_output_schema(state, step)
        .await?
        .map(|schema| crate::provider::StepOutputContract {
            step_id: step.id,
            schema,
        }))
}

#[derive(Debug)]
pub(crate) struct ProviderCompletion<'a> {
    status: &'a str,
    summary: &'a str,
    output: Option<&'a Value>,
}

pub(crate) fn provider_completion_request(
    tool_calls: &[ProviderToolCall],
) -> Result<Option<ProviderCompletion<'_>>, AppError> {
    let Some(call) = tool_calls
        .iter()
        .find(|call| call.tool_name == "complete_task")
    else {
        return Ok(None);
    };
    if tool_calls.len() != 1 {
        return Err(AppError::bad_request(
            "complete_task must be the only provider tool call",
        ));
    }
    let status = call
        .args
        .get("status")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    if !matches!(status, "completed" | "blocked") {
        return Err(AppError::bad_request(
            "complete_task status must be completed or blocked",
        ));
    }
    let summary = call
        .args
        .get("summary")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    if summary.is_empty() {
        return Err(AppError::bad_request(
            "complete_task summary must not be empty",
        ));
    }
    Ok(Some(ProviderCompletion {
        status,
        summary,
        output: call.args.get("output"),
    }))
}

#[cfg(test)]
pub(crate) async fn apply_provider_completion(
    state: &AppState,
    session_id: Uuid,
    task_grant_id: Option<Uuid>,
    status: &str,
    summary: &str,
) -> Result<Session, AppError> {
    apply_provider_completion_with_step(
        state,
        session_id,
        task_grant_id,
        status,
        summary,
        None,
        None,
        None,
    )
    .await
}

pub(crate) async fn apply_provider_completion_with_step(
    state: &AppState,
    session_id: Uuid,
    task_grant_id: Option<Uuid>,
    status: &str,
    summary: &str,
    step_output: Option<(&crate::provider::StepOutputContract, Uuid, Option<&Value>)>,
    interaction_revision: Option<i64>,
    handoff_output: Option<(Uuid, Uuid, &Value)>,
) -> Result<Session, AppError> {
    let mut args = json!({"status": status, "summary": summary});
    if let Some((handoff_id, job_id, result)) = handoff_output {
        args["agent_handoff_id"] = json!(handoff_id);
        args["handoff_session_loop_job_id"] = json!(job_id);
        args["handoff_result"] = result.clone();
    }
    if let Some(revision) = interaction_revision {
        args["interaction_revision"] = json!(revision);
    }
    if let Some((contract, job_id, output)) = step_output {
        if status == "completed" {
            args["output"] = output
                .cloned()
                .ok_or_else(|| AppError::bad_request("typed step completion requires output"))?;
        }
        args["workflow_step_run_id"] = json!(contract.step_id);
        args["session_loop_job_id"] = json!(job_id);
    }
    let session_status = if status == "completed" {
        if workflow_step_keeps_session_open(state, session_id, task_grant_id).await? {
            SessionStatus::Idle
        } else {
            SessionStatus::Terminated
        }
    } else {
        SessionStatus::RequiresAction
    };
    let thread = ensure_primary_session_thread(state, session_id).await?;
    let thread_status = managed_thread_status_for_session(&session_status);
    let now = Utc::now();
    let tool_call = ToolCall {
        id: Uuid::new_v4(),
        session_id,
        event_id: Some(Uuid::new_v4()),
        tool_name: "complete_task".to_string(),
        args: args.clone(),
        task_grant_id,
        normalized_args_hash: None,
        target_binding: empty_json_object(),
        status: "completed".to_string(),
        risk_level: "low".to_string(),
        policy_decision: json!({
            "decision": "allowed",
            "reason": "terminal provider control tool",
        }),
        result: Some(args.clone()),
        error: None,
        started_at: Some(now),
        completed_at: Some(now),
        created_at: now,
    };
    let committed = state
        .commit_provider_completion(
            tool_call,
            thread.id,
            session_status,
            thread_status,
            status,
            summary,
        )
        .await;
    let (_, session, events) = match committed {
        Ok(committed) => committed,
        Err(error) if error.status == axum::http::StatusCode::CONFLICT => {
            return set_managed_session_status(
                state,
                session_id,
                SessionStatus::RequiresAction,
                &error.message,
            )
            .await;
        }
        Err(error) => return Err(error),
    };
    state.emit_committed_session_events(&events).await;
    if handoff_output.is_none()
        && matches!(
            session.status,
            SessionStatus::Terminated | SessionStatus::Failed
        )
    {
        cleanup_remote_computer_session_runtimes(state, session.id, summary).await?;
    }
    Ok(session)
}

#[derive(Debug)]
pub(crate) struct ProviderTurn {
    response: ProviderResponse,
    requested_output: Option<crate::provider::StepOutputContract>,
    interaction_revision: Option<i64>,
}

#[cfg(test)]
pub(crate) async fn run_provider_harness(
    state: &AppState,
    session_id: Uuid,
    provider: &dyn ProviderClient,
    provider_label: &str,
    pending_event_seq_start: Option<i64>,
    pending_event_seq_end: Option<i64>,
    remaining_output_tokens: Option<u32>,
) -> Result<ProviderTurn, AppError> {
    run_provider_harness_with_pricing(
        state,
        session_id,
        provider,
        provider_label,
        pending_event_seq_start,
        pending_event_seq_end,
        remaining_output_tokens,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_provider_harness_with_pricing(
    state: &AppState,
    session_id: Uuid,
    provider: &dyn ProviderClient,
    provider_label: &str,
    pending_event_seq_start: Option<i64>,
    pending_event_seq_end: Option<i64>,
    remaining_output_tokens: Option<u32>,
    pricing: Option<ProviderPricing>,
) -> Result<ProviderTurn, AppError> {
    let mut context = build_harness_context(
        state,
        session_id,
        pending_event_seq_start,
        pending_event_seq_end,
    )
    .await?;
    if let Some(remaining) = remaining_output_tokens {
        context.max_output_tokens = Some(
            context
                .max_output_tokens
                .map_or(remaining, |limit| limit.min(remaining)),
        );
    }

    let span_id = Uuid::new_v4();
    let (budget_scope, budget_workflow_id, session_model_hint) =
        crate::budget_ledger_runtime::resolve_session_budget_scope(state, session_id).await?;
    let budget_model = session_model_hint
        .or_else(|| provider.model().map(str::to_string))
        .unwrap_or_else(|| provider.name().to_string());
    let actor_kind = match state.get_session(session_id).await {
        Ok(session) => state
            .get_agent(session.agent_id)
            .await
            .ok()
            .map(|agent| agent.kind),
        Err(_) => None,
    };

    let serialized_context_bytes = serde_json::to_string(&context)
        .map(|s| s.len())
        .unwrap_or(0)
        .saturating_add(context.system_prompt.len());
    let est_input_tokens = ((serialized_context_bytes / 4) as i64).max(1);
    let mut est_max_output_tokens = context
        .max_output_tokens
        .map(i64::from)
        .unwrap_or(i64::from(crate::policy::DEFAULT_POLICY_MAX_OUTPUT_TOKENS))
        .max(0);

    let tenant_id = state.current_tenant_id();
    let headroom = match state
        .inspect_budget_gate_and_headroom(tenant_id, &budget_scope, provider_label, &budget_model)
        .await
    {
        Ok(headroom) => headroom,
        Err(budget_error) => {
            crate::budget_ledger_runtime::record_budget_denial_audit(
                state,
                Some(session_id),
                "agent",
                &budget_error,
                provider_label,
                &budget_model,
            )
            .await;
            return Err(budget_error.into_app_error());
        }
    };
    if let Some(Some(rem_tokens)) = headroom.get("remaining_tokens") {
        let avail_output = (*rem_tokens - est_input_tokens).max(0);
        if est_max_output_tokens > 0 && avail_output == 0 {
            let budget_error = crate::types::budget_ledger::BudgetLedgerError::budget_exceeded(
                "effective",
                "token headroom exhausted before output generation".to_string(),
            );
            crate::budget_ledger_runtime::record_budget_denial_audit(
                state,
                Some(session_id),
                "agent",
                &budget_error,
                provider_label,
                &budget_model,
            )
            .await;
            return Err(budget_error.into_app_error());
        }
        if avail_output < est_max_output_tokens {
            est_max_output_tokens = avail_output;
            let clamped = u32::try_from(avail_output).unwrap_or(u32::MAX);
            context.max_output_tokens = Some(
                context
                    .max_output_tokens
                    .map_or(clamped, |limit| limit.min(clamped)),
            );
        }
    }
    let est_cost_microusd = match pricing {
        Some(price) => {
            let mut cost = provider_cost_usd_micros(
                price,
                Some(&crate::provider::ProviderTokenUsage {
                    prompt_tokens: est_input_tokens,
                    completion_tokens: est_max_output_tokens,
                    total_tokens: est_input_tokens.saturating_add(est_max_output_tokens),
                }),
            )
            .unwrap_or(0);
            if let Some(Some(rem_cost)) = headroom.get("remaining_cost_microusd")
                && cost > *rem_cost
                && est_max_output_tokens > 0
            {
                let input_only_cost = provider_cost_usd_micros(
                    price,
                    Some(&crate::provider::ProviderTokenUsage {
                        prompt_tokens: est_input_tokens,
                        completion_tokens: 0,
                        total_tokens: est_input_tokens,
                    }),
                )
                .unwrap_or(0);
                if input_only_cost <= *rem_cost
                    && let Some(comp_cents_per_1k) = price.per_1k_completion_tokens_cents
                    && comp_cents_per_1k > 0.0
                {
                    let avail_micros = (*rem_cost - input_only_cost) as f64;
                    let affordable_output =
                        ((avail_micros / (comp_cents_per_1k * 10.0)).floor() as i64).max(0);
                    if affordable_output == 0 {
                        let budget_error =
                            crate::types::budget_ledger::BudgetLedgerError::budget_exceeded(
                                "effective",
                                "cost headroom exhausted before output generation".to_string(),
                            );
                        crate::budget_ledger_runtime::record_budget_denial_audit(
                            state,
                            Some(session_id),
                            "agent",
                            &budget_error,
                            provider_label,
                            &budget_model,
                        )
                        .await;
                        return Err(budget_error.into_app_error());
                    }
                    est_max_output_tokens = est_max_output_tokens.min(affordable_output);
                    let clamped = u32::try_from(est_max_output_tokens).unwrap_or(u32::MAX);
                    context.max_output_tokens = Some(
                        context
                            .max_output_tokens
                            .map_or(clamped, |limit| limit.min(clamped)),
                    );
                    cost = provider_cost_usd_micros(
                        price,
                        Some(&crate::provider::ProviderTokenUsage {
                            prompt_tokens: est_input_tokens,
                            completion_tokens: est_max_output_tokens,
                            total_tokens: est_input_tokens.saturating_add(est_max_output_tokens),
                        }),
                    )
                    .unwrap_or(cost);
                }
            }
            cost
        }
        None => 0,
    };
    if let Ok(clamped) = u32::try_from(est_max_output_tokens) {
        context.max_output_tokens = Some(
            context
                .max_output_tokens
                .map_or(clamped, |limit| limit.min(clamped)),
        );
    }

    let mut budget_reservation =
        match crate::budget_ledger_runtime::InternalBudgetReservation::reserve(
            state,
            format!("agents:session:{session_id}:span:{span_id}"),
            budget_scope,
            provider_label.to_string(),
            budget_model.clone(),
            actor_kind,
            budget_workflow_id,
            context.step_output.as_ref().map(|s| s.step_id.to_string()),
            Some("session_loop.provider".to_string()),
            est_input_tokens,
            est_max_output_tokens,
            est_cost_microusd,
        )
        .await
        {
            Ok(res) => res,
            Err(budget_error) => {
                crate::budget_ledger_runtime::record_budget_denial_audit(
                    state,
                    Some(session_id),
                    "agent",
                    &budget_error,
                    provider_label,
                    &budget_model,
                )
                .await;
                return Err(budget_error.into_app_error());
            }
        };
    let budget_reservation_id = budget_reservation.reservation_id;

    if let Err(err) = state
        .append_event(
            "agent",
            Some(span_id),
            session_id,
            "span.model_request_start",
            json!({
                "span_id": span_id,
                "provider": provider_label,
                "client": provider.name(),
                "budget_reservation_id": budget_reservation_id,
                "context": context
            }),
        )
        .await
    {
        let _ = budget_reservation
            .settle_error(state, true, Some("pre_dispatch_event_error".to_string()))
            .await;
        return Err(err);
    }
    if let Err(err) = state
        .append_event(
            "agent",
            Some(span_id),
            session_id,
            "llm.request",
            json!({
                "span_id": span_id,
                "provider": provider_label,
                "client": provider.name(),
                "model": provider.model(),
                "budget_reservation_id": budget_reservation_id,
                "context": context
            }),
        )
        .await
    {
        let _ = budget_reservation
            .settle_error(state, true, Some("pre_dispatch_event_error".to_string()))
            .await;
        return Err(err);
    }
    let interaction_revision = context.interaction.as_ref().map(|i| i.revision);
    let requested_output = context.step_output.clone();

    if let Err(dispatch_error) = budget_reservation.mark_dispatched(state).await {
        let _ = budget_reservation
            .settle_error(state, true, Some(dispatch_error.code.to_string()))
            .await;
        crate::budget_ledger_runtime::record_budget_denial_audit(
            state,
            Some(session_id),
            "agent",
            &dispatch_error,
            provider_label,
            &budget_model,
        )
        .await;
        return Err(dispatch_error.into_app_error());
    }

    let readonly = context.readonly_wake.is_some();
    let response = match async {
        if readonly {
            Box::pin(crate::readonly_wake::validate_context(
                state, &context, provider,
            ))
            .await?;
            return provider.complete_readonly_wake(state, context).await;
        }
        provider.complete(context).await
    }
    .await
    {
        Ok(response) => response,
        Err(error) => {
            let unbilled = (readonly && crate::readonly_wake::is_paused(&error))
                || crate::budget_ledger_runtime::provider_error_is_confirmed_unbilled(&error);
            let _ = budget_reservation
                .settle_error(state, unbilled, Some(error.status.as_u16().to_string()))
                .await;
            let error_message = error.message.clone();
            state
                .append_event(
                    "agent",
                    Some(span_id),
                    session_id,
                    "llm.error",
                    json!({
                        "span_id": span_id,
                        "provider": provider_label,
                        "client": provider.name(),
                        "budget_reservation_id": budget_reservation_id,
                        "status": "failed",
                        "error": error_message.clone(),
                    }),
                )
                .await?;
            state
                .append_event(
                    "agent",
                    Some(span_id),
                    session_id,
                    "span.model_request_end",
                    json!({
                        "span_id": span_id,
                        "provider": provider_label,
                        "client": provider.name(),
                        "budget_reservation_id": budget_reservation_id,
                        "status": "failed",
                    }),
                )
                .await?;
            state
                .append_audit_log(new_audit_log(
                    Some(session_id),
                    "agent",
                    Some(span_id),
                    "provider.request_failed",
                    "provider_request",
                    Some(span_id),
                    json!({
                        "provider": provider_label,
                        "client": provider.name(),
                        "budget_reservation_id": budget_reservation_id,
                        "status": "failed",
                        "error": error_message,
                    }),
                ))
                .await?;
            return Err(error);
        }
    };

    let budget_ledger_entry_id = {
        let (actual_in, actual_out) = response
            .usage
            .as_ref()
            .map(|u| (u.prompt_tokens.max(0), u.completion_tokens.max(0)))
            .unwrap_or((0, 0));
        let actual_cost = match pricing
            .map(|price| provider_cost_usd_micros(price, response.usage.as_ref()))
            .transpose()
        {
            Ok(cost) => cost.unwrap_or(0),
            Err(err) => {
                let _ = budget_reservation
                    .settle_error(
                        state,
                        false,
                        Some("post_response_pricing_error".to_string()),
                    )
                    .await;
                return Err(err);
            }
        };
        if response.usage.is_none() || (actual_in == 0 && actual_out == 0 && actual_cost == 0) {
            // Provider returned no measured usage telemetry: retain hold conservatively as held_unknown.
            let _ = budget_reservation
                .settle_error(state, false, Some("missing_provider_usage".to_string()))
                .await;
            None
        } else {
            budget_reservation
                .settle_succeeded(state, actual_in, actual_out, actual_cost, None)
                .await
                .map_err(BudgetLedgerError::into_app_error)?
        }
    };

    state
        .append_event(
            "agent",
            Some(span_id),
            session_id,
            "llm.response",
            json!({
                "span_id": span_id,
                "provider": provider_label,
                "client": provider.name(),
                "model": provider.model(),
                "budget_reservation_id": budget_reservation_id,
                "budget_ledger_entry_id": budget_ledger_entry_id,
                "plan": &response.plan,
                "tool_calls": &response.tool_calls,
                "final_message": &response.final_message,
                "usage": &response.usage
            }),
        )
        .await?;
    state
        .append_event(
            "agent",
            Some(span_id),
            session_id,
            "span.model_request_end",
            json!({
                "span_id": span_id,
                "provider": provider_label,
                "client": provider.name(),
                "budget_reservation_id": budget_reservation_id,
                "budget_ledger_entry_id": budget_ledger_entry_id,
                "status": "completed",
                "tool_call_count": response.tool_calls.len(),
                "final_message_present": response.final_message.is_some(),
                "usage": response.usage
            }),
        )
        .await?;
    Ok(ProviderTurn {
        response,
        requested_output,
        interaction_revision,
    })
}

pub(crate) struct SessionProvider {
    label: String,
    client: Box<dyn ProviderClient>,
    stored: Option<ProviderRecord>,
}

const ENVIRONMENT_FALLBACK_PROVIDER: &str = "environment-fallback";
const MOCK_PROVIDER_CLIENT: &str = "mock-openai-compatible";

pub(crate) async fn provider_client_for_session(
    state: &AppState,
    session_id: Uuid,
) -> Result<SessionProvider, AppError> {
    let agent_version = state.agent_version_for_session(session_id).await?;
    let policy = state.policy_for_session(session_id).await?;
    let provider = state.provider_by_name(&agent_version.provider).await?;
    let read_only = crate::readonly_wake::configured(&agent_version);
    if read_only && !crate::readonly_wake::approved_provider(provider.as_ref()) {
        return Err(AppError::forbidden(
            "read-only wake requires the approved stored provider",
        ));
    }
    if let Some(provider) = provider {
        if provider.status != "active" {
            return Err(AppError::forbidden(format!(
                "provider {} is not active",
                provider.name
            )));
        }
        enforce_provider_budget_for_model(state, &provider, Some(&agent_version.model)).await?;
        let provider_type = provider.provider_type.trim().to_ascii_lowercase();
        if matches!(provider_type.as_str(), "mock" | "mock_openai_compatible") {
            if provider_runtime_production_mode() {
                return Err(AppError::forbidden(format!(
                    "provider {} uses mock runtime in production mode",
                    provider.name
                )));
            }
            return Ok(SessionProvider {
                label: provider.name.clone(),
                client: Box::new(MockProviderClient),
                stored: Some(provider),
            });
        }
        if matches!(
            provider_type.as_str(),
            "openai_compatible" | "openai-compatible"
        ) {
            let base_url = provider.base_url.clone().ok_or_else(|| {
                AppError::bad_request("stored openai-compatible provider requires base_url")
            })?;
            let model = agent_version
                .model
                .trim()
                .is_empty()
                .then(|| provider.default_model.clone())
                .flatten()
                .unwrap_or(agent_version.model);
            let api_key = stored_provider_api_key(&provider).await?;
            let max_output_tokens = provider
                .config
                .get("max_output_tokens")
                .or_else(|| provider.config.get("max_tokens"))
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
                .filter(|v| *v > 0)
                .map(|v| v.min(policy.defaults.max_output_tokens))
                .unwrap_or(policy.defaults.max_output_tokens);
            let client = if read_only {
                // The shared ordinary provider may follow redirects. A wake has exactly
                // one authorized destination and one reservation per HTTP attempt.
                let http = reqwest::Client::builder()
                    .no_proxy()
                    .https_only(true)
                    .http1_only()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .timeout(Duration::from_secs(60))
                    .build()?;
                OpenAiCompatibleProviderClient::from_parts_with_client(
                    base_url, api_key, model, http,
                )?
            } else {
                OpenAiCompatibleProviderClient::from_parts(base_url, api_key, model)?
            }
            .with_budget_limits(max_output_tokens, policy.defaults.max_context_bytes);
            return Ok(SessionProvider {
                label: provider.name.clone(),
                client: Box::new(client),
                stored: Some(provider),
            });
        }
        return Err(AppError::bad_request(format!(
            "provider type {} is not supported",
            provider.provider_type
        )));
    }
    if provider_runtime_production_mode() {
        return Err(AppError::forbidden(format!(
            "production provider runtime requires stored active provider {}",
            agent_version.provider
        )));
    }
    enforce_env_fallback_provider_budget(state, ENVIRONMENT_FALLBACK_PROVIDER).await?;
    let client = provider_client_from_env_with_budget(&policy.defaults).await?;
    Ok(SessionProvider {
        label: ENVIRONMENT_FALLBACK_PROVIDER.to_string(),
        client,
        stored: None,
    })
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ProviderPricing {
    pub(crate) per_request_cents: f64,
    pub(crate) per_1k_prompt_tokens_cents: Option<f64>,
    pub(crate) per_1k_completion_tokens_cents: Option<f64>,
}

const CONSERVATIVE_FALLBACK_PROMPT_CENTS_PER_1K: f64 = 0.1;
const CONSERVATIVE_FALLBACK_COMPLETION_CENTS_PER_1K: f64 = 0.3;

fn complete_explicit_pricing(rates: ProviderPricing) -> Option<ProviderPricing> {
    match (
        rates.per_1k_prompt_tokens_cents,
        rates.per_1k_completion_tokens_cents,
    ) {
        // Pure per-request pricing remains valid; once either token rate is
        // supplied, both prompt and completion rates are required.
        (Some(_), None) | (None, Some(_)) => None,
        (None, None) => (rates.per_request_cents > 0.0).then_some(rates),
        (Some(prompt), Some(completion)) => {
            (rates.per_request_cents > 0.0 || prompt > 0.0 || completion > 0.0).then_some(rates)
        }
    }
}

fn fill_conservative_fallback_dimensions(mut rates: ProviderPricing) -> ProviderPricing {
    let fallback = conservative_fallback_pricing();
    rates.per_1k_prompt_tokens_cents = rates
        .per_1k_prompt_tokens_cents
        .filter(|rate| *rate > 0.0)
        .or(fallback.per_1k_prompt_tokens_cents);
    rates.per_1k_completion_tokens_cents = rates
        .per_1k_completion_tokens_cents
        .filter(|rate| *rate > 0.0)
        .or(fallback.per_1k_completion_tokens_cents);
    rates
}

pub(crate) fn parse_env_non_negative_i64(var_name: &str) -> Result<Option<i64>, AppError> {
    let raw = match std::env::var(var_name) {
        Ok(raw) => raw,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(AppError::bad_request(format!(
                "{var_name} must be valid UTF-8"
            )));
        }
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.starts_with('-') {
        return Err(AppError::bad_request(format!(
            "{var_name} must be a non-negative integer"
        )));
    }
    let number = trimmed
        .parse::<i64>()
        .map_err(|_| AppError::bad_request(format!("{var_name} must be a non-negative integer")))?;
    if number < 0 {
        return Err(AppError::bad_request(format!(
            "{var_name} must be a non-negative integer"
        )));
    }
    Ok(Some(number))
}

pub(crate) fn parse_env_pricing_number(var_name: &str) -> Result<Option<f64>, AppError> {
    let raw = match std::env::var(var_name) {
        Ok(raw) => raw,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(AppError::bad_request(format!(
                "{var_name} must be valid UTF-8"
            )));
        }
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.starts_with('-') {
        return Err(AppError::bad_request(format!(
            "{var_name} must be a non-negative finite number"
        )));
    }
    let number = trimmed.parse::<f64>().map_err(|_| {
        AppError::bad_request(format!("{var_name} must be a non-negative finite number"))
    })?;
    if !number.is_finite() || number.is_sign_negative() || number < 0.0 {
        return Err(AppError::bad_request(format!(
            "{var_name} must be a non-negative finite number"
        )));
    }
    let scaled_micros = number * USD_MICROS_PER_CENT;
    if number >= i64::MAX as f64
        || !scaled_micros.is_finite()
        || scaled_micros >= i64::MAX as f64
        || scaled_micros.ceil() >= i64::MAX as f64
    {
        return Err(AppError::bad_request(format!(
            "{var_name} exceeds maximum supported cost precision"
        )));
    }
    Ok(Some(number))
}

fn env_fallback_rates() -> Result<ProviderPricing, AppError> {
    Ok(ProviderPricing {
        per_request_cents: parse_env_pricing_number("MDN_AGENTS_PROVIDER_PER_REQUEST_CENTS")?
            .unwrap_or(0.0),
        per_1k_prompt_tokens_cents: parse_env_pricing_number(
            "MDN_AGENTS_PROVIDER_PER_1K_PROMPT_TOKENS_CENTS",
        )?,
        per_1k_completion_tokens_cents: parse_env_pricing_number(
            "MDN_AGENTS_PROVIDER_PER_1K_COMPLETION_TOKENS_CENTS",
        )?,
    })
}

pub(crate) fn env_fallback_explicit_pricing() -> Result<Option<ProviderPricing>, AppError> {
    Ok(complete_explicit_pricing(env_fallback_rates()?))
}

fn conservative_fallback_pricing() -> ProviderPricing {
    ProviderPricing {
        per_request_cents: 0.0,
        per_1k_prompt_tokens_cents: Some(CONSERVATIVE_FALLBACK_PROMPT_CENTS_PER_1K),
        per_1k_completion_tokens_cents: Some(CONSERVATIVE_FALLBACK_COMPLETION_CENTS_PER_1K),
    }
}

pub(crate) fn env_fallback_effective_pricing() -> Result<ProviderPricing, AppError> {
    let rates = env_fallback_rates()?;
    Ok(complete_explicit_pricing(rates)
        .unwrap_or_else(|| fill_conservative_fallback_dimensions(rates)))
}

fn validate_pricing_number(value: &Value, field: &str) -> Result<f64, AppError> {
    let number = value.as_f64().ok_or_else(|| {
        AppError::bad_request(format!(
            "provider {field} must be a non-negative finite number"
        ))
    })?;
    if !number.is_finite() || number < 0.0 {
        return Err(AppError::bad_request(format!(
            "provider {field} must be a non-negative finite number"
        )));
    }
    Ok(number)
}

fn validate_pricing_object_fields(
    pricing: &serde_json::Map<String, Value>,
    prefix: &str,
) -> Result<(), AppError> {
    for key in [
        "per_request_cents",
        "per_1k_prompt_tokens_cents",
        "per_1k_completion_tokens_cents",
    ] {
        if let Some(value) = pricing.get(key)
            && !value.is_null()
        {
            validate_pricing_number(value, &format!("{prefix}.{key}"))?;
        }
    }
    Ok(())
}

pub(crate) fn validate_provider_pricing_config(config: &Value) -> Result<(), AppError> {
    let Some(pricing_value) = config.get("pricing") else {
        return Ok(());
    };
    if pricing_value.is_null() {
        return Ok(());
    }
    let pricing = pricing_value
        .as_object()
        .ok_or_else(|| AppError::bad_request("provider config.pricing must be a JSON object"))?;
    validate_pricing_object_fields(pricing, "config.pricing")?;
    if let Some(models_value) = pricing.get("models")
        && !models_value.is_null()
    {
        let models = models_value.as_object().ok_or_else(|| {
            AppError::bad_request("provider config.pricing.models must be a JSON object")
        })?;
        for (model_name, model_pricing_value) in models {
            let model_pricing = model_pricing_value.as_object().ok_or_else(|| {
                AppError::bad_request(format!(
                    "provider config.pricing.models.{model_name} must be a JSON object"
                ))
            })?;
            validate_pricing_object_fields(
                model_pricing,
                &format!("config.pricing.models.{model_name}"),
            )?;
        }
    }
    Ok(())
}

fn validate_provider_pricing(pricing: ProviderPricing) -> Result<(), AppError> {
    if !pricing.per_request_cents.is_finite()
        || pricing.per_request_cents < 0.0
        || pricing
            .per_1k_prompt_tokens_cents
            .is_some_and(|rate| !rate.is_finite() || rate < 0.0)
        || pricing
            .per_1k_completion_tokens_cents
            .is_some_and(|rate| !rate.is_finite() || rate < 0.0)
    {
        return Err(AppError::bad_request(
            "provider pricing components must be non-negative finite numbers",
        ));
    }
    Ok(())
}

pub(crate) const USD_MICROS_PER_CENT: f64 = 10_000.0;

pub(crate) fn cents_to_usd_micros(cents: f64) -> Result<i64, AppError> {
    if !cents.is_finite() || cents < 0.0 {
        return Err(AppError::bad_request(
            "provider pricing produced an invalid cost",
        ));
    }
    if cents == 0.0 {
        return Ok(0);
    }
    let scaled = cents * USD_MICROS_PER_CENT;
    if !scaled.is_finite() || scaled >= i64::MAX as f64 {
        return Err(AppError::bad_request("provider pricing exceeds cost range"));
    }
    let rounded = scaled.round();
    let micros = if rounded > 0.0 && (scaled - rounded).abs() <= 1e-11 * scaled {
        rounded
    } else {
        scaled.ceil()
    };
    if !micros.is_finite() || micros >= i64::MAX as f64 {
        return Err(AppError::bad_request("provider pricing exceeds cost range"));
    }
    Ok(micros as i64)
}

pub(crate) fn limit_cents_to_usd_micros(limit_cents: f64) -> u128 {
    if !limit_cents.is_finite() || limit_cents <= 0.0 {
        return 0;
    }
    let scaled = limit_cents * USD_MICROS_PER_CENT;
    if !scaled.is_finite() || scaled >= u128::MAX as f64 {
        return u128::MAX;
    }
    let rounded = scaled.round();
    let micros = if rounded > 0.0 && (scaled - rounded).abs() <= 1e-11 * scaled {
        rounded
    } else {
        scaled.floor()
    };
    if !micros.is_finite() || micros <= 0.0 {
        0
    } else if micros >= u128::MAX as f64 {
        u128::MAX
    } else {
        micros as u128
    }
}

pub(crate) fn usd_micros_to_cents(micros: u128) -> f64 {
    micros as f64 / USD_MICROS_PER_CENT
}

pub(crate) fn event_llm_request_cost_usd_micros(
    pricing: ProviderPricing,
) -> Result<u128, AppError> {
    validate_provider_pricing(pricing)?;
    Ok(cents_to_usd_micros(pricing.per_request_cents)? as u128)
}

pub(crate) fn event_llm_response_token_cost_usd_micros(
    pricing: ProviderPricing,
    prompt_tokens: i64,
    completion_tokens: i64,
) -> Result<u128, AppError> {
    validate_provider_pricing(pricing)?;
    let token_cents = token_cost_cents(prompt_tokens, pricing.per_1k_prompt_tokens_cents)
        + token_cost_cents(completion_tokens, pricing.per_1k_completion_tokens_cents);
    Ok(cents_to_usd_micros(token_cents)? as u128)
}

pub(crate) fn provider_cost_usd_micros(
    pricing: ProviderPricing,
    usage: Option<&crate::provider::ProviderTokenUsage>,
) -> Result<i64, AppError> {
    let request_micros = event_llm_request_cost_usd_micros(pricing)?;
    let token_micros = match usage {
        Some(usage) => event_llm_response_token_cost_usd_micros(
            pricing,
            usage.prompt_tokens,
            usage.completion_tokens,
        )?,
        None => 0,
    };
    let total_micros = request_micros
        .checked_add(token_micros)
        .ok_or_else(|| AppError::bad_request("provider pricing exceeds cost range"))?;
    i64::try_from(total_micros)
        .map_err(|_| AppError::bad_request("provider pricing exceeds cost range"))
}

async fn env_fallback_estimated_cost_usd_micros_since(
    state: &AppState,
    provider_name: &str,
    pricing: ProviderPricing,
    since: DateTime<Utc>,
) -> Result<u128, AppError> {
    let mut cost_micros = 0u128;
    for session in state.list_sessions().await? {
        for event in state.list_events(session.id).await? {
            if event.created_at < since {
                continue;
            }
            if event.payload.get("provider").and_then(Value::as_str) != Some(provider_name) {
                continue;
            }
            if event.event_type == "llm.request" {
                cost_micros =
                    cost_micros.saturating_add(event_llm_request_cost_usd_micros(pricing)?);
            }
            if event.event_type == "llm.response" {
                let prompt_tokens = event
                    .payload
                    .get("usage")
                    .and_then(|usage| usage.get("prompt_tokens"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let completion_tokens = event
                    .payload
                    .get("usage")
                    .and_then(|usage| usage.get("completion_tokens"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                cost_micros = cost_micros.saturating_add(event_llm_response_token_cost_usd_micros(
                    pricing,
                    prompt_tokens,
                    completion_tokens,
                )?);
            }
        }
    }
    Ok(cost_micros)
}

pub(crate) async fn enforce_env_fallback_provider_budget(
    state: &AppState,
    provider_name: &str,
) -> Result<(), AppError> {
    if let Ok(env_base_url) = std::env::var("MDN_AGENTS_PROVIDER_BASE_URL") {
        let normalized_env_url = env_base_url.trim().trim_end_matches('/');
        if !normalized_env_url.is_empty() {
            for stored in state.list_providers().await? {
                if stored
                    .base_url
                    .as_deref()
                    .map(|u| u.trim().trim_end_matches('/'))
                    == Some(normalized_env_url)
                {
                    if stored.status != "active" {
                        return Err(AppError::forbidden(format!(
                            "provider {} is not active",
                            stored.name
                        )));
                    }
                    return Err(AppError::forbidden(format!(
                        "environment fallback cannot use endpoint registered as provider {}",
                        stored.name
                    )));
                }
            }
        }
    }
    let since = Utc::now() - chrono::Duration::hours(24);
    if let Some(limit) = parse_env_non_negative_i64("MDN_AGENTS_PROVIDER_DAILY_REQUEST_LIMIT")? {
        let used = state
            .provider_request_count_since(provider_name, since)
            .await?;
        if used >= limit {
            return Err(AppError::forbidden(format!(
                "provider {provider_name} exceeded daily request budget {limit}"
            )));
        }
    }
    if let Some(limit) = parse_env_pricing_number("MDN_AGENTS_PROVIDER_DAILY_COST_LIMIT_CENTS")? {
        let pricing = env_fallback_effective_pricing()?;
        let used_micros =
            env_fallback_estimated_cost_usd_micros_since(state, provider_name, pricing, since)
                .await?;
        let next_request_micros = event_llm_request_cost_usd_micros(pricing)?;
        let limit_micros = limit_cents_to_usd_micros(limit);
        if used_micros >= limit_micros
            || used_micros.saturating_add(next_request_micros) > limit_micros
        {
            return Err(AppError::forbidden(format!(
                "provider {provider_name} exceeded daily cost budget {limit:.2} cents"
            )));
        }
    }
    Ok(())
}

pub(crate) fn provider_runtime_production_mode() -> bool {
    std::env::var("MDN_AGENTS_PROVIDER_RUNTIME_ENV")
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "production" | "prod"
            )
        })
        .unwrap_or(false)
}

pub(crate) async fn stored_provider_api_key(provider: &ProviderRecord) -> Result<String, AppError> {
    if let Some(env_key) = provider.config.get("api_key_env").and_then(Value::as_str) {
        let value = std::env::var(env_key).map_err(|_| {
            AppError::bad_request(format!(
                "stored provider {} requires env var {env_key}",
                provider.name
            ))
        })?;
        return Ok(value);
    }
    if let Some(value) = provider.config.get("api_key_ref").and_then(Value::as_str) {
        let secret_provider = secret_provider_from_env()?;
        return provider::provider_api_key_from_stored_value(value, secret_provider.as_ref()).await;
    }
    Err(AppError::bad_request(format!(
        "stored provider {} requires config.api_key_env or config.api_key_ref",
        provider.name
    )))
}

pub(crate) async fn enforce_provider_budget(
    state: &AppState,
    provider: &ProviderRecord,
) -> Result<(), AppError> {
    enforce_provider_budget_for_model(state, provider, None).await
}

async fn enforce_provider_budget_for_model(
    state: &AppState,
    provider: &ProviderRecord,
    model: Option<&str>,
) -> Result<(), AppError> {
    let since = Utc::now() - chrono::Duration::hours(24);
    if let Some(limit) = provider_daily_request_limit(provider) {
        let used = state
            .provider_request_count_since(&provider.name, since)
            .await?;
        if used >= limit {
            return Err(AppError::forbidden(format!(
                "provider {} exceeded daily request budget {limit}",
                provider.name
            )));
        }
    }
    if let Some(limit) = provider_daily_cost_limit_cents(provider) {
        let pricing = effective_stored_provider_pricing(provider, model)?;
        let used_micros = provider_estimated_cost_usd_micros_since(state, provider, since).await?;
        let next_request_micros = event_llm_request_cost_usd_micros(pricing)?;
        let limit_micros = limit_cents_to_usd_micros(limit);
        if used_micros >= limit_micros
            || used_micros.saturating_add(next_request_micros) > limit_micros
        {
            return Err(AppError::forbidden(format!(
                "provider {} exceeded daily cost budget {limit:.2} cents",
                provider.name
            )));
        }
    }
    Ok(())
}

pub(crate) fn provider_daily_request_limit(provider: &ProviderRecord) -> Option<i64> {
    provider
        .config
        .get("budget")
        .and_then(|budget| budget.get("daily_request_limit"))
        .and_then(Value::as_i64)
        .filter(|limit| *limit >= 0)
}

pub(crate) fn provider_daily_cost_limit_cents(provider: &ProviderRecord) -> Option<f64> {
    provider
        .config
        .get("budget")
        .and_then(|budget| budget.get("daily_cost_limit_cents"))
        .and_then(Value::as_f64)
        .filter(|limit| limit.is_finite() && *limit >= 0.0)
}

// Resolve each component independently. A zero override is distinct from an omitted rate.
fn stored_provider_rates(provider: &ProviderRecord, model: Option<&str>) -> ProviderPricing {
    let pricing = &provider.config["pricing"];
    let overrides = model
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .or_else(|| provider.default_model.as_deref().map(str::trim))
        .and_then(|name| pricing["models"].get(name));
    let rate = |key: &str| {
        overrides
            .and_then(|rates| rates.get(key))
            .and_then(Value::as_f64)
            .or_else(|| pricing.get(key).and_then(Value::as_f64))
    };
    ProviderPricing {
        per_request_cents: rate("per_request_cents").unwrap_or(0.0),
        per_1k_prompt_tokens_cents: rate("per_1k_prompt_tokens_cents"),
        per_1k_completion_tokens_cents: rate("per_1k_completion_tokens_cents"),
    }
}

fn parse_stored_provider_pricing(
    provider: &ProviderRecord,
    model: Option<&str>,
) -> Result<Option<ProviderPricing>, AppError> {
    validate_provider_pricing_config(&provider.config)?;
    Ok(complete_explicit_pricing(stored_provider_rates(
        provider, model,
    )))
}

pub(crate) fn effective_stored_provider_pricing(
    provider: &ProviderRecord,
    model: Option<&str>,
) -> Result<ProviderPricing, AppError> {
    if let Some(pricing) = parse_stored_provider_pricing(provider, model)? {
        return Ok(pricing);
    }
    let rates = stored_provider_rates(provider, model);
    let is_mock_type = matches!(
        provider.provider_type.trim().to_ascii_lowercase().as_str(),
        "mock" | "mock_openai_compatible"
    );
    if !is_mock_type {
        // Incomplete schedules cannot authorize explicit budgets. Keep any known
        // positive rate for default budgets and cover the unpriced dimensions.
        return Ok(fill_conservative_fallback_dimensions(rates));
    }
    Ok(rates)
}

pub(crate) fn resolve_stored_provider_event_pricing(
    provider: &ProviderRecord,
    event: &SessionEvent,
    cache: &mut HashMap<(String, Option<String>), ProviderPricing>,
) -> Result<ProviderPricing, AppError> {
    let model = event.payload.get("model").and_then(Value::as_str);
    let key = (provider.name.clone(), model.map(str::to_owned));
    if let Some(pricing) = cache.get(&key) {
        return Ok(*pricing);
    }
    let pricing = effective_stored_provider_pricing(provider, model)?;
    cache.insert(key, pricing);
    Ok(pricing)
}

pub(crate) fn resolve_usage_event_pricing(
    provider_name: &str,
    providers_by_name: &HashMap<&str, &ProviderRecord>,
    event: &SessionEvent,
    cache: &mut HashMap<(String, Option<String>), ProviderPricing>,
) -> Result<Option<ProviderPricing>, AppError> {
    if let Some(record) = providers_by_name.get(provider_name) {
        return Ok(Some(resolve_stored_provider_event_pricing(
            record, event, cache,
        )?));
    }
    if provider_name == ENVIRONMENT_FALLBACK_PROVIDER
        && event.payload.get("client").and_then(Value::as_str) != Some(MOCK_PROVIDER_CLIENT)
    {
        return Ok(Some(env_fallback_effective_pricing()?));
    }
    Ok(None)
}

async fn prior_session_cost_usd_micros(
    state: &AppState,
    events: &[SessionEvent],
    provider_label: &str,
    current_model: Option<&str>,
    current_pricing: Option<ProviderPricing>,
) -> Result<i64, AppError> {
    let mut prices: HashMap<(&str, Option<&str>), Option<ProviderPricing>> = HashMap::new();
    if let Some(pricing) = current_pricing {
        prices.insert((provider_label, current_model), Some(pricing));
    }
    let mut cost = 0i64;
    for event in events {
        if !matches!(event.event_type.as_str(), "llm.request" | "llm.response")
            || event.payload["client"] == MOCK_PROVIDER_CLIENT
        {
            continue;
        }
        let label = event.payload["provider"].as_str().unwrap_or(provider_label);
        let model = event.payload["model"]
            .as_str()
            .or_else(|| (label == provider_label).then_some(current_model).flatten());
        let price = if let Some(price) = prices.get(&(label, model)) {
            *price
        } else {
            let price = if label == ENVIRONMENT_FALLBACK_PROVIDER {
                env_fallback_effective_pricing()?
            } else {
                let stored = state.provider_by_name(label).await?.ok_or_else(|| {
                    AppError::forbidden("historical provider pricing is unavailable")
                })?;
                effective_stored_provider_pricing(&stored, model)?
            };
            prices.insert((label, model), Some(price));
            Some(price)
        };
        if let Some(mut price) = price {
            let usage = if event.event_type == "llm.response" {
                price.per_request_cents = 0.0;
                Some(
                    provider::parse_provider_token_usage(event.payload.get("usage")).ok_or_else(
                        || AppError::forbidden("historical provider token usage is unavailable"),
                    )?,
                )
            } else {
                None
            };
            cost = cost.saturating_add(provider_cost_usd_micros(price, usage.as_ref())?);
        }
    }
    Ok(cost)
}

pub(crate) async fn provider_estimated_cost_usd_micros_since(
    state: &AppState,
    provider: &ProviderRecord,
    since: DateTime<Utc>,
) -> Result<u128, AppError> {
    let mut prices = HashMap::new();
    let mut cost_micros = 0u128;
    for session in state.list_sessions().await? {
        for event in state.list_events(session.id).await? {
            if event.created_at < since {
                continue;
            }
            if event.payload.get("provider").and_then(Value::as_str) != Some(provider.name.as_str())
            {
                continue;
            }
            if !matches!(event.event_type.as_str(), "llm.request" | "llm.response") {
                continue;
            }
            let pricing = resolve_stored_provider_event_pricing(provider, &event, &mut prices)?;
            if event.event_type == "llm.request" {
                cost_micros =
                    cost_micros.saturating_add(event_llm_request_cost_usd_micros(pricing)?);
            }
            if event.event_type == "llm.response" {
                let prompt_tokens = event
                    .payload
                    .get("usage")
                    .and_then(|usage| usage.get("prompt_tokens"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let completion_tokens = event
                    .payload
                    .get("usage")
                    .and_then(|usage| usage.get("completion_tokens"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                cost_micros = cost_micros.saturating_add(event_llm_response_token_cost_usd_micros(
                    pricing,
                    prompt_tokens,
                    completion_tokens,
                )?);
            }
        }
    }
    Ok(cost_micros)
}

#[cfg(test)]
pub(crate) async fn provider_estimated_cost_cents_since(
    state: &AppState,
    provider: &ProviderRecord,
    since: DateTime<Utc>,
) -> Result<f64, AppError> {
    Ok(usd_micros_to_cents(
        provider_estimated_cost_usd_micros_since(state, provider, since).await?,
    ))
}

pub(crate) async fn provider_client_from_env_with_budget(
    policy_defaults: &crate::policy::PolicyDefaults,
) -> Result<Box<dyn ProviderClient>, AppError> {
    if let Some(provider) = OpenAiCompatibleProviderClient::from_env().await? {
        Ok(Box::new(provider.with_budget_limits(
            policy_defaults.max_output_tokens,
            policy_defaults.max_context_bytes,
        )))
    } else {
        Ok(Box::new(MockProviderClient))
    }
}

#[allow(dead_code)]
pub(crate) async fn provider_client_from_env() -> Result<Box<dyn ProviderClient>, AppError> {
    provider_client_from_env_with_budget(&crate::policy::PolicyDefaults::default()).await
}

pub(crate) async fn enqueue_session_loop(
    state: &AppState,
    id: Uuid,
    trigger_event_id: Option<Uuid>,
    reason: &str,
) -> Result<SessionLoopJob, AppError> {
    enqueue_session_loop_from(state, id, trigger_event_id, reason, None).await
}

async fn enqueue_session_loop_from(
    state: &AppState,
    id: Uuid,
    trigger_event_id: Option<Uuid>,
    reason: &str,
    pending_event_seq_start_floor: Option<i64>,
) -> Result<SessionLoopJob, AppError> {
    if !session_accepts_worker_execution(state, id).await? {
        return Err(AppError::bad_request(
            "session is terminal and cannot enqueue session loop work",
        ));
    }
    let job = match pending_event_seq_start_floor {
        Some(seq_start) => {
            state
                .enqueue_session_loop_job_from(id, trigger_event_id, reason, Some(seq_start))
                .await?
        }
        None => {
            state
                .enqueue_session_loop_job(id, trigger_event_id, reason)
                .await?
        }
    };
    state
        .append_event(
            "system",
            Some(job.id),
            id,
            "session.loop.queued",
            json!({
                "session_loop_job_id": job.id,
                "environment_id": job.environment_id,
                "reason": job.reason,
                "status": job.status
            }),
        )
        .await?;
    Ok(job)
}

pub(crate) async fn project_session_event_to_loop(
    state: &AppState,
    event: &SessionEvent,
) -> Result<Option<SessionLoopJob>, AppError> {
    project_session_event_to_loop_from(state, event, None).await
}

pub(crate) async fn project_session_event_to_loop_from(
    state: &AppState,
    event: &SessionEvent,
    pending_event_seq_start_floor: Option<i64>,
) -> Result<Option<SessionLoopJob>, AppError> {
    if event.event_type == "tool.result"
        && (event.payload.get("origin").and_then(Value::as_str) == Some("delegated_bridge")
            || event
                .payload
                .get("tool")
                .and_then(Value::as_str)
                .is_some_and(|tool| tool.eq_ignore_ascii_case("complete_task")))
    {
        return Ok(None);
    }

    // Delegated Wakeup Guard: sessions actively owned or suspended by a delegated_runtime
    // workflow step must never enqueue a native LLM SessionLoopJob. When all blocking
    // approvals/tool calls/executions settle (and none are OutcomeUnknown), re-arm the
    // suspended delegated step instead.
    if let Some((delegated_run, delegated_step)) = state
        .delegated_runtime_step_for_session(event.session_id)
        .await?
    {
        if event.event_type == "execution.completed"
            && !trusted_execution_completion_event(state, event).await?
        {
            return Ok(None);
        }
        if event.event_type == "execution.failed"
            && !trusted_execution_failure_event(state, event).await?
        {
            return Ok(None);
        }
        if delegated_step.status == "waiting_approval"
            && matches!(
                event.event_type.as_str(),
                "approval.approved"
                    | "approval.rejected"
                    | "approval.expired"
                    | "execution.completed"
                    | "execution.failed"
            )
            && let Some(rearmed_step) = state
                .rearm_delegated_step_after_resolution(event.session_id)
                .await?
        {
            let _ = set_managed_session_status(
                state,
                event.session_id,
                SessionStatus::Idle,
                "delegated runtime step re-armed after approval resolution",
            )
            .await;
            let _ = state
                .append_event(
                    "system",
                    Some(rearmed_step.id),
                    event.session_id,
                    "workflow.delegated_runtime.resumable",
                    json!({
                        "workflow_run_id": delegated_run.id,
                        "workflow_step_run_id": rearmed_step.id,
                        "external_run_ref": rearmed_step.external_run_ref,
                        "resume_after_event_seq": rearmed_step.resume_after_event_seq,
                        "trigger_event_type": event.event_type,
                        "trigger_event_seq": event.seq,
                    }),
                )
                .await;
            let _ = state
                .append_audit_log(new_audit_log(
                    Some(event.session_id),
                    "system",
                    Some(rearmed_step.id),
                    "workflow.delegated_runtime.resumable",
                    "workflow_step_run",
                    Some(rearmed_step.id),
                    json!({
                        "workflow_run_id": delegated_run.id,
                        "trigger_event_type": event.event_type,
                        "trigger_event_seq": event.seq,
                    }),
                ))
                .await;
        }
        return Ok(None);
    }

    let Some(reason) = session_loop_reason_for_event(&event.event_type) else {
        return Ok(None);
    };
    if is_foundry_change_wake_event(&event.event_type)
        && crate::readonly_wake::configured(
            &state.agent_version_for_session(event.session_id).await?,
        )
    {
        Box::pin(state.project_readonly_wake(event)).await?;
        return Ok(None);
    }
    if event.event_type == "tool.result"
        && event.payload.get("origin").and_then(Value::as_str) == Some("session_loop")
        && matches!(
            state.get_session(event.session_id).await?.status,
            SessionStatus::RequiresAction | SessionStatus::Terminated | SessionStatus::Failed
        )
    {
        return Ok(None);
    }
    if event.event_type == "execution.completed"
        && !trusted_execution_completion_event(state, event).await?
    {
        return Ok(None);
    }
    if event.event_type == "execution.failed"
        && !trusted_execution_failure_event(state, event).await?
    {
        return Ok(None);
    }
    if matches!(
        event.event_type.as_str(),
        "approval.approved" | "approval.rejected" | "execution.completed" | "execution.failed"
    ) {
        if !session_accepts_worker_execution(state, event.session_id).await? {
            return Ok(None);
        }
        set_managed_session_status(
            state,
            event.session_id,
            SessionStatus::Idle,
            "durable event projected to session loop",
        )
        .await?;
    }
    if state
        .has_unresolved_execution_result_at_or_before(event.session_id, event.seq)
        .await?
    {
        return Ok(None);
    }
    let pending_event_seq_start_floor = match (
        pending_event_seq_start_floor,
        crate::execution::earliest_uncovered_pending_tool_result_seq(state, event.session_id)
            .await?,
    ) {
        (Some(requested), Some(pending)) => Some(requested.min(pending)),
        (Some(seq), None) | (None, Some(seq)) => Some(seq),
        (None, None) => None,
    };
    let projection_covers_event = match pending_event_seq_start_floor {
        Some(seq_start) => {
            state
                .session_loop_projection_covers_range(event.session_id, seq_start, event.seq)
                .await?
        }
        None => {
            state
                .session_loop_projection_covers(event.session_id, event.seq)
                .await?
        }
    };
    if projection_covers_event {
        return Ok(None);
    }
    enqueue_session_loop_from(
        state,
        event.session_id,
        Some(event.id),
        reason,
        pending_event_seq_start_floor,
    )
    .await
    .map(Some)
}

async fn trusted_execution_completion_event(
    state: &AppState,
    event: &SessionEvent,
) -> Result<bool, AppError> {
    let Some(job_id) = event.actor_id else {
        return Ok(false);
    };
    Ok(state
        .execution_queue
        .list()
        .await?
        .into_iter()
        .any(|job| job.id == job_id && execution_completion_event_matches_job(event, &job)))
}

async fn trusted_execution_failure_event(
    state: &AppState,
    event: &SessionEvent,
) -> Result<bool, AppError> {
    let Some(job_id) = event.actor_id else {
        return Ok(false);
    };
    Ok(state
        .execution_queue
        .list()
        .await?
        .into_iter()
        .any(|job| job.id == job_id && execution_failure_event_matches_job(event, &job)))
}

pub(crate) fn execution_completion_event_matches_job(
    event: &SessionEvent,
    job: &crate::execution_queue::ExecutionJob,
) -> bool {
    event.actor_type == "worker"
        && event.actor_id == Some(job.id)
        && event.session_id == job.session_id
        && event.event_type == "execution.completed"
        && event.payload["status"] == "completed"
        && job.status == ExecutionJobStatus::Completed
        && event.payload["execution_job_id"] == json!(job.id)
        && event.payload["tool_call_id"] == json!(job.tool_call_id)
        && event.payload["attempt_count"] == json!(job.attempt_count)
        && event.payload["claim_generation"] == json!(job.claim_generation)
}

pub(crate) fn execution_failure_event_matches_job(
    event: &SessionEvent,
    job: &crate::execution_queue::ExecutionJob,
) -> bool {
    event.actor_type == "worker"
        && event.actor_id == Some(job.id)
        && event.session_id == job.session_id
        && event.event_type == "execution.failed"
        && event.payload["status"] == "failed"
        && job.status == ExecutionJobStatus::Failed
        && event.payload["execution_job_id"] == json!(job.id)
        && event.payload["tool_call_id"] == json!(job.tool_call_id)
        && event.payload["attempt_count"] == json!(job.attempt_count)
        && event.payload["claim_generation"] == json!(job.claim_generation)
}

fn tool_call_failure_signature(call: &ToolCall) -> Option<(String, String, String)> {
    let args_sha256 = canonical_json_args_sha256(&call.args);
    match call.status.as_str() {
        "failed" | "denied" => {
            let err_text = call
                .error
                .as_ref()
                .and_then(|value| {
                    value
                        .get("error")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .or_else(|| serde_json::to_string(value).ok())
                })
                .or_else(|| {
                    call.result.as_ref().and_then(|value| {
                        value
                            .get("reason")
                            .or_else(|| value.get("error"))
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                })
                .unwrap_or_else(|| call.status.clone());
            Some((
                call.tool_name.clone(),
                args_sha256,
                normalize_tool_error_signature(&err_text),
            ))
        }
        "completed" => {
            let result = call.result.as_ref()?;
            let err_sig = extract_tool_result_error_signature(result)?;
            Some((call.tool_name.clone(), args_sha256, err_sig))
        }
        _ => None,
    }
}

#[derive(Debug, Default)]
struct RepeatedToolFailureTracker {
    last_signature: Option<(String, String, String)>,
    consecutive_count: usize,
}

impl RepeatedToolFailureTracker {
    fn from_recent_tool_calls_desc(calls_desc: &[ToolCall]) -> Self {
        let mut iter = calls_desc.iter();
        let Some(first) = iter.next() else {
            return Self::default();
        };
        let Some(first_sig) = tool_call_failure_signature(first) else {
            return Self::default();
        };
        let mut count = 1usize;
        for call in iter {
            if tool_call_failure_signature(call).as_ref() == Some(&first_sig) {
                count += 1;
            } else {
                break;
            }
        }
        Self {
            last_signature: Some(first_sig),
            consecutive_count: count,
        }
    }

    fn is_pre_call_tripped(
        &self,
        tool_name: &str,
        args_sha256: &str,
        threshold: usize,
    ) -> Option<&str> {
        if self.consecutive_count < threshold {
            return None;
        }
        let (last_tool, last_args, last_err) = self.last_signature.as_ref()?;
        if last_tool == tool_name && last_args == args_sha256 {
            Some(last_err.as_str())
        } else {
            None
        }
    }

    fn record_failure(
        &mut self,
        tool_name: String,
        args_sha256: String,
        error_sig: String,
    ) -> usize {
        let sig = (tool_name, args_sha256, error_sig);
        if self.last_signature.as_ref() == Some(&sig) {
            self.consecutive_count += 1;
        } else {
            self.last_signature = Some(sig);
            self.consecutive_count = 1;
        }
        self.consecutive_count
    }

    fn reset(&mut self) {
        self.last_signature = None;
        self.consecutive_count = 0;
    }
}

async fn emit_loop_stall_circuit_broken(
    state: &AppState,
    session_id: Uuid,
    tool_name: &str,
    args_sha256: &str,
    error_signature: &str,
    consecutive_failures: usize,
    threshold: usize,
) -> Result<(), AppError> {
    let payload = json!({
        "circuit_broken": true,
        "retryable": false,
        "reason": "repeated_identical_tool_error",
        "tool": tool_name,
        "args_sha256": args_sha256,
        "error_signature": error_signature,
        "consecutive_failures": consecutive_failures,
        "threshold": threshold,
    });
    state
        .append_event(
            "system",
            None,
            session_id,
            "loop_stall_circuit_broken",
            payload.clone(),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(session_id),
            "system",
            None,
            "loop_stall_circuit_broken",
            "session",
            Some(session_id),
            payload,
        ))
        .await?;
    set_managed_session_status(
        state,
        session_id,
        SessionStatus::Failed,
        "loop_stall_circuit_broken",
    )
    .await?;
    Ok(())
}

pub(crate) async fn run_session_loop(
    state: &AppState,
    job: &SessionLoopJob,
) -> Result<Session, AppError> {
    let id = job.session_id;
    let session = state.get_session(id).await?;
    if session.origin == crate::types::session::SessionOriginKind::Workflow
        && session.target_ontology.is_some()
    {
        let v = state.agent_version_for_session(id).await?;
        if crate::readonly_wake::configured(&v) {
            return Box::pin(crate::readonly_wake::run_windows(state, job, &v)).await;
        }
    }
    Box::pin(run_session_loop_inner(state, job)).await
}

pub(crate) async fn run_session_loop_inner(
    state: &AppState,
    job: &SessionLoopJob,
) -> Result<Session, AppError> {
    let id = job.session_id;
    if !session_accepts_worker_execution(state, id).await? {
        return Err(AppError::bad_request(
            "session is terminal and cannot run session loop work",
        ));
    }
    if let Some(session) = resume_recorded_workflow_completion(state, job).await? {
        return Ok(session);
    }
    state.ensure_session_runnable(id).await?;
    let session = state.get_session(id).await?;
    let specialist_handoff = specialist_handoff_for_session(state, id).await?;
    if specialist_handoff.is_none() {
        let bound_to_non_accepted_handoff = state
            .list_agent_handoff_assignments(Some(id))
            .await?
            .into_iter()
            .any(|assignment| assignment.specialist_session_id == id);
        if bound_to_non_accepted_handoff || job.reason == "agent handoff started" {
            return Ok(session);
        }
    }
    if specialist_handoff
        .as_ref()
        .is_some_and(|(assignment, _)| assignment.status == "waiting_remote_computer")
    {
        return set_managed_session_status(
            state,
            id,
            SessionStatus::RequiresAction,
            "waiting for handoff Remote Computer assignment",
        )
        .await;
    }
    let policy = state.policy_for_session(id).await?;
    let policy_defaults = policy.defaults.clone();
    let active_task_grant = if crate::store_entities::agent_release_enforcement_required() {
        Some(require_active_task_grant_for_session(state, id).await?)
    } else {
        active_task_grant_for_session(state, id).await?
    };

    // Enforce platform PolicyConfig.defaults across both granted and standalone sessions
    // (including non-production and env-fallback paths).
    let prior_events = state.list_events(id).await?;
    let prior_turns = prior_events
        .iter()
        .filter(|event| event.event_type == "llm.request")
        .count();
    let mut prior_total_tokens = 0i64;
    for event in prior_events
        .iter()
        .filter(|event| event.event_type == "llm.response")
    {
        if let Some(usage) = provider::parse_provider_token_usage(event.payload.get("usage")) {
            prior_total_tokens = prior_total_tokens.saturating_add(usage.total_tokens);
        } else if event.payload["client"] != MOCK_PROVIDER_CLIENT {
            let reason = "historical provider token usage is unavailable";
            if let Some((run, grant)) = active_task_grant.as_ref() {
                record_task_grant_denied(
                    state,
                    id,
                    Some(grant),
                    Some(run.id),
                    "session_loop.tokens",
                    reason,
                )
                .await?;
            }
            return Err(AppError::forbidden(reason));
        }
    }
    let workflow_definition_for_run = match active_task_grant.as_ref() {
        Some((run, _)) => Some(
            state
                .get_workflow_definition(run.workflow_definition_id)
                .await?,
        ),
        None => None,
    };
    let explicit_definition_cost_budget = workflow_definition_for_run
        .as_ref()
        .and_then(|definition| {
            workflow_definition_root_task_grant_budget_i64(definition, "max_cost_usd_micros")
                .ok()
                .flatten()
        })
        .is_some();
    let effective_max_tokens = workflow_definition_for_run
        .as_ref()
        .and_then(|definition| {
            workflow_definition_root_task_grant_budget_i64(definition, "max_tokens")
                .ok()
                .flatten()
        })
        .map_or(policy_defaults.max_total_tokens, |limit| {
            limit.min(policy_defaults.max_total_tokens)
        });
    if active_task_grant.is_none() {
        let elapsed_seconds = Utc::now()
            .signed_duration_since(session.created_at)
            .num_seconds()
            .max(0);
        if elapsed_seconds >= i64::from(policy_defaults.max_runtime_seconds) {
            return Err(AppError::forbidden(
                "session runtime budget exceeded policy default",
            ));
        }
        if prior_turns >= policy_defaults.max_turns as usize {
            return Err(AppError::forbidden(
                "session turn budget exceeded policy default",
            ));
        }
    }
    if prior_total_tokens >= effective_max_tokens {
        let reason = "session token budget exhausted";
        if let Some((run, grant)) = active_task_grant.as_ref() {
            record_task_grant_denied(
                state,
                id,
                Some(grant),
                Some(run.id),
                "session_loop.tokens",
                reason,
            )
            .await?;
        }
        return Err(AppError::forbidden(reason));
    }

    let active_task_grant = match active_task_grant {
        // Only this restricted, bound flow reserves its turn after ledger admission
        // immediately before provider dispatch. Ordinary sessions are unchanged.
        Some((run, grant))
            if crate::readonly_wake::is_timed_per_wake(&grant)
                && crate::readonly_wake::configured(
                    &state.agent_version_for_session(id).await?,
                ) =>
        {
            Some((run, grant))
        }
        Some((run, grant)) => {
            let reserved = match state.reserve_task_grant_turn(grant.id).await {
                Ok(grant) => grant,
                Err(error) => {
                    record_task_grant_denied(
                        state,
                        id,
                        Some(&grant),
                        Some(run.id),
                        "session_loop.turn",
                        &error.message,
                    )
                    .await?;
                    return Err(error);
                }
            };
            Some((run, reserved))
        }
        None => None,
    };
    ensure_primary_session_thread(state, id).await?;
    set_managed_session_status(state, id, SessionStatus::Running, "session loop started").await?;
    state
        .append_audit_log(new_audit_log(
            Some(id),
            "system",
            None,
            "session.started",
            "session",
            Some(id),
            json!({"status": "running"}),
        ))
        .await?;

    let SessionProvider {
        label: provider_label,
        client: provider,
        stored,
    } = provider_client_for_session(state, id).await?;
    let is_mock_provider = provider.name() == MOCK_PROVIDER_CLIENT;
    let configured_pricing = match stored.as_ref() {
        Some(record) => parse_stored_provider_pricing(record, provider.model())?,
        None if !is_mock_provider => env_fallback_explicit_pricing()?,
        None => None,
    };
    let explicit_grant_cost_budget = explicit_definition_cost_budget
        || active_task_grant.as_ref().is_some_and(|(_, grant)| {
            grant.parent_grant_id.is_some()
                && grant
                    .max_cost_usd_micros
                    .is_some_and(|limit| limit < policy_defaults.max_cost_usd_micros)
        });
    if let Some((run, grant)) = active_task_grant.as_ref()
        && explicit_grant_cost_budget
        && configured_pricing.is_none()
    {
        let reason = "task grant cost budget requires a stored provider with pricing";
        record_task_grant_denied(
            state,
            id,
            Some(grant),
            Some(run.id),
            "session_loop.provider",
            reason,
        )
        .await?;
        return Err(AppError::forbidden(reason));
    }
    let pricing = if !is_mock_provider {
        Some(match stored.as_ref() {
            Some(record) => effective_stored_provider_pricing(record, provider.model())?,
            None => env_fallback_effective_pricing()?,
        })
    } else if active_task_grant.is_some() {
        configured_pricing
    } else {
        None
    };
    let prior_standalone_cost_micros = if active_task_grant.is_none() {
        let used = prior_session_cost_usd_micros(
            state,
            &prior_events,
            &provider_label,
            provider.model(),
            pricing,
        )
        .await?;
        let next_request = pricing
            .map(|price| provider_cost_usd_micros(price, None))
            .transpose()?
            .unwrap_or(0);
        if used >= policy_defaults.max_cost_usd_micros
            || used.saturating_add(next_request) > policy_defaults.max_cost_usd_micros
        {
            return Err(AppError::forbidden(
                "session cost budget exceeded policy default",
            ));
        }
        used
    } else {
        0
    };

    let ProviderTurn {
        response: provider_response,
        requested_output,
        interaction_revision,
    } = run_provider_harness_with_pricing(
        state,
        id,
        provider.as_ref(),
        &provider_label,
        job.pending_event_seq_start,
        job.pending_event_seq_end,
        Some(u32::try_from(effective_max_tokens - prior_total_tokens).unwrap_or(u32::MAX)),
        pricing,
    )
    .await?;

    if provider_response.usage.is_none() && !is_mock_provider {
        let reason = "session token budget requires provider token usage";
        if let Some((run, grant)) = active_task_grant.as_ref() {
            if let Some(price) = pricing {
                // Keep the known request charge even though token cost is unavailable.
                state
                    .add_task_grant_cost(grant.id, provider_cost_usd_micros(price, None)?)
                    .await?;
            }
            record_task_grant_denied(
                state,
                id,
                Some(grant),
                Some(run.id),
                "session_loop.tokens",
                reason,
            )
            .await?;
        }
        state
            .append_audit_log(new_audit_log(
                Some(id),
                "system",
                None,
                "provider.usage_missing",
                "session",
                Some(id),
                json!({"provider": provider_label, "reason": reason}),
            ))
            .await?;
        return Err(AppError::forbidden(reason));
    }
    let updated_task_grant = if let Some((_, grant)) = active_task_grant.as_ref() {
        let cost_usd_micros = pricing
            .map(|price| provider_cost_usd_micros(price, provider_response.usage.as_ref()))
            .transpose()?
            .unwrap_or(0);
        Some(state.add_task_grant_cost(grant.id, cost_usd_micros).await?)
    } else {
        None
    };
    let turn_tokens = provider_response
        .usage
        .as_ref()
        .map_or(0, |usage| usage.total_tokens);
    if prior_total_tokens.saturating_add(turn_tokens) > effective_max_tokens {
        let reason = "session token budget exceeded by provider response";
        if let Some((run, grant)) = active_task_grant.as_ref() {
            let denied_grant = updated_task_grant.as_ref().unwrap_or(grant);
            record_task_grant_denied(
                state,
                id,
                Some(denied_grant),
                Some(run.id),
                "session_loop.tokens",
                reason,
            )
            .await?;
        }
        return Err(AppError::forbidden(reason));
    }

    if let (Some((run, _)), Some(updated)) =
        (active_task_grant.as_ref(), updated_task_grant.as_ref())
    {
        // The debit applies to every ancestor, each under its own rollout cohort.
        for candidate in state.task_grant_lineage(updated.id).await? {
            let defaults = state.policy_defaults_for_task_grant(&candidate).await?;
            let limit = candidate
                .max_cost_usd_micros
                .unwrap_or(defaults.max_cost_usd_micros)
                .min(defaults.max_cost_usd_micros);
            if candidate.cost_usd_micros_used > limit {
                let reason = "task grant cost budget exceeded by provider response";
                record_task_grant_denied(
                    state,
                    id,
                    Some(&candidate),
                    Some(run.id),
                    "session_loop.provider",
                    reason,
                )
                .await?;
                return Err(AppError::forbidden(reason));
            }
        }
    } else if let Some(pricing) = pricing {
        let turn_cost_micros = provider_cost_usd_micros(pricing, provider_response.usage.as_ref())?;
        if prior_standalone_cost_micros.saturating_add(turn_cost_micros)
            > policy_defaults.max_cost_usd_micros
        {
            return Err(AppError::forbidden(
                "session cost budget exceeded by provider response",
            ));
        }
    }

    state
        .append_event(
            "agent",
            None,
            id,
            "agent.plan",
            json!({
                "steps": provider_response.plan
            }),
        )
        .await?;

    let completion = provider_completion_request(&provider_response.tool_calls)?;
    let session_task_grant_id = active_task_grant.as_ref().map(|(_, grant)| grant.id);
    if let Some(completion) = &completion {
        if requested_output != active_step_output_contract(state, id, session_task_grant_id).await?
        {
            return Err(AppError::conflict(
                "workflow step changed during the provider turn",
            ));
        }
        if completion.status == "completed"
            && let Some(contract) = &requested_output
            && let Err(error) =
                crate::workflow_output::validate_step_output(&contract.schema, completion.output)
        {
            state
                .append_event(
                    "system",
                    Some(contract.step_id),
                    id,
                    "workflow.step.output_invalid",
                    json!({"workflow_step_run_id": contract.step_id, "reason":error.message}),
                )
                .await?;
            return set_managed_session_status(
                state,
                id,
                SessionStatus::RequiresAction,
                &error.message,
            )
            .await;
        }
    }
    let repeated_error_threshold = policy_defaults.repeated_error_threshold.max(1);
    let prior_tool_calls = state.list_tool_calls(Some(id)).await?;
    let mut failure_tracker =
        RepeatedToolFailureTracker::from_recent_tool_calls_desc(&prior_tool_calls);
    let mut waiting_for_approval = false;
    for tool_call in &provider_response.tool_calls {
        if tool_call.tool_name == "complete_task" {
            continue;
        }
        let args_sha256 = canonical_json_args_sha256(&tool_call.args);
        if let Some(last_err_sig) = failure_tracker.is_pre_call_tripped(
            &tool_call.tool_name,
            &args_sha256,
            repeated_error_threshold,
        ) {
            let last_err_sig = last_err_sig.to_string();
            let count = failure_tracker.consecutive_count;
            emit_loop_stall_circuit_broken(
                state,
                id,
                &tool_call.tool_name,
                &args_sha256,
                &last_err_sig,
                count,
                repeated_error_threshold,
            )
            .await?;
            return Err(AppError::conflict(format!(
                "loop_stall_circuit_broken: repeated identical tool error for {} ({count} consecutive failures)",
                tool_call.tool_name
            )));
        }
        match execute_tool_invocation(
            state,
            &tool_call.tool_name,
            ExecuteTool {
                session_id: id,
                task_grant_id: session_task_grant_id,
                args: tool_call.args.clone(),
            },
            ToolInvocationOrigin::SessionLoop,
        )
        .await
        {
            Ok(result) => {
                if result.get("status").and_then(Value::as_str) == Some("approval_required") {
                    waiting_for_approval = true;
                    break;
                }
                if let Some(err_sig) = extract_tool_result_error_signature(&result) {
                    let count = failure_tracker.record_failure(
                        tool_call.tool_name.clone(),
                        args_sha256.clone(),
                        err_sig.clone(),
                    );
                    if count >= repeated_error_threshold {
                        emit_loop_stall_circuit_broken(
                            state,
                            id,
                            &tool_call.tool_name,
                            &args_sha256,
                            &err_sig,
                            count,
                            repeated_error_threshold,
                        )
                        .await?;
                        return Err(AppError::conflict(format!(
                            "loop_stall_circuit_broken: repeated identical tool error for {} ({count} consecutive failures)",
                            tool_call.tool_name
                        )));
                    }
                } else {
                    failure_tracker.reset();
                }
            }
            Err(error) => {
                let err_sig = normalize_tool_error_signature(&error.message);
                let count = failure_tracker.record_failure(
                    tool_call.tool_name.clone(),
                    args_sha256.clone(),
                    err_sig.clone(),
                );
                if count >= repeated_error_threshold {
                    emit_loop_stall_circuit_broken(
                        state,
                        id,
                        &tool_call.tool_name,
                        &args_sha256,
                        &err_sig,
                        count,
                        repeated_error_threshold,
                    )
                    .await?;
                    return Err(AppError::conflict(format!(
                        "loop_stall_circuit_broken: repeated identical tool error for {} ({count} consecutive failures): {}",
                        tool_call.tool_name, error.message
                    )));
                }
                return Err(error);
            }
        }
    }

    let tool_calls = provider_response.tool_calls.clone();
    let final_report = provider_response
        .final_message
        .as_ref()
        .map(|final_message| json!({"summary": final_message}));
    state
        .append_event(
            "agent",
            None,
            id,
            "session_loop.turn_summary",
            serde_json::json!({
                "provider": provider_label,
                "client": provider.name(),
                "plan": provider_response.plan,
                "tool_calls": tool_calls,
                "final_message": provider_response.final_message,
                "final_report": final_report,
            }),
        )
        .await?;

    if let Some(final_message) = provider_response.final_message {
        state
            .append_event(
                "agent",
                None,
                id,
                "agent.final",
                json!({"message": final_message}),
            )
            .await?;
    }

    if let Some(completion) = completion {
        let mut handoff_output = None;
        if completion.status == "completed"
            && let Some((assignment, handoff)) = &specialist_handoff
        {
            let current = state.get_agent_handoff_event(handoff.id).await?;
            if current.status != "accepted" || current.completion.is_some() {
                return Err(AppError::conflict(
                    "handoff status changed during the specialist turn",
                ));
            }
            let result = completion
                .output
                .cloned()
                .unwrap_or_else(|| json!({"summary": completion.summary}));
            if let Err(error) =
                validate_handoff_result_schema(Some(&result), handoff.result_schema.as_ref())
            {
                return set_managed_session_status(
                    state,
                    id,
                    SessionStatus::RequiresAction,
                    &error.message,
                )
                .await;
            }
            if let Err(error) =
                validate_handoff_completion_scope(state, handoff, Some(assignment), true, true)
                    .await
            {
                if error.status == axum::http::StatusCode::CONFLICT {
                    return set_managed_session_status(
                        state,
                        id,
                        SessionStatus::RequiresAction,
                        &error.message,
                    )
                    .await;
                }
                return Err(error);
            }
            handoff_output = Some((handoff.id, result));
        }
        return apply_provider_completion_with_step(
            state,
            id,
            session_task_grant_id,
            completion.status,
            completion.summary,
            requested_output
                .as_ref()
                .map(|contract| (contract, job.id, completion.output)),
            interaction_revision,
            handoff_output
                .as_ref()
                .map(|(id, result)| (*id, job.id, result)),
        )
        .await;
    }

    let session = if waiting_for_approval {
        set_managed_session_status(
            state,
            id,
            SessionStatus::RequiresAction,
            "tool approval required",
        )
        .await?
    } else {
        let session =
            set_managed_session_status(state, id, SessionStatus::Idle, "provider tool loop idled")
                .await?;
        state
            .append_event(
                "system",
                None,
                id,
                "session.loop.idle",
                json!({"reason": "provider tool loop idled"}),
            )
            .await?;
        session
    };
    Ok(session)
}

pub(crate) async fn authorize_session_run(
    state: &AppState,
    headers: &HeaderMap,
    session_id: Uuid,
) -> Result<(), AppError> {
    let principal = crate::request_auth::authorized_resource_principal(
        state,
        headers,
        Permission::SessionsRun,
        "session",
        Some(session_id),
    )
    .await?;
    crate::readonly_wake::ensure_not_bridge(&principal.subject_id)
}
