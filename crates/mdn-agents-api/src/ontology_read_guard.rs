//! Issue #39: Ontology-read-before-Action runtime guard.
//!
//! Enforces that governed MCP Ontology write actions (`apply_ontology_action`,
//! `complete_with_action`, `execute_ontology_action`, `ontology_apply_action_batch`)
//! cannot execute unless the current session has fresh,
//! verifiable Ontology read provenance covering the target ontology and object(s)
//! (`query_ontology` / `execute_ontology` / `ontology_read_object` / fresh
//! `ContextPacket`), or a server-governed policy override / approved emergency grant.
//! Fails closed with structured error and audit event `ontology.read_before_action_blocked`.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    Agent, AgentVersion, AppError, AppState, Approval, ContextPacket, McpCallRequest,
    McpServerRecord, StreamableHttpMcpServerConfig, TaskGrant, is_streamable_http_transport,
    mcp_gateway::{
        discovered_tool_annotations_from_server, is_ontology_mutating_mcp_tool,
        is_ontology_read_provenance_tool,
    },
    new_audit_log,
    policy::OagMode,
};

pub(crate) const ONTOLOGY_READ_BEFORE_ACTION_BLOCKED_EVENT: &str =
    "ontology.read_before_action_blocked";
pub(crate) const ONTOLOGY_READ_BEFORE_ACTION_OVERRIDDEN_EVENT: &str =
    "ontology.read_before_action_overridden";
pub(crate) const DEFAULT_ONTOLOGY_READ_MAX_AGE_SECS: i64 = 900;
const MIN_ONTOLOGY_READ_MAX_AGE_SECS: i64 = 1;
const MAX_ONTOLOGY_READ_MAX_AGE_SECS: i64 = 86_400;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OntologyReadGuardStatus {
    Allowed,
    Overridden,
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct OntologyReadGuardReceipt {
    pub(crate) status: OntologyReadGuardStatus,
    pub(crate) code: String,
    pub(crate) reason: String,
    pub(crate) blocker_codes: Vec<String>,
    pub(crate) session_id: Uuid,
    pub(crate) server: String,
    pub(crate) tool: String,
    pub(crate) target_ontology: Option<String>,
    pub(crate) target_object_refs: Vec<String>,
    pub(crate) max_age_secs: i64,
    pub(crate) provenance_source: Option<String>,
    pub(crate) provenance_id: Option<Uuid>,
    pub(crate) provenance_observed_at: Option<DateTime<Utc>>,
    pub(crate) checked_at: DateTime<Utc>,
}

impl OntologyReadGuardReceipt {
    pub(crate) fn is_blocked(&self) -> bool {
        self.status == OntologyReadGuardStatus::Blocked
    }

    pub(crate) fn is_overridden(&self) -> bool {
        self.status == OntologyReadGuardStatus::Overridden
    }
}

pub(crate) fn ontology_read_max_age_secs() -> i64 {
    std::env::var("MDN_AGENTS_ONTOLOGY_READ_MAX_AGE_SECS")
        .ok()
        .and_then(|raw| raw.trim().parse::<i64>().ok())
        .map(|secs| {
            secs.clamp(
                MIN_ONTOLOGY_READ_MAX_AGE_SECS,
                MAX_ONTOLOGY_READ_MAX_AGE_SECS,
            )
        })
        .unwrap_or(DEFAULT_ONTOLOGY_READ_MAX_AGE_SECS)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn evaluate_ontology_read_before_action_guard(
    state: &AppState,
    session_id: Uuid,
    agent: &Agent,
    agent_version: Option<&AgentVersion>,
    task_grant: Option<&TaskGrant>,
    approval: Option<&Approval>,
    scoped_server: Option<&McpServerRecord>,
    request: &McpCallRequest,
) -> Result<Option<OntologyReadGuardReceipt>, AppError> {
    let policy = state.policy_for_session(session_id).await?;
    let oag = policy.effective_oag_policy();
    let fail_closed = oag.mode == OagMode::Strict && oag.fail_closed_write_classification;
    let discovered_annotations = scoped_server
        .and_then(|server| discovered_tool_annotations_from_server(server, &request.tool));
    if !is_ontology_mutating_mcp_tool(&request.tool, discovered_annotations.as_ref(), fail_closed) {
        return Ok(None);
    }
    let allow_policy_override = !(oag.mode == OagMode::Strict && !oag.allow_policy_read_override);

    let now = Utc::now();
    let max_age_secs = ontology_read_max_age_secs();
    let session = state.get_session(session_id).await?;
    let (target_ontology, server_pins_target_ontology) = resolve_target_ontology(
        scoped_server,
        &request.args,
        session.target_ontology.as_deref(),
    );
    let target_object_refs = extract_target_object_refs(&request.args);

    // 1. Fail closed immediately on revoked or expired TaskGrant; overrides never bypass this.
    if let Some(grant) = task_grant {
        if grant.status != "active" {
            return Ok(Some(blocked_receipt(
                session_id,
                request,
                target_ontology,
                target_object_refs,
                max_age_secs,
                now,
                vec!["task_grant_inactive".to_string()],
                format!(
                    "{ONTOLOGY_READ_BEFORE_ACTION_BLOCKED_EVENT}: task grant {} is not active (status={})",
                    grant.id, grant.status
                ),
            )));
        }
        if grant.expires_at.is_some_and(|exp| exp <= now) {
            return Ok(Some(blocked_receipt(
                session_id,
                request,
                target_ontology,
                target_object_refs,
                max_age_secs,
                now,
                vec!["task_grant_expired".to_string()],
                format!(
                    "{ONTOLOGY_READ_BEFORE_ACTION_BLOCKED_EVENT}: task grant {} has expired",
                    grant.id
                ),
            )));
        }
    }

    let mut blocker_codes: BTreeSet<String> = BTreeSet::new();

    // 2. Source A: Fresh completed Ontology read tool call(s) in THIS SAME session.
    if let Some((tc_id, observed_at)) = find_fresh_ontology_read_tool_call(
        state,
        session_id,
        request,
        target_ontology.as_deref(),
        server_pins_target_ontology,
        &target_object_refs,
        max_age_secs,
        now,
        &mut blocker_codes,
    )
    .await?
    {
        return Ok(Some(OntologyReadGuardReceipt {
            status: OntologyReadGuardStatus::Allowed,
            code: "ontology_read_provenance_verified".to_string(),
            reason: format!(
                "verified fresh ontology read tool call {tc_id} within {max_age_secs}s freshness bound"
            ),
            blocker_codes: Vec::new(),
            session_id,
            server: request.server.clone(),
            tool: request.tool.clone(),
            target_ontology,
            target_object_refs,
            max_age_secs,
            provenance_source: Some("mcp_read_tool_call".to_string()),
            provenance_id: Some(tc_id),
            provenance_observed_at: Some(observed_at),
            checked_at: now,
        }));
    }

    // 3. Source B: Fresh ContextPacket belonging to THIS SAME session covering target ontology/objects.
    if let Some((packet_id, observed_at)) = find_fresh_ontology_context_packet(
        state,
        session_id,
        task_grant,
        request.context_packet_id,
        target_ontology.as_deref(),
        &target_object_refs,
        max_age_secs,
        now,
        &mut blocker_codes,
    )
    .await?
    {
        return Ok(Some(OntologyReadGuardReceipt {
            status: OntologyReadGuardStatus::Allowed,
            code: "ontology_read_provenance_verified".to_string(),
            reason: format!(
                "verified fresh ContextPacket {packet_id} covering ontology target within {max_age_secs}s freshness bound"
            ),
            blocker_codes: Vec::new(),
            session_id,
            server: request.server.clone(),
            tool: request.tool.clone(),
            target_ontology,
            target_object_refs,
            max_age_secs,
            provenance_source: Some("context_packet".to_string()),
            provenance_id: Some(packet_id),
            provenance_observed_at: Some(observed_at),
            checked_at: now,
        }));
    }

    // 4. Source C: Server-side explicit policy override (when permitted by OagPolicy) or approved emergency grant.
    //    Caller-supplied MCP args can NEVER grant an override.
    if let Some((code, source, source_id, reason)) = check_governed_override(
        agent,
        agent_version,
        task_grant,
        approval,
        allow_policy_override,
    ) {
        return Ok(Some(OntologyReadGuardReceipt {
            status: OntologyReadGuardStatus::Overridden,
            code,
            reason,
            blocker_codes: Vec::new(),
            session_id,
            server: request.server.clone(),
            tool: request.tool.clone(),
            target_ontology,
            target_object_refs,
            max_age_secs,
            provenance_source: Some(source),
            provenance_id: Some(source_id),
            provenance_observed_at: None,
            checked_at: now,
        }));
    }

    // 5. Fail closed with clear structured blockers.
    if !allow_policy_override
        && (has_policy_override(&agent.tool_policy)
            || agent_version.is_some_and(|v| has_policy_override(&v.approval_policy))
            || task_grant.is_some_and(|g| {
                has_policy_override(&g.approval_policy) || has_policy_override(&g.connector_scope)
            }))
    {
        blocker_codes.insert("policy_read_override_disabled_by_oag".to_string());
    }
    if blocker_codes.is_empty() {
        blocker_codes.insert("missing_ontology_read_provenance".to_string());
    }
    let codes: Vec<String> = blocker_codes.into_iter().collect();
    let ontology_label = target_ontology.as_deref().unwrap_or("<unspecified>");
    let reason = format!(
        "{ONTOLOGY_READ_BEFORE_ACTION_BLOCKED_EVENT}: MCP action '{}' on server '{}' (ontology '{}') requires fresh session Ontology read provenance (query_ontology/execute_ontology or fresh ContextPacket within {}s) before write execution [blockers: {}]",
        request.tool,
        request.server,
        ontology_label,
        max_age_secs,
        codes.join(", ")
    );
    Ok(Some(blocked_receipt(
        session_id,
        request,
        target_ontology,
        target_object_refs,
        max_age_secs,
        now,
        codes,
        reason,
    )))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_ontology_read_guard_outcome(
    state: &AppState,
    session_id: Uuid,
    actor_type: &str,
    tool_call_id: Option<Uuid>,
    approval_id: Option<Uuid>,
    stage: &str,
    receipt: &OntologyReadGuardReceipt,
) -> Result<(), AppError> {
    let payload = json!({
        "stage": stage,
        "tool_call_id": tool_call_id,
        "approval_id": approval_id,
        "receipt": receipt,
    });
    match receipt.status {
        OntologyReadGuardStatus::Blocked => {
            state
                .append_event(
                    "system",
                    tool_call_id.or(approval_id),
                    session_id,
                    ONTOLOGY_READ_BEFORE_ACTION_BLOCKED_EVENT,
                    payload.clone(),
                )
                .await?;
            state
                .append_audit_log(new_audit_log(
                    Some(session_id),
                    actor_type,
                    tool_call_id.or(approval_id),
                    ONTOLOGY_READ_BEFORE_ACTION_BLOCKED_EVENT,
                    "tool_call",
                    tool_call_id.or(approval_id),
                    payload,
                ))
                .await?;
        }
        OntologyReadGuardStatus::Overridden => {
            state
                .append_audit_log(new_audit_log(
                    Some(session_id),
                    actor_type,
                    tool_call_id.or(approval_id),
                    ONTOLOGY_READ_BEFORE_ACTION_OVERRIDDEN_EVENT,
                    "tool_call",
                    tool_call_id.or(approval_id),
                    payload,
                ))
                .await?;
        }
        OntologyReadGuardStatus::Allowed => {}
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn blocked_receipt(
    session_id: Uuid,
    request: &McpCallRequest,
    target_ontology: Option<String>,
    target_object_refs: Vec<String>,
    max_age_secs: i64,
    checked_at: DateTime<Utc>,
    blocker_codes: Vec<String>,
    reason: String,
) -> OntologyReadGuardReceipt {
    OntologyReadGuardReceipt {
        status: OntologyReadGuardStatus::Blocked,
        code: ONTOLOGY_READ_BEFORE_ACTION_BLOCKED_EVENT.to_string(),
        reason,
        blocker_codes,
        session_id,
        server: request.server.clone(),
        tool: request.tool.clone(),
        target_ontology,
        target_object_refs,
        max_age_secs,
        provenance_source: None,
        provenance_id: None,
        provenance_observed_at: None,
        checked_at,
    }
}

fn resolve_target_ontology(
    scoped_server: Option<&McpServerRecord>,
    args: &Value,
    session_target_ontology: Option<&str>,
) -> (Option<String>, bool) {
    if let Some(server) = scoped_server
        && is_streamable_http_transport(&server.transport)
        && let Ok(cfg) = StreamableHttpMcpServerConfig::from_config(&server.config)
        && let Some(pinned) = cfg.pinned_ontology
    {
        return (Some(pinned), true);
    }
    let resolved = extract_explicit_ontology(args).or_else(|| {
        session_target_ontology
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    });
    (resolved, false)
}

fn extract_explicit_ontology(value: &Value) -> Option<String> {
    extract_explicit_ontology_shallow(value)
        .or_else(|| {
            value
                .get("result")
                .and_then(extract_explicit_ontology_shallow)
        })
        .or_else(|| {
            value
                .get("structuredContent")
                .and_then(extract_explicit_ontology_shallow)
        })
        .or_else(|| {
            value
                .get("result")
                .and_then(|r| r.get("structuredContent"))
                .and_then(extract_explicit_ontology_shallow)
        })
        .or_else(|| extract_ontology_from_mcp_text_content(value))
}

fn extract_ontology_from_mcp_text_content(value: &Value) -> Option<String> {
    let payload = value.get("result").unwrap_or(value);
    let blocks = payload.get("content").and_then(Value::as_array)?;
    for block in blocks {
        if let Some(text) = block.get("text").and_then(Value::as_str)
            && let Ok(parsed) = serde_json::from_str::<Value>(text)
            && let Some(ont) = extract_explicit_ontology_shallow(&parsed)
        {
            return Some(ont);
        }
    }
    None
}

fn extract_explicit_ontology_shallow(value: &Value) -> Option<String> {
    for key in [
        "_ontology",
        "ontology",
        "pinned_ontology",
        "target_ontology",
    ] {
        if let Some(val) = value.get(key).and_then(Value::as_str) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn is_non_target_id_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "requestid"
            | "request_id"
            | "idempotencykey"
            | "idempotency_key"
            | "correlationid"
            | "correlation_id"
            | "sessionid"
            | "session_id"
            | "tenantid"
            | "tenant_id"
            | "taskgrantid"
            | "task_grant_id"
            | "contextpacketid"
            | "context_packet_id"
            | "approvalid"
            | "approval_id"
            | "actorid"
            | "actor_id"
            | "organizationid"
            | "organization_id"
            | "releaseid"
            | "release_id"
            | "expected_release_id"
            | "scenarioid"
            | "scenario_id"
            | "workflowid"
            | "workflow_id"
            | "actionid"
            | "action_id"
    )
}

pub(crate) fn extract_target_object_refs(args: &Value) -> Vec<String> {
    let mut refs = BTreeSet::new();
    // Walk the full args tree (both top-level keys and nested `input` / `targets` / `objects`)
    // so top-level object IDs alongside an `input` payload cannot evade target verification.
    collect_target_object_refs(args, 0, &mut refs);
    refs.into_iter().collect()
}

fn push_scalar_target_ref(v: &Value, out: &mut BTreeSet<String>) {
    match v {
        Value::String(text) => {
            let trimmed = text.trim();
            if !trimmed.is_empty() && trimmed.len() <= 256 {
                out.insert(trimmed.to_string());
            }
        }
        Value::Number(num) => {
            let rendered = num.to_string();
            if !rendered.is_empty() && rendered.len() <= 256 {
                out.insert(rendered);
            }
        }
        _ => {}
    }
}

fn is_target_id_key(k: &str) -> bool {
    let lower = k.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "id" | "primarykey" | "primary_key" | "objectkey" | "object_key" | "rid"
    ) {
        return true;
    }
    if matches!(
        lower.as_str(),
        "type_id"
            | "typeid"
            | "paid"
            | "bid"
            | "grid"
            | "valid"
            | "invalid"
            | "solid"
            | "liquid"
            | "rapid"
            | "acid"
            | "void"
            | "fluid"
            | "hybrid"
            | "rigid"
            | "vivid"
            | "mid"
            | "aid"
            | "kid"
            | "lid"
    ) {
        return false;
    }
    (lower.ends_with("id") || lower.ends_with("_id")) && lower.len() > 2
}

fn is_target_id_array_key(k: &str) -> bool {
    let lower = k.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "ids"
            | "rids"
            | "objectids"
            | "object_ids"
            | "targets"
            | "objects"
            | "primarykeys"
            | "primary_keys"
            | "objectkeys"
            | "object_keys"
    ) || ((lower.ends_with("ids") || lower.ends_with("_ids")) && lower.len() > 3)
}

fn collect_target_object_refs(value: &Value, depth: usize, out: &mut BTreeSet<String>) {
    if depth > 6 {
        return;
    }
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                if is_non_target_id_key(k) {
                    continue;
                }
                if is_target_id_key(k) {
                    push_scalar_target_ref(v, out);
                    if let Some(items) = v.as_array() {
                        for item in items.iter().take(64) {
                            push_scalar_target_ref(item, out);
                            if item.is_object() || item.is_array() {
                                collect_target_object_refs(item, depth + 1, out);
                            }
                        }
                    } else if v.is_object() {
                        collect_target_object_refs(v, depth + 1, out);
                    }
                    continue;
                }
                if is_target_id_array_key(k)
                    && let Some(items) = v.as_array()
                {
                    for item in items.iter().take(64) {
                        push_scalar_target_ref(item, out);
                        if item.is_object() || item.is_array() {
                            collect_target_object_refs(item, depth + 1, out);
                        }
                    }
                    continue;
                }
                collect_target_object_refs(v, depth + 1, out);
            }
        }
        Value::Array(items) => {
            for item in items.iter().take(64) {
                collect_target_object_refs(item, depth + 1, out);
            }
        }
        _ => {}
    }
}

fn collect_all_scalar_strings(value: &Value, depth: usize, out: &mut BTreeSet<String>) {
    if depth > 8 || out.len() > 2048 {
        return;
    }
    match value {
        Value::String(text) => {
            let trimmed = text.trim();
            if !trimmed.is_empty() && trimmed.len() <= 512 {
                out.insert(trimmed.to_string());
            }
            // MCP tool responses commonly embed structured JSON inside `content[*].text`.
            if depth <= 4
                && (trimmed.starts_with('{') || trimmed.starts_with('['))
                && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
            {
                collect_all_scalar_strings(&parsed, depth + 1, out);
            }
        }
        Value::Number(num) => {
            let rendered = num.to_string();
            if !rendered.is_empty() && rendered.len() <= 512 {
                out.insert(rendered);
            }
        }
        Value::Array(items) => {
            for item in items.iter().take(256) {
                collect_all_scalar_strings(item, depth + 1, out);
            }
        }
        Value::Object(map) => {
            for v in map.values() {
                collect_all_scalar_strings(v, depth + 1, out);
            }
        }
        _ => {}
    }
}

fn value_has_error_indicator(value: &Value) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    if obj.get("isError").and_then(Value::as_bool) == Some(true)
        || obj.get("is_error").and_then(Value::as_bool) == Some(true)
        || obj.get("ok").and_then(Value::as_bool) == Some(false)
        || obj.get("success").and_then(Value::as_bool) == Some(false)
    {
        return true;
    }
    if let Some(err) = obj.get("error")
        && !err.is_null()
        && err != &Value::Bool(false)
        && !err.as_str().is_some_and(|s| s.trim().is_empty())
    {
        return true;
    }
    if obj.get("status").and_then(Value::as_str).is_some_and(|s| {
        matches!(
            s.to_ascii_lowercase().as_str(),
            "error" | "failed" | "denied"
        )
    }) {
        return true;
    }
    false
}

fn payload_is_empty_collection(payload: &Value) -> bool {
    let Some(obj) = payload.as_object() else {
        return payload.is_null()
            || payload.as_array().is_some_and(Vec::is_empty)
            || payload.as_str().is_some_and(|s| s.trim().is_empty());
    };
    if obj.is_empty() {
        return true;
    }
    let has_non_empty_data = ["items", "rows", "objects", "results", "records", "nodes"]
        .iter()
        .any(|k| {
            obj.get(*k)
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
        })
        || ["object", "record", "data", "value", "output"]
            .iter()
            .any(|k| {
                obj.get(*k).is_some_and(|v| {
                    !v.is_null()
                        && !v.as_array().is_some_and(Vec::is_empty)
                        && !v.as_object().is_some_and(serde_json::Map::is_empty)
                })
            });
    let has_empty_collection_key = ["items", "rows", "objects", "results", "records", "nodes"]
        .iter()
        .any(|k| {
            obj.get(*k)
                .and_then(Value::as_array)
                .is_some_and(Vec::is_empty)
        });
    has_empty_collection_key && !has_non_empty_data
}

fn is_valid_non_empty_ontology_read_result(res: &Value) -> bool {
    if res.is_null() || value_has_error_indicator(res) {
        return false;
    }
    let inner = res.get("result").unwrap_or(res);
    if inner.is_null() || value_has_error_indicator(inner) {
        return false;
    }
    if let Some(structured) = inner.get("structuredContent") {
        if value_has_error_indicator(structured) || payload_is_empty_collection(structured) {
            return false;
        }
        return true;
    }
    if let Some(blocks) = inner.get("content").and_then(Value::as_array) {
        if blocks.is_empty() {
            return false;
        }
        let mut any_non_empty_block = false;
        for block in blocks {
            if let Some(text) = block.get("text").and_then(Value::as_str) {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
                    && (value_has_error_indicator(&parsed) || payload_is_empty_collection(&parsed))
                {
                    return false;
                }
                any_non_empty_block = true;
            } else if let Some(obj) = block.as_object()
                && !obj.is_empty()
                && (obj.get("data").is_some_and(|v| !v.is_null())
                    || obj.get("resource").is_some_and(|v| !v.is_null())
                    || obj.get("json").is_some_and(|v| !v.is_null()))
            {
                any_non_empty_block = true;
            }
        }
        return any_non_empty_block;
    }
    !payload_is_empty_collection(inner)
}

#[allow(clippy::too_many_arguments)]
async fn find_fresh_ontology_read_tool_call(
    state: &AppState,
    session_id: Uuid,
    write_request: &McpCallRequest,
    target_ontology: Option<&str>,
    server_pins_target_ontology: bool,
    target_object_refs: &[String],
    max_age_secs: i64,
    now: DateTime<Utc>,
    blocker_codes: &mut BTreeSet<String>,
) -> Result<Option<(Uuid, DateTime<Utc>)>, AppError> {
    let mut tool_calls = state.list_tool_calls(Some(session_id)).await?;
    // Check newest completed reads first.
    tool_calls.sort_by_key(|tc| std::cmp::Reverse(tc.completed_at.unwrap_or(tc.created_at)));

    let mut covered_across_session_reads: BTreeSet<String> = BTreeSet::new();
    let mut latest_valid_read: Option<(Uuid, DateTime<Utc>)> = None;

    for tc in tool_calls {
        if tc.session_id != session_id || tc.tool_name != "mcp.call" || tc.status != "completed" {
            continue;
        }
        let Ok(read_req) = serde_json::from_value::<McpCallRequest>(tc.args.clone()) else {
            continue;
        };
        if !is_ontology_read_provenance_tool(&read_req.tool) {
            continue;
        }

        // Fail closed on missing, errored, or empty read responses (never accept failed/empty reads).
        let Some(ref res) = tc.result else {
            blocker_codes.insert("ontology_read_result_empty".to_string());
            continue;
        };
        if !is_valid_non_empty_ontology_read_result(res) {
            blocker_codes.insert("ontology_read_result_empty".to_string());
            continue;
        }

        // Check ontology / server binding strictly:
        // 1. The prior read MUST come from the exact same MCP server as the write.
        // 2. Never trust untrusted caller-supplied `read_req.args` for ontology identity on
        //    unpinned servers — rely only on verified server response provenance or server-pinned config.
        if !read_req.server.eq_ignore_ascii_case(&write_request.server) {
            blocker_codes.insert("ontology_read_ontology_mismatch".to_string());
            continue;
        }
        let read_ontology = extract_explicit_ontology(res);
        match (target_ontology, read_ontology.as_deref()) {
            (Some(expected_ont), Some(actual_ont)) => {
                if !expected_ont.eq_ignore_ascii_case(actual_ont) {
                    blocker_codes.insert("ontology_read_ontology_mismatch".to_string());
                    continue;
                }
            }
            (Some(_), None) => {
                if !server_pins_target_ontology {
                    blocker_codes.insert("ontology_read_ontology_mismatch".to_string());
                    continue;
                }
            }
            (None, _) => {}
        }

        // Check freshness bound.
        let observed_at = tc.completed_at.unwrap_or(tc.created_at);
        let age_secs = (now - observed_at).num_seconds();
        if age_secs > max_age_secs || age_secs < -60 {
            blocker_codes.insert("ontology_read_stale".to_string());
            continue;
        }

        if target_object_refs.is_empty() {
            return Ok(Some((tc.id, observed_at)));
        }

        // Extract proven object identifiers ONLY from the verified server response `tc.result`
        // (NEVER from untrusted caller-supplied `read_req.args`).
        let mut read_strings = BTreeSet::new();
        collect_all_scalar_strings(res, 0, &mut read_strings);
        if target_object_refs
            .iter()
            .all(|target_ref| read_strings.contains(target_ref))
        {
            return Ok(Some((tc.id, observed_at)));
        }
        for target_ref in target_object_refs {
            if read_strings.contains(target_ref) {
                covered_across_session_reads.insert(target_ref.clone());
                latest_valid_read.get_or_insert((tc.id, observed_at));
            }
        }
        if target_object_refs
            .iter()
            .all(|target_ref| covered_across_session_reads.contains(target_ref))
            && let Some(hit) = latest_valid_read
        {
            return Ok(Some(hit));
        }
        blocker_codes.insert("ontology_read_target_mismatch".to_string());
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
async fn find_fresh_ontology_context_packet(
    state: &AppState,
    session_id: Uuid,
    task_grant: Option<&TaskGrant>,
    explicit_packet_id: Option<Uuid>,
    target_ontology: Option<&str>,
    target_object_refs: &[String],
    max_age_secs: i64,
    now: DateTime<Utc>,
    blocker_codes: &mut BTreeSet<String>,
) -> Result<Option<(Uuid, DateTime<Utc>)>, AppError> {
    let candidate_packets: Vec<ContextPacket> =
        if let Some(pinned_id) = task_grant.and_then(|g| g.context_packet_id) {
            match state.get_context_packet(pinned_id).await {
                Ok(pkt) if pkt.session_id == session_id => vec![pkt],
                _ => {
                    blocker_codes.insert("context_packet_session_mismatch".to_string());
                    return Ok(None);
                }
            }
        } else if let Some(pkt_id) = explicit_packet_id {
            match state.get_context_packet(pkt_id).await {
                Ok(pkt) if pkt.session_id == session_id => vec![pkt],
                _ => {
                    blocker_codes.insert("context_packet_session_mismatch".to_string());
                    return Ok(None);
                }
            }
        } else {
            let mut pkts = state.list_context_packets(session_id).await?;
            pkts.sort_by_key(|p| std::cmp::Reverse(p.created_at));
            pkts
        };

    for pkt in candidate_packets {
        if pkt.session_id != session_id {
            blocker_codes.insert("context_packet_session_mismatch".to_string());
            continue;
        }
        let age_secs = (now - pkt.created_at).num_seconds();
        if age_secs > max_age_secs || age_secs < -60 {
            blocker_codes.insert("context_packet_stale".to_string());
            continue;
        }
        if pkt.retrieved_objects.is_empty() {
            continue;
        }

        let mut any_fresh_object = false;
        let mut any_matching_ontology_object = target_ontology.is_none();
        let mut covered_packet_targets: BTreeSet<String> = BTreeSet::new();

        for retrieved in &pkt.retrieved_objects {
            if !matches!(
                retrieved.freshness.trim().to_ascii_lowercase().as_str(),
                "current" | "fresh"
            ) {
                blocker_codes.insert("context_packet_stale".to_string());
                continue;
            }
            let Ok(obj) = state.get_semantic_object(retrieved.id).await else {
                blocker_codes.insert("context_packet_stale".to_string());
                continue;
            };
            let valid_until_invalid_or_expired = match obj.provenance.get("valid_until") {
                None | Some(Value::Null) => false,
                Some(Value::String(raw)) => DateTime::parse_from_rfc3339(raw.trim())
                    .map(|vu| vu.with_timezone(&Utc) <= now)
                    .unwrap_or(true),
                Some(_) => true,
            };
            if obj.status != "active"
                || !matches!(
                    obj.freshness.trim().to_ascii_lowercase().as_str(),
                    "current" | "fresh"
                )
                || valid_until_invalid_or_expired
            {
                blocker_codes.insert("context_packet_stale".to_string());
                continue;
            }
            any_fresh_object = true;

            let object_matches_ontology = match target_ontology {
                None => true,
                Some(expected_ont) => {
                    let declared_prov = obj
                        .provenance
                        .get("ontology")
                        .or_else(|| obj.provenance.get("target_ontology"))
                        .or_else(|| obj.provenance.get("pinned_ontology"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    match declared_prov {
                        Some(declared) => declared.eq_ignore_ascii_case(expected_ont),
                        None => obj.source_uri.as_deref().is_some_and(|uri| {
                            uri.split('/')
                                .any(|seg| seg.trim().eq_ignore_ascii_case(expected_ont))
                        }),
                    }
                }
            };
            if !object_matches_ontology {
                continue;
            }
            any_matching_ontology_object = true;

            if !target_object_refs.is_empty() {
                let mut obj_tokens = BTreeSet::new();
                obj_tokens.insert(retrieved.id.to_string());
                obj_tokens.insert(retrieved.object_key.clone());
                obj_tokens.insert(retrieved.title.clone());
                if let Some((_, suffix)) = retrieved.object_key.rsplit_once(':') {
                    obj_tokens.insert(suffix.to_string());
                }
                collect_all_scalar_strings(&obj.provenance, 0, &mut obj_tokens);
                for target_ref in target_object_refs {
                    if obj_tokens.contains(target_ref) {
                        covered_packet_targets.insert(target_ref.clone());
                    }
                }
            }
        }

        let target_matched = target_object_refs
            .iter()
            .all(|target_ref| covered_packet_targets.contains(target_ref));

        if any_fresh_object && any_matching_ontology_object && target_matched {
            return Ok(Some((pkt.id, pkt.created_at)));
        }
        if any_fresh_object && !any_matching_ontology_object {
            blocker_codes.insert("ontology_read_ontology_mismatch".to_string());
        }
        if any_fresh_object && any_matching_ontology_object && !target_matched {
            blocker_codes.insert("ontology_read_target_mismatch".to_string());
        }
    }

    Ok(None)
}

fn check_governed_override(
    agent: &Agent,
    agent_version: Option<&AgentVersion>,
    task_grant: Option<&TaskGrant>,
    approval: Option<&Approval>,
    allow_policy_override: bool,
) -> Option<(String, String, Uuid, String)> {
    if let Some(appr) = approval
        && appr.status == "approved"
        && has_emergency_override(&appr.decision_payload)
    {
        return Some((
            "ontology_read_emergency_grant".to_string(),
            "emergency_grant".to_string(),
            appr.id,
            format!(
                "approved emergency ontology read override on approval {}",
                appr.id
            ),
        ));
    }
    if let Some(grant) = task_grant {
        if has_emergency_override(&grant.approval_policy)
            || has_emergency_override(&grant.connector_scope)
        {
            return Some((
                "ontology_read_emergency_grant".to_string(),
                "emergency_grant".to_string(),
                grant.id,
                format!(
                    "active emergency ontology read grant override on task grant {}",
                    grant.id
                ),
            ));
        }
        if allow_policy_override
            && (has_policy_override(&grant.approval_policy)
                || has_policy_override(&grant.connector_scope))
        {
            return Some((
                "ontology_read_policy_override".to_string(),
                "policy_override".to_string(),
                grant.id,
                format!(
                    "explicit policy override for ontology read-before-action on task grant {}",
                    grant.id
                ),
            ));
        }
    }
    if allow_policy_override
        && let Some(version) = agent_version
        && has_policy_override(&version.approval_policy)
    {
        return Some((
            "ontology_read_policy_override".to_string(),
            "policy_override".to_string(),
            version.id,
            format!(
                "explicit policy override for ontology read-before-action on agent version {}",
                version.id
            ),
        ));
    }
    if allow_policy_override && has_policy_override(&agent.tool_policy) {
        return Some((
            "ontology_read_policy_override".to_string(),
            "policy_override".to_string(),
            agent.id,
            format!(
                "explicit policy override for ontology read-before-action on agent {}",
                agent.id
            ),
        ));
    }
    None
}

pub(crate) fn has_static_ontology_read_override(policy: &Value) -> bool {
    has_policy_override(policy)
}

fn has_policy_override(policy: &Value) -> bool {
    policy
        .get("allow_ontology_write_without_prior_read")
        .and_then(Value::as_bool)
        == Some(true)
        || policy
            .get("ontology_read_before_action_override")
            .and_then(|obj| obj.get("enabled"))
            .and_then(Value::as_bool)
            == Some(true)
}

fn has_emergency_override(policy: &Value) -> bool {
    policy
        .get("emergency_ontology_read_override")
        .and_then(Value::as_bool)
        == Some(true)
        || policy
            .get("emergency_ontology_read_override")
            .and_then(|obj| obj.get("enabled"))
            .and_then(Value::as_bool)
            == Some(true)
}
