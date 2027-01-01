use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppError, AppState, McpServerRecord, Principal,
    canonical_json::jcs_string,
    deterministic_record_id,
    foundry_bridge::validate_governed_foundry_server,
    mcp_gateway::{StreamableHttpMcpTraceContext, call_streamable_http_mcp_tool},
    new_audit_log, project_session_event_to_loop, resolve_mcp_runtime_secrets,
    secrets::SecretValue,
    store_foundry_bridge_cursors::{FoundryBridgeCursorRecord, UpsertFoundryBridgeCursor},
};

pub(crate) const FOUNDRY_TOOL_INBOUND_LISTENER_DELIVERIES: &str =
    "ontology_inbound_listener_deliveries";
pub(crate) const FOUNDRY_TOOL_LIST_CHANGE_SUBSCRIPTIONS: &str =
    "ontology_list_change_subscriptions";

pub(crate) const FOUNDRY_BRIDGE_INGESTED_EVENT_TYPE: &str = "foundry.bridge.event";
const MAX_BRIDGE_BATCH_LIMIT: u32 = 100;
const DEFAULT_BRIDGE_BATCH_LIMIT: u32 = 50;
const MAX_TRIAGE_RECENT_ENTRIES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FoundryEventStreamKind {
    #[serde(alias = "InboundListeners")]
    InboundListeners,
    #[serde(alias = "subscribeChanges")]
    SubscribeChanges,
    #[serde(alias = "watchMachineryProcess")]
    WatchMachineryProcess,
}

impl FoundryEventStreamKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::InboundListeners => "inbound_listeners",
            Self::SubscribeChanges => "subscribe_changes",
            Self::WatchMachineryProcess => "watch_machinery_process",
        }
    }

    pub(crate) fn parse(raw: &str) -> Result<Self, AppError> {
        match raw.trim() {
            "inbound_listeners" | "InboundListeners" => Ok(Self::InboundListeners),
            "subscribe_changes" | "subscribeChanges" => Ok(Self::SubscribeChanges),
            "watch_machinery_process" | "watchMachineryProcess" => Ok(Self::WatchMachineryProcess),
            other => Err(AppError::bad_request(format!(
                "unsupported Foundry event stream_kind '{other}'; expected inbound_listeners, subscribe_changes, or watch_machinery_process"
            ))),
        }
    }

    pub(crate) fn default_mcp_tool(self) -> &'static str {
        match self {
            Self::InboundListeners => FOUNDRY_TOOL_INBOUND_LISTENER_DELIVERIES,
            Self::SubscribeChanges | Self::WatchMachineryProcess => {
                FOUNDRY_TOOL_LIST_CHANGE_SUBSCRIPTIONS
            }
        }
    }

    fn read_args(self, key: &str, limit: u32, cursor: &str) -> Value {
        let mut page = json!({"version":1});
        if !cursor.is_empty() {
            page["cursor"] = json!(cursor);
        }
        match self {
            Self::InboundListeners => json!({"listenerId":key,"limit":limit,"eventPage":page}),
            Self::SubscribeChanges | Self::WatchMachineryProcess => {
                page["subscriptionId"] = json!(key);
                page["streamKind"] = json!(self.as_str());
                page["limit"] = json!(limit);
                json!({"eventPage":page})
            }
        }
    }

    fn cursor_position(self, key: &str, cursor: &str) -> Option<u64> {
        let suffix = cursor.strip_prefix(&format!("v1:{}:{key}:", self.as_str()))?;
        let position: u64 = suffix.parse().ok()?;
        (suffix == position.to_string() && position <= i64::MAX as u64).then_some(position)
    }

    pub(crate) fn default_session_event_type(self) -> &'static str {
        match self {
            Self::InboundListeners => FOUNDRY_BRIDGE_INGESTED_EVENT_TYPE,
            Self::SubscribeChanges => crate::FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            Self::WatchMachineryProcess => crate::FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FoundryStateTransitionRule {
    pub(crate) field: String,
    #[serde(default)]
    pub(crate) from: Option<String>,
    #[serde(default)]
    pub(crate) to: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FoundryEventTriagePolicy {
    #[serde(default)]
    pub(crate) allowed_event_types: Vec<String>,
    #[serde(default)]
    pub(crate) allowed_object_types: Vec<String>,
    #[serde(default)]
    pub(crate) required_changed_fields: Vec<String>,
    #[serde(default)]
    pub(crate) required_state_transitions: Vec<FoundryStateTransitionRule>,
    #[serde(default)]
    pub(crate) min_priority: Option<u8>,
    #[serde(default = "default_true")]
    pub(crate) suppress_duplicates: bool,
    #[serde(default = "default_true")]
    pub(crate) suppress_unchanged_payload: bool,
    #[serde(default)]
    pub(crate) cooldown_secs: Option<u64>,
    #[serde(default)]
    pub(crate) cooldown_bypass_min_priority: Option<u8>,
}

fn default_true() -> bool {
    true
}

impl Default for FoundryEventTriagePolicy {
    fn default() -> Self {
        Self {
            allowed_event_types: Vec::new(),
            allowed_object_types: Vec::new(),
            required_changed_fields: Vec::new(),
            required_state_transitions: Vec::new(),
            min_priority: None,
            suppress_duplicates: true,
            suppress_unchanged_payload: true,
            cooldown_secs: None,
            cooldown_bypass_min_priority: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FoundryBridgeTriageVerdict {
    Dispatch,
    DroppedAllowlist,
    DroppedPredicate,
    DroppedDuplicate,
    DroppedUnchanged,
    DroppedCooldown,
    DroppedPriority,
}

impl FoundryBridgeTriageVerdict {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Dispatch => "dispatch",
            Self::DroppedAllowlist => "dropped_allowlist",
            Self::DroppedPredicate => "dropped_predicate",
            Self::DroppedDuplicate => "dropped_duplicate",
            Self::DroppedUnchanged => "dropped_unchanged",
            Self::DroppedCooldown => "dropped_cooldown",
            Self::DroppedPriority => "dropped_priority",
        }
    }

    pub(crate) fn is_dispatch(self) -> bool {
        self == Self::Dispatch
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct FoundryBridgeTriageState {
    #[serde(default)]
    pub(crate) recent_event_ids: VecDeque<String>,
    #[serde(default)]
    pub(crate) entity_last_payload_digest: BTreeMap<String, String>,
    #[serde(default)]
    pub(crate) entity_last_dispatched_at: BTreeMap<String, DateTime<Utc>>,
    // One poll uses a single timestamp, so timestamps alone cannot order dispatches.
    #[serde(default)]
    entity_dispatch_order: VecDeque<String>,
}

impl FoundryBridgeTriageState {
    pub(crate) fn from_value(value: &Value) -> Self {
        let mut state: Self = serde_json::from_value(value.clone()).unwrap_or_default();
        if state.entity_dispatch_order.is_empty() {
            // Older cursors evicted the two maps independently. Retain digest-only
            // entries as the oldest, then restore known dispatches in time order.
            let mut keys: Vec<_> = state.entity_last_dispatched_at.keys().cloned().collect();
            keys.extend(
                state
                    .entity_last_payload_digest
                    .keys()
                    .filter(|key| !state.entity_last_dispatched_at.contains_key(*key))
                    .cloned(),
            );
            keys.sort_by_key(|key| state.entity_last_dispatched_at.get(key).copied());
            state.entity_dispatch_order = keys.into();
        }
        state.trim_entities();
        state
    }

    pub(crate) fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|_| json!({}))
    }

    // A replay is an observed ID but not a new dispatch. Recording it as one
    // would restart the cooldown and suppress the next genuinely new event.
    pub(crate) fn record_outcome(
        &mut self,
        outcome: &FoundryEventTriageOutcome,
        at: DateTime<Utc>,
    ) {
        self.record_event_id(&outcome.event_id);
        if outcome.verdict.is_dispatch() {
            self.record_entity_dispatch(&outcome.entity_key, outcome.payload_digest.clone(), at);
        }
    }

    fn record_event_id(&mut self, event_id: &str) {
        if self
            .recent_event_ids
            .iter()
            .any(|existing| existing == event_id)
        {
            return;
        }
        self.recent_event_ids.push_back(event_id.to_string());
        while self.recent_event_ids.len() > MAX_TRIAGE_RECENT_ENTRIES {
            self.recent_event_ids.pop_front();
        }
    }

    fn record_entity_dispatch(&mut self, entity_key: &str, digest: String, at: DateTime<Utc>) {
        self.entity_dispatch_order.retain(|key| key != entity_key);
        self.entity_dispatch_order.push_back(entity_key.to_string());
        self.entity_last_payload_digest
            .insert(entity_key.to_string(), digest);
        self.entity_last_dispatched_at
            .insert(entity_key.to_string(), at);
        self.trim_entities();
    }

    fn trim_entities(&mut self) {
        while self.entity_dispatch_order.len() > MAX_TRIAGE_RECENT_ENTRIES {
            if let Some(oldest) = self.entity_dispatch_order.pop_front() {
                self.entity_last_payload_digest.remove(&oldest);
                self.entity_last_dispatched_at.remove(&oldest);
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct NormalizedFoundryStreamEvent {
    pub(crate) event_id: String,
    pub(crate) event_type: String,
    pub(crate) object_type: Option<String>,
    pub(crate) object_id: Option<String>,
    pub(crate) cursor: Option<String>,
    pub(crate) priority: u8,
    pub(crate) changed_fields: Vec<String>,
    pub(crate) before: Option<Value>,
    pub(crate) after: Option<Value>,
    pub(crate) payload: Value,
    // Preserve the original envelope for session readback when the provider
    // does not supply a separate business payload.
    #[serde(default)]
    pub(crate) payload_is_envelope: bool,
}

impl NormalizedFoundryStreamEvent {
    fn matches_object_types(&self, allowed: &[String]) -> bool {
        let matches = |name: &str| allowed.iter().any(|a| a.trim().eq_ignore_ascii_case(name));
        if self.event_type == "ontology_changes"
            && self.payload["schema_version"] == crate::FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION
        {
            // A subscription wake covers a commit window, potentially for many
            // types, rather than one object in the outer transport envelope.
            return self.payload["types"]
                .as_array()
                .is_some_and(|types| types.iter().filter_map(Value::as_str).any(matches))
                || self.payload["geofence_transitions"]
                    .as_array()
                    .is_some_and(|entries| {
                        entries
                            .iter()
                            .filter_map(|entry| entry["object"]["type"].as_str())
                            .any(matches)
                    });
        }
        self.object_type.as_deref().is_some_and(matches)
    }

    pub(crate) fn entity_key(&self) -> String {
        match (&self.object_type, &self.object_id) {
            (Some(ot), Some(oid)) => format!("{ot}:{oid}"),
            (Some(ot), None) => format!("{ot}:*"),
            (None, Some(oid)) => format!("*:{oid}"),
            (None, None) => format!("event:{}", self.event_type),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryEventTriageOutcome {
    pub(crate) event_id: String,
    pub(crate) event_type: String,
    pub(crate) entity_key: String,
    pub(crate) verdict: FoundryBridgeTriageVerdict,
    pub(crate) reason: String,
    pub(crate) payload_digest: String,
    pub(crate) cursor: Option<String>,
    pub(crate) llm_calls_made: u64,
    pub(crate) budget_reservations_made: u64,
}

pub(crate) fn canonical_foundry_event_digest(event: &NormalizedFoundryStreamEvent) -> String {
    let mut semantic = json!({
        "event_type": event.event_type,
        "object_type": event.object_type,
        "object_id": event.object_id,
        "changed_fields": event.changed_fields,
        "before": event.before,
        "after": event.after,
        "payload": event.payload,
    });
    if event.payload_is_envelope {
        remove_envelope_metadata(&mut semantic["payload"]);
    }
    let serialized = jcs_string(&semantic);
    let digest = Sha256::digest(serialized.as_bytes());
    hex::encode(digest)
}

// Only the envelope owns these transport keys. Explicit payloads, snapshots
// and nested business values (including arrays) are opaque.
fn remove_envelope_metadata(envelope: &mut Value) {
    if let Some(map) = envelope.as_object_mut() {
        for key in [
            "event_id",
            "eventId",
            "delivery_id",
            "deliveryId",
            "delivered_at",
            "delivery_timestamp",
            "polled_at",
            "received_at",
            "poll_seq",
            "request_id",
            "cursor",
            "seq",
            "offset",
        ] {
            map.remove(key);
        }
    }
}

fn extract_changed_fields(
    explicit_fields: &[String],
    before: Option<&Value>,
    after: Option<&Value>,
) -> HashSet<String> {
    let mut changed: HashSet<String> = explicit_fields
        .iter()
        .map(|field| field.trim().to_string())
        .filter(|field| !field.is_empty())
        .collect();
    if let (Some(Value::Object(before_map)), Some(Value::Object(after_map))) = (before, after) {
        for (key, after_val) in after_map {
            if before_map.get(key) != Some(after_val) {
                changed.insert(key.clone());
            }
        }
        for key in before_map.keys() {
            if !after_map.contains_key(key) {
                changed.insert(key.clone());
            }
        }
    }
    changed
}

fn scalar_string_value(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn matches_state_transition(
    rule: &FoundryStateTransitionRule,
    event: &NormalizedFoundryStreamEvent,
) -> bool {
    let field = rule.field.trim();
    if field.is_empty() {
        return false;
    }
    let before_val = event
        .before
        .as_ref()
        .and_then(|v| v.get(field))
        .or_else(|| event.payload.get("previous_state"))
        .or_else(|| event.payload.get("from_state"));
    let after_val = event
        .after
        .as_ref()
        .and_then(|v| v.get(field))
        .or_else(|| event.payload.get("new_state"))
        .or_else(|| event.payload.get("to_state"))
        .or_else(|| event.payload.get(field));

    let before_str = scalar_string_value(before_val);
    let after_str = scalar_string_value(after_val);
    let Some(after_str) = after_str else {
        return false;
    };
    if before_str.as_deref() == Some(after_str.as_str()) {
        return false;
    }
    if let Some(expected_from) = rule
        .from
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && before_str.as_deref() != Some(expected_from)
    {
        return false;
    }
    if !rule.to.is_empty() && !rule.to.iter().any(|target| target.trim() == after_str) {
        return false;
    }
    true
}

/// Pure-Rust, zero-LLM, zero-budget-reservation deterministic triage stage.
/// Evaluates allowlist, object-type, field-change, state-transition, priority,
/// duplicate-event, unchanged-payload, and entity cooldown rules before any
/// session wake or model turn can be scheduled.
pub(crate) fn evaluate_foundry_event_triage(
    event: &NormalizedFoundryStreamEvent,
    policy: &FoundryEventTriagePolicy,
    state: &FoundryBridgeTriageState,
    now: DateTime<Utc>,
) -> FoundryEventTriageOutcome {
    let entity_key = event.entity_key();
    let payload_digest = canonical_foundry_event_digest(event);

    let make_outcome =
        |verdict: FoundryBridgeTriageVerdict, reason: String| FoundryEventTriageOutcome {
            event_id: event.event_id.clone(),
            event_type: event.event_type.clone(),
            entity_key: entity_key.clone(),
            verdict,
            reason,
            payload_digest: payload_digest.clone(),
            cursor: event.cursor.clone(),
            llm_calls_made: 0,
            budget_reservations_made: 0,
        };

    // 1. Event-type allowlist
    if !policy.allowed_event_types.is_empty() {
        let allowed = policy
            .allowed_event_types
            .iter()
            .any(|candidate| candidate.trim().eq_ignore_ascii_case(&event.event_type));
        if !allowed {
            return make_outcome(
                FoundryBridgeTriageVerdict::DroppedAllowlist,
                format!(
                    "event_type '{}' is not in allowed_event_types",
                    event.event_type
                ),
            );
        }
    }

    // 2. Object-type predicate
    if !policy.allowed_object_types.is_empty()
        && !event.matches_object_types(&policy.allowed_object_types)
    {
        return make_outcome(
            FoundryBridgeTriageVerdict::DroppedPredicate,
            "no event object type matches allowed_object_types".to_string(),
        );
    }

    // 3. Duplicate event ID suppression
    if policy.suppress_duplicates
        && state
            .recent_event_ids
            .iter()
            .any(|seen| seen == &event.event_id)
    {
        return make_outcome(
            FoundryBridgeTriageVerdict::DroppedDuplicate,
            format!("event_id '{}' already triaged", event.event_id),
        );
    }

    // 4. Priority threshold
    if let Some(min_priority) = policy.min_priority
        && event.priority < min_priority
    {
        return make_outcome(
            FoundryBridgeTriageVerdict::DroppedPriority,
            format!(
                "event priority {} is below minimum threshold {}",
                event.priority, min_priority
            ),
        );
    }

    // 5. Unchanged payload suppression (before == after or identical canonical digest for entity)
    if policy.suppress_unchanged_payload {
        if let (Some(before), Some(after)) = (&event.before, &event.after)
            && before == after
        {
            return make_outcome(
                FoundryBridgeTriageVerdict::DroppedUnchanged,
                "event before and after snapshots are identical".to_string(),
            );
        }
        if state
            .entity_last_payload_digest
            .get(&entity_key)
            .is_some_and(|last_digest| last_digest == &payload_digest)
        {
            return make_outcome(
                FoundryBridgeTriageVerdict::DroppedUnchanged,
                format!("canonical payload digest unchanged for entity '{entity_key}'"),
            );
        }
    }

    // 6. Field-change predicate
    if !policy.required_changed_fields.is_empty() {
        let changed = extract_changed_fields(
            &event.changed_fields,
            event.before.as_ref(),
            event.after.as_ref(),
        );
        let matched = policy
            .required_changed_fields
            .iter()
            .any(|required| changed.contains(required.trim()));
        if !matched {
            return make_outcome(
                FoundryBridgeTriageVerdict::DroppedPredicate,
                "event did not modify any required_changed_fields".to_string(),
            );
        }
    }

    // 7. State-transition predicate
    if !policy.required_state_transitions.is_empty() {
        let matched = policy
            .required_state_transitions
            .iter()
            .any(|rule| matches_state_transition(rule, event));
        if !matched {
            return make_outcome(
                FoundryBridgeTriageVerdict::DroppedPredicate,
                "event did not match any required_state_transitions".to_string(),
            );
        }
    }

    // 8. Cooldown suppression
    if let Some(cooldown_secs) = policy.cooldown_secs
        && cooldown_secs > 0
    {
        let bypassed = policy
            .cooldown_bypass_min_priority
            .is_some_and(|threshold| event.priority >= threshold);
        if !bypassed && let Some(last_dispatched) = state.entity_last_dispatched_at.get(&entity_key)
        {
            let elapsed = now.signed_duration_since(*last_dispatched).num_seconds();
            if elapsed >= 0 && (elapsed as u64) < cooldown_secs {
                return make_outcome(
                    FoundryBridgeTriageVerdict::DroppedCooldown,
                    format!(
                        "entity '{entity_key}' is within {cooldown_secs}s cooldown window ({elapsed}s elapsed)"
                    ),
                );
            }
        }
    }

    // Dispatch is provisional until the store has resolved idempotency.
    make_outcome(
        FoundryBridgeTriageVerdict::Dispatch,
        "event matched pre-LLM deterministic triage policy".to_string(),
    )
}

#[derive(Debug, Default)]
pub(crate) struct FoundryBridgeTriageMetrics {
    total_polled: AtomicU64,
    total_dispatched: AtomicU64,
    total_dropped: AtomicU64,
    dropped_allowlist: AtomicU64,
    dropped_predicate: AtomicU64,
    dropped_duplicate: AtomicU64,
    dropped_unchanged: AtomicU64,
    dropped_cooldown: AtomicU64,
    dropped_priority: AtomicU64,
    cursor_advances: AtomicU64,
    cursor_holds_degraded: AtomicU64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FoundryBridgeTriageMetricsSnapshot {
    pub(crate) total_polled: u64,
    pub(crate) total_dispatched: u64,
    pub(crate) total_dropped: u64,
    pub(crate) zero_llm_triage_savings: u64,
    pub(crate) dropped_allowlist: u64,
    pub(crate) dropped_predicate: u64,
    pub(crate) dropped_duplicate: u64,
    pub(crate) dropped_unchanged: u64,
    pub(crate) dropped_cooldown: u64,
    pub(crate) dropped_priority: u64,
    pub(crate) cursor_advances: u64,
    pub(crate) cursor_holds_degraded: u64,
}

impl FoundryBridgeTriageMetrics {
    pub(crate) fn record_verdict(&self, verdict: FoundryBridgeTriageVerdict) {
        self.total_polled.fetch_add(1, Ordering::Relaxed);
        match verdict {
            FoundryBridgeTriageVerdict::Dispatch => {
                self.total_dispatched.fetch_add(1, Ordering::Relaxed);
            }
            FoundryBridgeTriageVerdict::DroppedAllowlist => {
                self.total_dropped.fetch_add(1, Ordering::Relaxed);
                self.dropped_allowlist.fetch_add(1, Ordering::Relaxed);
            }
            FoundryBridgeTriageVerdict::DroppedPredicate => {
                self.total_dropped.fetch_add(1, Ordering::Relaxed);
                self.dropped_predicate.fetch_add(1, Ordering::Relaxed);
            }
            FoundryBridgeTriageVerdict::DroppedDuplicate => {
                self.total_dropped.fetch_add(1, Ordering::Relaxed);
                self.dropped_duplicate.fetch_add(1, Ordering::Relaxed);
            }
            FoundryBridgeTriageVerdict::DroppedUnchanged => {
                self.total_dropped.fetch_add(1, Ordering::Relaxed);
                self.dropped_unchanged.fetch_add(1, Ordering::Relaxed);
            }
            FoundryBridgeTriageVerdict::DroppedCooldown => {
                self.total_dropped.fetch_add(1, Ordering::Relaxed);
                self.dropped_cooldown.fetch_add(1, Ordering::Relaxed);
            }
            FoundryBridgeTriageVerdict::DroppedPriority => {
                self.total_dropped.fetch_add(1, Ordering::Relaxed);
                self.dropped_priority.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn record_cursor_advance(&self) {
        self.cursor_advances.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_cursor_hold_degraded(&self) {
        self.cursor_holds_degraded.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> FoundryBridgeTriageMetricsSnapshot {
        let total_dropped = self.total_dropped.load(Ordering::Relaxed);
        FoundryBridgeTriageMetricsSnapshot {
            total_polled: self.total_polled.load(Ordering::Relaxed),
            total_dispatched: self.total_dispatched.load(Ordering::Relaxed),
            total_dropped,
            zero_llm_triage_savings: total_dropped,
            dropped_allowlist: self.dropped_allowlist.load(Ordering::Relaxed),
            dropped_predicate: self.dropped_predicate.load(Ordering::Relaxed),
            dropped_duplicate: self.dropped_duplicate.load(Ordering::Relaxed),
            dropped_unchanged: self.dropped_unchanged.load(Ordering::Relaxed),
            dropped_cooldown: self.dropped_cooldown.load(Ordering::Relaxed),
            dropped_priority: self.dropped_priority.load(Ordering::Relaxed),
            cursor_advances: self.cursor_advances.load(Ordering::Relaxed),
            cursor_holds_degraded: self.cursor_holds_degraded.load(Ordering::Relaxed),
        }
    }
}

pub(crate) fn global_foundry_bridge_triage_metrics() -> &'static FoundryBridgeTriageMetrics {
    static METRICS: OnceLock<FoundryBridgeTriageMetrics> = OnceLock::new();
    METRICS.get_or_init(FoundryBridgeTriageMetrics::default)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IngestFoundryBridgeEventsRequest {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) session_id: Uuid,
    pub(crate) stream_kind: FoundryEventStreamKind,
    pub(crate) stream_key: String,
    #[serde(default)]
    pub(crate) tool_name: Option<String>,
    #[serde(default)]
    pub(crate) initial_cursor: Option<String>,
    #[serde(default)]
    pub(crate) limit: Option<u32>,
    #[serde(default)]
    pub(crate) stream_params: Option<Value>,
    #[serde(default)]
    pub(crate) triage_policy: FoundryEventTriagePolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryBridgeIngestResult {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server_name: String,
    pub(crate) session_id: Uuid,
    pub(crate) stream_kind: FoundryEventStreamKind,
    pub(crate) stream_key: String,
    pub(crate) tool_name: String,
    pub(crate) cursor_before: String,
    pub(crate) cursor_after: String,
    pub(crate) cursor_advanced: bool,
    pub(crate) degraded_read: bool,
    pub(crate) fetched_count: usize,
    pub(crate) dispatched_count: usize,
    pub(crate) dropped_count: usize,
    pub(crate) llm_calls_made: u64,
    pub(crate) budget_reservations_made: u64,
    pub(crate) triage_breakdown: HashMap<String, usize>,
    pub(crate) dispatched_event_ids: Vec<Uuid>,
    pub(crate) outcomes: Vec<FoundryEventTriageOutcome>,
    pub(crate) cursor_record: Option<FoundryBridgeCursorRecord>,
    pub(crate) ingested_at: DateTime<Utc>,
}

fn parse_priority_from_value(item: &Value) -> u8 {
    if let Some(num) = item.get("priority").and_then(Value::as_u64) {
        return num.min(100) as u8;
    }
    let severity = item
        .get("severity")
        .or_else(|| item.get("priority"))
        .and_then(Value::as_str)
        .unwrap_or("normal")
        .trim()
        .to_ascii_lowercase();
    match severity.as_str() {
        "critical" | "urgent" | "p0" => 100,
        "high" | "p1" => 75,
        "normal" | "medium" | "p2" => 50,
        "low" | "p3" => 25,
        "info" | "debug" | "noise" | "p4" => 10,
        _ => 50,
    }
}

fn extract_string_field(obj: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(val) = obj.get(*key) {
            if let Some(s) = val.as_str() {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            } else if let Some(n) = val.as_i64() {
                return Some(n.to_string());
            } else if let Some(n) = val.as_u64() {
                return Some(n.to_string());
            }
        }
    }
    None
}

fn degraded_page(obj: &Value) -> bool {
    obj.get("degraded")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || obj
            .get("truncated")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        || obj.get("partial").and_then(Value::as_bool).unwrap_or(false)
        || obj
            .get("incomplete")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        || obj.get("status").and_then(Value::as_str).is_some_and(|s| {
            matches!(
                s.trim().to_ascii_lowercase().as_str(),
                "degraded" | "partial" | "error" | "failed"
            )
        })
}

fn normalize_foundry_stream_events(
    stream_kind: FoundryEventStreamKind,
    raw_items: &[Value],
) -> Result<Vec<NormalizedFoundryStreamEvent>, AppError> {
    let mut normalized = Vec::with_capacity(raw_items.len());
    for (idx, item) in raw_items.iter().enumerate() {
        let Some(item_obj) = item.as_object() else {
            return Err(AppError::bad_gateway(format!(
                "Foundry bridge stream item #{idx} is not a JSON object"
            )));
        };
        let event_type = extract_string_field(
            item_obj,
            &["event_type", "eventType", "type", "event", "kind"],
        )
        .unwrap_or_else(|| stream_kind.as_str().to_string());
        let object_type = extract_string_field(
            item_obj,
            &["object_type", "objectType", "entityType", "processType"],
        )
        .or_else(|| {
            item_obj
                .get("object")
                .and_then(Value::as_object)
                .and_then(|o| extract_string_field(o, &["type", "objectType"]))
        });
        let object_id = extract_string_field(
            item_obj,
            &["object_id", "objectId", "entityId", "processId"],
        )
        .or_else(|| {
            item_obj
                .get("object")
                .and_then(Value::as_object)
                .and_then(|o| extract_string_field(o, &["id", "objectId"]))
        });
        let item_cursor =
            extract_string_field(item_obj, &["cursor", "seq", "commit", "offset", "version"]);
        let event_id = extract_string_field(
            item_obj,
            &["event_id", "eventId", "delivery_id", "deliveryId", "id"],
        )
        .unwrap_or_else(|| {
            let mut fallback_seed = json!({
                "idx": idx,
                "cursor": item_cursor,
                "event_type": event_type,
                "object_type": object_type,
                "object_id": object_id,
                "item": item,
            });
            remove_envelope_metadata(&mut fallback_seed["item"]);
            let digest = Sha256::digest(jcs_string(&fallback_seed).as_bytes());
            format!("evt-{}", &hex::encode(digest)[..24])
        });
        let changed_fields = item_obj
            .get("changed_fields")
            .or_else(|| item_obj.get("changedFields"))
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let before = item_obj
            .get("before")
            .or_else(|| item_obj.get("previous"))
            .cloned();
        let after = item_obj
            .get("after")
            .or_else(|| item_obj.get("current"))
            .cloned();
        let payload = item_obj
            .get("payload")
            .cloned()
            .unwrap_or_else(|| item.clone());

        normalized.push(NormalizedFoundryStreamEvent {
            event_id,
            event_type,
            object_type,
            object_id,
            cursor: item_cursor,
            priority: parse_priority_from_value(item),
            changed_fields,
            before,
            after,
            payload,
            payload_is_envelope: !item_obj.contains_key("payload"),
        });
    }

    Ok(normalized)
}

// A page is an atomic validation unit. Never append the valid prefix of an
// invalid page, and never use a batch watermark beyond its last durable event.
fn validate_event_page(
    kind: FoundryEventStreamKind,
    key: &str,
    limit: u32,
    cursor_before: &str,
    page: &Value,
) -> Result<(Vec<NormalizedFoundryStreamEvent>, String), AppError> {
    let invalid = || AppError::bad_gateway("invalid or mismatched Foundry event page");
    if page["schemaVersion"] != "foundry_event_page.v1"
        || page["streamKind"] != kind.as_str()
        || page["streamKey"] != key
    {
        return Err(invalid());
    }
    let items = page["events"].as_array().ok_or_else(invalid)?;
    let has_more = page["hasMore"].as_bool().ok_or_else(invalid)?;
    if items.len() > limit as usize || (has_more && items.is_empty()) {
        return Err(invalid());
    }
    let mut events = normalize_foundry_stream_events(kind, items)?;
    let mut previous = kind.cursor_position(key, cursor_before);
    let mut seen = HashSet::new();
    let mut last = cursor_before;
    for (event, raw) in events.iter_mut().zip(items) {
        let cursor = raw["cursor"].as_str().ok_or_else(invalid)?;
        let position = kind.cursor_position(key, cursor).ok_or_else(invalid)?;
        if previous.is_some_and(|p| position <= p)
            || event.cursor.as_deref() != Some(cursor)
            || raw["eventId"] != event.event_id
            || raw["eventType"] != event.event_type
            || !seen.insert(&event.event_id)
            || !raw["payload"].is_object()
        {
            return Err(invalid());
        }
        let payload = &event.payload;
        match kind {
            FoundryEventStreamKind::InboundListeners => {
                if event.event_type != "inbound_delivery"
                    || event.event_id.encode_utf16().count() > 200
                    || event.event_id.chars().any(char::is_control)
                    || payload["listenerId"] != key
                    || payload["deliveryId"] != event.event_id
                    || !matches!(
                        payload["state"].as_str(),
                        Some("accepted" | "enqueued" | "rejected" | "dead_letter")
                    )
                {
                    return Err(invalid());
                }
            }
            FoundryEventStreamKind::SubscribeChanges
            | FoundryEventStreamKind::WatchMachineryProcess => {
                if payload["subscription"] != key
                    || payload["event"] != event.event_type
                    || payload["commits"]["after"].as_str() != cursor.rsplit(':').next()
                    || payload["request_id"] != format!("subscription:{key}:{position}")
                {
                    return Err(invalid());
                }
                crate::validate_and_canonicalize_foundry_change_wake(
                    kind.default_session_event_type(),
                    payload,
                    Some(&event.event_id),
                    None,
                )
                .map_err(|_| invalid())?;
                // Use the same object identity as the validated push payload.
                // A subscription has no single object, and a watch always does.
                let object = &payload["object"];
                if raw.get("objectType").is_some_and(|v| v != &object["type"])
                    || raw.get("objectId").is_some_and(|v| v != &object["id"])
                {
                    return Err(invalid());
                }
                event.object_type = object["type"].as_str().map(str::to_owned);
                event.object_id = object["id"].as_str().map(str::to_owned);
            }
        }
        previous = Some(position);
        last = cursor;
    }
    if page["nextCursor"] != last {
        return Err(invalid());
    }
    Ok((events, last.to_owned()))
}

pub(crate) async fn ingest_foundry_bridge_events(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: IngestFoundryBridgeEventsRequest,
) -> Result<FoundryBridgeIngestResult, AppError> {
    let stream_key = Uuid::parse_str(&input.stream_key)
        .map_err(|_| {
            AppError::bad_request("stream_key must be a subscription, watch or listener UUID")
        })?
        .to_string();
    let tool_name = input.stream_kind.default_mcp_tool().to_string();
    if input
        .tool_name
        .as_deref()
        .is_some_and(|name| name != tool_name)
        || input
            .stream_params
            .as_ref()
            .is_some_and(|params| !params.as_object().is_some_and(Map::is_empty))
    {
        return Err(AppError::bad_request(
            "native Foundry reads require the matching read-only tool and no stream_params",
        ));
    }
    crate::readonly_wake::ensure_not_bridge(&principal.subject_id)?;
    if principal.roles.contains(&crate::Role::ReadonlyWake) {
        return Err(AppError::forbidden("bound ontology change required"));
    }
    if input.stream_kind != FoundryEventStreamKind::InboundListeners {
        crate::authorize_foundry_change_wake_ingress(principal)?;
    }
    // The native page carries no field snapshots or change set, and a
    // delivery receipt describes a listener rather than a business object.
    // Reject unsupported filters before polling or committing any cursor.
    let policy = &input.triage_policy;
    if !policy.required_changed_fields.is_empty() || !policy.required_state_transitions.is_empty() {
        return Err(AppError::bad_request(
            "native Foundry event pages do not supply changed fields or state transitions",
        ));
    }
    if input.stream_kind == FoundryEventStreamKind::InboundListeners
        && !policy.allowed_object_types.is_empty()
    {
        return Err(AppError::bad_request(
            "inbound listener receipts do not supply object types",
        ));
    }
    let limit = input
        .limit
        .unwrap_or(DEFAULT_BRIDGE_BATCH_LIMIT)
        .clamp(1, MAX_BRIDGE_BATCH_LIMIT);

    // Ensure session exists, belongs to current tenant, and is not a locked readonly_wake session.
    let _session = state.get_session(input.session_id).await?;
    crate::readonly_wake::ensure_ordinary_session(state, input.session_id).await?;
    let server_cfg = validate_governed_foundry_server(server, &tool_name)?;
    let annotations =
        crate::mcp_gateway::discovered_tool_annotations_from_server(server, &tool_name);
    if crate::mcp_gateway::is_ontology_mutating_mcp_tool(&tool_name, annotations.as_ref(), true) {
        return Err(AppError::forbidden(
            "Foundry event reads require a read-only MCP tool",
        ));
    }
    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);

    let existing_cursor = state
        .get_foundry_bridge_cursor(
            server.id,
            input.stream_kind.as_str(),
            &stream_key,
            input.session_id,
        )
        .await?;
    let expected_revision = existing_cursor.as_ref().map(|record| record.revision);
    let cursor_before = existing_cursor
        .as_ref()
        .map(|record| record.cursor_value.clone())
        .or(input.initial_cursor)
        .unwrap_or_default();
    if !cursor_before.is_empty()
        && input
            .stream_kind
            .cursor_position(&stream_key, &cursor_before)
            .is_none()
    {
        return Err(AppError::bad_request(
            "cursor must be a v1 cursor for this Foundry stream",
        ));
    }
    let mut triage_state = existing_cursor
        .as_ref()
        .map(|record| FoundryBridgeTriageState::from_value(&record.triage_state))
        .unwrap_or_default();

    let rpc_args = input
        .stream_kind
        .read_args(&stream_key, limit, &cursor_before);
    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: Some(input.session_id),
        tool_call_id: None,
    };
    let response = call_streamable_http_mcp_tool(
        server_cfg,
        &tool_name,
        &rpc_args,
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;

    let now = Utc::now();

    // Fail-closed cursor rule: NEVER advance cursor on degraded/truncated/partial reads!
    if degraded_page(&response.result) {
        global_foundry_bridge_triage_metrics().record_cursor_hold_degraded();
        return Ok(FoundryBridgeIngestResult {
            mcp_server_id: server.id,
            mcp_server_name: server.name.clone(),
            session_id: input.session_id,
            stream_kind: input.stream_kind,
            stream_key,
            tool_name,
            cursor_before: cursor_before.clone(),
            cursor_after: cursor_before,
            cursor_advanced: false,
            degraded_read: true,
            fetched_count: response.result["events"].as_array().map_or(0, Vec::len),
            dispatched_count: 0,
            dropped_count: 0,
            llm_calls_made: 0,
            budget_reservations_made: 0,
            triage_breakdown: HashMap::new(),
            dispatched_event_ids: Vec::new(),
            outcomes: Vec::new(),
            cursor_record: existing_cursor,
            ingested_at: now,
        });
    }

    let (events, committed_cursor) = validate_event_page(
        input.stream_kind,
        &stream_key,
        limit,
        &cursor_before,
        &response.result,
    )?;
    let fetched_count = events.len();
    let mut dispatched_count = 0usize;
    let mut dropped_count = 0usize;
    let mut triage_breakdown: HashMap<String, usize> = HashMap::new();
    let mut dispatched_event_ids = Vec::new();
    let mut outcomes = Vec::with_capacity(fetched_count);
    let mut last_event_id: Option<String> = None;
    let mut last_event_digest: Option<String> = None;
    let mut last_verdict: Option<String> = None;
    let mut last_accepted_at: Option<DateTime<Utc>> = None;

    for event in &events {
        let mut outcome = evaluate_foundry_event_triage(event, policy, &triage_state, now);

        if outcome.verdict.is_dispatch() {
            let (stored, replayed) =
                if input.stream_kind == FoundryEventStreamKind::InboundListeners {
                    let deterministic_event_id = deterministic_record_id(
                        input.session_id,
                        "foundry-bridge-stream-event-v1",
                        &[
                            server.id.to_string().as_str(),
                            input.stream_kind.as_str(),
                            stream_key.as_str(),
                            event.event_id.as_str(),
                        ],
                    );
                    let event_payload = json!({
                        "source_system": "mdn-foundry",
                        "mcp_server_id": server.id,
                        "stream_kind": input.stream_kind.as_str(),
                        "stream_key": stream_key,
                        "external_event_id": event.event_id,
                        "external_event_type": event.event_type,
                        "object_type": event.object_type,
                        "object_id": event.object_id,
                        "cursor": event.cursor,
                        "priority": event.priority,
                        "changed_fields": event.changed_fields,
                        "payload_digest": outcome.payload_digest,
                        "triage_verdict": outcome.verdict.as_str(),
                        "payload": event.payload,
                    });
                    state
                        .append_event_once_with_replay(
                            deterministic_event_id,
                            "system",
                            Some(server.id),
                            input.session_id,
                            input.stream_kind.default_session_event_type(),
                            event_payload,
                        )
                        .await?
                } else {
                    // The same change can arrive by push and pull. Share the existing
                    // wake identity, audit transaction and replay projection repair.
                    crate::append_incoming_session_event_with_idempotency(
                        state,
                        input.session_id,
                        crate::IncomingSessionEvent {
                            event_type: input.stream_kind.default_session_event_type().to_string(),
                            payload: event.payload.clone(),
                        },
                        Some(&event.event_id),
                        None,
                        Some(principal),
                    )
                    .await?
                };
            if !replayed || crate::session_accepts_worker_execution(state, input.session_id).await?
            {
                project_session_event_to_loop(state, &stored).await?;
            }
            if replayed {
                outcome.verdict = FoundryBridgeTriageVerdict::DroppedDuplicate;
                outcome.reason = "event already accepted by this session".into();
            } else {
                dispatched_event_ids.push(stored.id);
                dispatched_count += 1;
                last_accepted_at = Some(now);
            }
        }
        if !outcome.verdict.is_dispatch() {
            dropped_count += 1;
        }

        triage_state.record_outcome(&outcome, now);
        global_foundry_bridge_triage_metrics().record_verdict(outcome.verdict);
        *triage_breakdown
            .entry(outcome.verdict.as_str().to_string())
            .or_default() += 1;
        last_event_id = Some(outcome.event_id.clone());
        last_event_digest = Some(outcome.payload_digest.clone());
        last_verdict = Some(outcome.verdict.as_str().to_string());
        outcomes.push(outcome);
    }

    let cursor_advanced = committed_cursor != cursor_before;
    let should_persist = cursor_advanced || fetched_count > 0 || existing_cursor.is_none();
    let cursor_record = if should_persist {
        let saved = state
            .upsert_foundry_bridge_cursor(UpsertFoundryBridgeCursor {
                mcp_server_id: server.id,
                stream_kind: input.stream_kind.as_str().to_string(),
                stream_key: stream_key.clone(),
                session_id: input.session_id,
                cursor_value: committed_cursor.clone(),
                expected_revision,
                last_event_id,
                last_event_digest,
                last_triage_verdict: last_verdict,
                dispatched_delta: dispatched_count as i64,
                dropped_delta: dropped_count as i64,
                last_accepted_at,
                last_polled_at: Some(now),
                triage_state: triage_state.to_value(),
            })
            .await?;
        if cursor_advanced {
            global_foundry_bridge_triage_metrics().record_cursor_advance();
        }
        Some(saved)
    } else {
        existing_cursor
    };

    state
        .append_audit_log(new_audit_log(
            Some(input.session_id),
            "user",
            None,
            "foundry.bridge_events_ingested",
            "foundry_bridge_cursor",
            cursor_record.as_ref().map(|r| r.id),
            json!({
                "subject": principal.subject_id,
                "mcp_server_id": server.id,
                "stream_kind": input.stream_kind.as_str(),
                "stream_key": stream_key,
                "tool_name": tool_name,
                "cursor_before": cursor_before,
                "cursor_after": committed_cursor,
                "cursor_advanced": cursor_advanced,
                "fetched_count": fetched_count,
                "dispatched_count": dispatched_count,
                "dropped_count": dropped_count,
                "triage_breakdown": triage_breakdown,
            }),
        ))
        .await?;

    Ok(FoundryBridgeIngestResult {
        mcp_server_id: server.id,
        mcp_server_name: server.name.clone(),
        session_id: input.session_id,
        stream_kind: input.stream_kind,
        stream_key,
        tool_name,
        cursor_before,
        cursor_after: committed_cursor,
        cursor_advanced,
        degraded_read: false,
        fetched_count,
        dispatched_count,
        dropped_count,
        llm_calls_made: 0,
        budget_reservations_made: 0,
        triage_breakdown,
        dispatched_event_ids,
        outcomes,
        cursor_record,
        ingested_at: now,
    })
}

#[cfg(test)]
mod triage_tests {
    use super::*;

    #[test]
    fn wave2_a4_event_stream_tools_are_reads_and_subscription_creation_is_not() {
        for kind in [
            FoundryEventStreamKind::SubscribeChanges,
            FoundryEventStreamKind::WatchMachineryProcess,
            FoundryEventStreamKind::InboundListeners,
        ] {
            let name = kind.default_mcp_tool();
            assert!(!crate::mcp_gateway::is_ontology_mutating_mcp_tool(
                name, None, true
            ));
            assert!(crate::mcp_gateway::is_ontology_mutating_mcp_tool(
                name,
                Some(&json!({"readOnlyHint":false})),
                true
            ));
        }
        for name in [
            "subscribe_changes",
            "ontology_subscribe_changes",
            "watch_machinery_process",
            "ontology_watch_machinery_process",
        ] {
            assert!(crate::mcp_gateway::is_ontology_mutating_mcp_tool(
                name, None, true
            ));
        }
    }

    #[test]
    fn wave2_a4_event_page_rejects_invalid_anchors_order_and_source_binding() {
        let kind = FoundryEventStreamKind::InboundListeners;
        let key = "b66d3a78-edf7-4413-a27c-c559a293b886";
        let cursor = |i| format!("v1:inbound_listeners:{key}:{i}");
        let item = |i| {
            json!({"eventId":format!("delivery-{i}"),"eventType":"inbound_delivery",
            "cursor":cursor(i),"payload":{"deliveryId":format!("delivery-{i}"),"listenerId":key,"state":"enqueued"}})
        };
        let page = json!({"schemaVersion":"foundry_event_page.v1","streamKind":kind.as_str(),
            "streamKey":key,"events":[item(2),item(10)],"nextCursor":cursor(10),"hasMore":true});
        let valid = |p: &Value| validate_event_page(kind, key, 2, &cursor(1), p).is_ok();
        assert!(valid(&page));
        assert!(validate_event_page(kind, key, 1, &cursor(1), &page).is_err());
        assert!(validate_event_page(kind, key, 2, &cursor(2), &page).is_err());
        for (path, value) in [
            ("/schemaVersion", json!("unknown")),
            ("/streamKey", json!("other")),
            ("/streamKind", json!("subscribe_changes")),
            ("/hasMore", json!("true")),
            ("/events/0/cursor", json!(cursor(11))),
            ("/events/0/cursor", json!(cursor(10))),
            ("/events/0/cursor", json!("v1:inbound_listeners:wrong:2")),
            (
                "/events/0/cursor",
                json!(format!("v1:inbound_listeners:{key}:02")),
            ),
            ("/events/0/eventId", json!("delivery-10")),
            ("/events/1/eventType", json!("other")),
            ("/events/1/payload/listenerId", json!("wrong")),
            ("/events/1/payload/state", json!("invalid")),
            ("/nextCursor", json!(cursor(11))),
            ("/events", json!([])),
        ] {
            let mut invalid = page.clone();
            *invalid.pointer_mut(path).unwrap() = value;
            assert!(!valid(&invalid), "{path}");
        }
        let mut empty = page;
        empty["events"] = json!([]);
        empty["hasMore"] = json!(false);
        assert!(!valid(&empty));
        empty["nextCursor"] = json!(cursor(1));
        assert!(valid(&empty));
    }

    fn normalize(item: Value) -> NormalizedFoundryStreamEvent {
        normalize_foundry_stream_events(FoundryEventStreamKind::SubscribeChanges, &[item])
            .unwrap()
            .pop()
            .unwrap()
    }

    #[test]
    fn wave2_a4_triage_uses_subscription_types_and_geofence_objects() {
        let policy = FoundryEventTriagePolicy {
            allowed_object_types: vec!["Order".to_string()],
            ..Default::default()
        };
        for (types, transitions, expected) in [
            (json!(["Order"]), json!([]), true),
            (json!(["Shipment", "Order"]), json!([]), true),
            (json!(["Shipment"]), json!([]), false),
            (
                json!([]),
                json!([{"object":{"type":"Order","id":"one"},"transition":"enter"}]),
                true,
            ),
        ] {
            let event = normalize(json!({
                "eventType":"ontology_changes",
                "payload":{"schema_version":"foundry_change_wake.v1","types":types,
                           "geofence_transitions":transitions}
            }));
            let outcome = evaluate_foundry_event_triage(
                &event,
                &policy,
                &FoundryBridgeTriageState::default(),
                Utc::now(),
            );
            assert_eq!(outcome.verdict.is_dispatch(), expected, "{event:?}");
        }
    }

    #[test]
    fn wave2_a4_replayed_dispatch_does_not_suppress_the_next_change() {
        let mut state = FoundryBridgeTriageState::default();
        let policy = FoundryEventTriagePolicy {
            cooldown_secs: Some(60),
            ..Default::default()
        };
        let now = Utc::now();
        for (id, replayed) in [("pushed", true), ("new", false)] {
            let event = normalize(json!({
                "eventId":id, "eventType":"machinery_replanned",
                "objectType":"Order", "objectId":"one", "payload":{"revision":id},
            }));
            let mut outcome = evaluate_foundry_event_triage(&event, &policy, &state, now);
            assert_eq!(outcome.verdict, FoundryBridgeTriageVerdict::Dispatch);
            if replayed {
                outcome.verdict = FoundryBridgeTriageVerdict::DroppedDuplicate;
            }
            state.record_outcome(&outcome, now);
            assert!(state.recent_event_ids.iter().any(|seen| seen == id));
            if replayed {
                assert!(state.entity_last_dispatched_at.is_empty());
                assert!(state.entity_last_payload_digest.is_empty());
                assert!(state.entity_dispatch_order.is_empty());
            } else {
                assert_eq!(state.entity_last_dispatched_at["Order:one"], now);
                assert_eq!(
                    state.entity_last_payload_digest["Order:one"],
                    outcome.payload_digest
                );
            }
        }
    }

    #[test]
    fn wave2_a4_triage_preserves_business_fields_in_digests_and_generated_ids() {
        for (first, second) in [
            (json!({"payload":{"seq":1}}), json!({"payload":{"seq":2}})),
            (
                json!({"payload":{"offset":1}}),
                json!({"payload":{"offset":2}}),
            ),
            (
                json!({"payload":{"request_id":"A"}}),
                json!({"payload":{"request_id":"B"}}),
            ),
            (
                json!({"payload":{"shipment":{"seq":1}}}),
                json!({"payload":{"shipment":{"seq":2}}}),
            ),
            (
                json!({"payload":[{"offset":1}]}),
                json!({"payload":[{"offset":2}]}),
            ),
            (
                json!({"shipments":[{"request_id":"A"}]}),
                json!({"shipments":[{"request_id":"B"}]}),
            ),
            (
                json!({"shipment":{"delivery_id":"A"}}),
                json!({"shipment":{"delivery_id":"B"}}),
            ),
        ] {
            let first = normalize(first);
            let second = normalize(second);
            assert_ne!(first.event_id, second.event_id, "{first:?}");
            let mut state = FoundryBridgeTriageState::default();
            for event in [first, second] {
                let now = Utc::now();
                let outcome = evaluate_foundry_event_triage(
                    &event,
                    &FoundryEventTriagePolicy::default(),
                    &state,
                    now,
                );
                state.record_outcome(&outcome, now);
                assert_eq!(
                    outcome.verdict,
                    FoundryBridgeTriageVerdict::Dispatch,
                    "{event:?}"
                );
            }
        }
    }

    #[test]
    fn wave2_a4_triage_ignores_only_transport_metadata_on_the_envelope() {
        let first = normalize(
            json!({"event_id":"a","cursor":"1","seq":1,"delivered_at":"first","shipment":{"seq":3}}),
        );
        let second = normalize(
            json!({"event_id":"b","cursor":"2","seq":2,"delivered_at":"second","shipment":{"seq":3}}),
        );
        assert_eq!(
            canonical_foundry_event_digest(&first),
            canonical_foundry_event_digest(&second)
        );
        assert_eq!(first.payload["event_id"], "a");
        let redelivery = |timestamp| {
            normalize(json!({"cursor":"1","delivered_at":timestamp,"payload":{"seq":3}}))
        };
        assert_eq!(redelivery("first").event_id, redelivery("second").event_id);
    }

    #[test]
    fn wave2_a4_triage_evicts_by_dispatch_order_across_ties_and_restart() {
        let now = Utc::now();
        let mut state = FoundryBridgeTriageState::default();
        let dispatch = |state: &mut FoundryBridgeTriageState, order: usize, seq: usize| {
            let event = normalize(json!({
                "object_type":"Order", "object_id":order, "event_id":format!("{order}-{seq}"),
                "payload":{"revision":seq}
            }));
            let outcome = evaluate_foundry_event_triage(
                &event,
                &FoundryEventTriagePolicy::default(),
                state,
                now,
            );
            assert_eq!(outcome.verdict, FoundryBridgeTriageVerdict::Dispatch);
            state.record_outcome(&outcome, now);
        };
        for order in 0..MAX_TRIAGE_RECENT_ENTRIES {
            dispatch(&mut state, order, 0);
        }
        dispatch(&mut state, 0, 1);
        let mut restored = FoundryBridgeTriageState::from_value(&state.to_value());
        dispatch(&mut restored, MAX_TRIAGE_RECENT_ENTRIES, 0);
        assert_eq!(
            restored.entity_last_payload_digest.len(),
            MAX_TRIAGE_RECENT_ENTRIES
        );
        assert!(restored.entity_last_payload_digest.contains_key("Order:0"));
        assert!(!restored.entity_last_payload_digest.contains_key("Order:1"));
        assert!(
            restored
                .entity_last_payload_digest
                .keys()
                .eq(restored.entity_last_dispatched_at.keys())
        );
    }

    #[test]
    fn wave2_a4_triage_restores_legacy_order_from_dispatch_times() {
        let now = Utc::now();
        let mut legacy = FoundryBridgeTriageState::default();
        for index in 0..MAX_TRIAGE_RECENT_ENTRIES {
            let key = format!("Order:{index}");
            legacy
                .entity_last_payload_digest
                .insert(key.clone(), format!("digest-{index}"));
            legacy
                .entity_last_dispatched_at
                .insert(key, now - chrono::Duration::seconds(index as i64));
        }
        let mut restored = FoundryBridgeTriageState::from_value(&json!({
            "recent_event_ids": ["previous"],
            "entity_last_payload_digest": legacy.entity_last_payload_digest,
            "entity_last_dispatched_at": legacy.entity_last_dispatched_at,
        }));
        let next = normalize(json!({"object_type":"Order","object_id":"new","event_id":"new"}));
        let outcome = evaluate_foundry_event_triage(
            &next,
            &FoundryEventTriagePolicy::default(),
            &restored,
            now,
        );
        restored.record_outcome(&outcome, now);
        assert_eq!(restored.recent_event_ids.front().unwrap(), "previous");
        assert_eq!(restored.entity_last_payload_digest["Order:0"], "digest-0");
        assert!(
            !restored
                .entity_last_payload_digest
                .contains_key(&format!("Order:{}", MAX_TRIAGE_RECENT_ENTRIES - 1))
        );
        assert!(
            restored
                .entity_last_payload_digest
                .keys()
                .eq(restored.entity_last_dispatched_at.keys())
        );
    }
}
