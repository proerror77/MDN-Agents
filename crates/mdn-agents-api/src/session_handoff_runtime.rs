use axum::http::HeaderMap;
use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::*;

pub(crate) const FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION: &str = "foundry_change_wake.v1";
pub(crate) const FOUNDRY_SOURCE_SYSTEM: &str = "mdn-foundry";
pub(crate) const FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE: &str = "foundry.ontology_changes";
pub(crate) const FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE: &str = "foundry.machinery_replanned";
pub(crate) const FOUNDRY_WAKE_INGESTED_AUDIT_ACTION: &str = "session.foundry_change_wake_ingested";
pub(crate) const FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV: &str =
    "MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS";
pub(crate) const FOUNDRY_WAKE_INGRESS_ENABLED_ENV: &str = "MDN_AGENTS_FOUNDRY_WAKE_INGRESS_ENABLED";
const FOUNDRY_WAKE_IDEMPOTENCY_DOMAIN: &str = "foundry-change-wake:v1";
const FOUNDRY_WAKE_IDEMPOTENCY_PREFIX: &str = "foundry-wake:v1:";
const FOUNDRY_WAKE_RECORD_KIND: &str = "foundry-change-wake";
const MAX_FOUNDRY_WAKE_COLLECTION_ITEMS: usize = 500;
const MAX_FOUNDRY_WAKE_SUMMARY_LEN: usize = 8 * 1024;

pub(crate) fn is_foundry_change_wake_event(event_type: &str) -> bool {
    matches!(
        event_type,
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE | FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE
    )
}

pub(crate) fn is_foundry_harness_context_event(event_type: &str) -> bool {
    is_foundry_change_wake_event(event_type)
        || event_type == crate::foundry_event_ingestion::FOUNDRY_BRIDGE_INGESTED_EVENT_TYPE
}

pub(crate) fn derive_foundry_wake_idempotency_key(
    subscription: Uuid,
    commits_after: &str,
    commits_through: &str,
    request_id: &str,
) -> String {
    let subscription_str = subscription.to_string();
    let mut hasher = Sha256::new();
    hasher.update(FOUNDRY_WAKE_IDEMPOTENCY_DOMAIN.as_bytes());
    hasher.update([0]);
    hasher.update(subscription_str.as_bytes());
    hasher.update([0]);
    hasher.update(commits_after.as_bytes());
    hasher.update([0]);
    hasher.update(commits_through.as_bytes());
    hasher.update([0]);
    hasher.update(request_id.as_bytes());
    let digest = hasher.finalize();
    format!("{FOUNDRY_WAKE_IDEMPOTENCY_PREFIX}{}", hex::encode(digest))
}

pub(crate) fn derive_foundry_wake_event_id(session_id: Uuid, idempotency_key: &str) -> Uuid {
    deterministic_record_id(session_id, FOUNDRY_WAKE_RECORD_KIND, &[idempotency_key])
}

pub(crate) fn derive_foundry_wake_audit_id(event_id: Uuid) -> Uuid {
    deterministic_record_id(event_id, "audit", &[FOUNDRY_WAKE_INGESTED_AUDIT_ACTION])
}

pub(crate) fn build_foundry_wake_ingested_audit_log(
    session_id: Uuid,
    event_id: Uuid,
    event_type: &str,
    payload: &Value,
    source_principal: Option<&Principal>,
) -> AuditLog {
    let source_subject = payload
        .get("source_subject")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            source_principal
                .map(|principal| principal.subject_id.trim())
                .filter(|value| !value.is_empty())
                .map(ToString::to_string)
        });
    let source_roles: Vec<Role> = source_principal
        .map(|principal| principal.roles.clone())
        .unwrap_or_default();
    let mut audit = new_audit_log(
        Some(session_id),
        "user",
        None,
        FOUNDRY_WAKE_INGESTED_AUDIT_ACTION,
        "session_event",
        Some(event_id),
        json!({
            "source_subject": source_subject,
            "source_roles": source_roles,
            "session_id": session_id,
            "event_id": event_id,
            "event_type": event_type,
            "idempotency_key": payload.get("idempotency_key"),
            "subscription": payload.get("subscription"),
            "request_id": payload.get("request_id"),
            "commits": payload.get("commits"),
        }),
    );
    audit.id = derive_foundry_wake_audit_id(event_id);
    audit
}

fn validate_clean_foundry_str<'a>(
    value: Option<&'a Value>,
    label: &str,
    max_len: usize,
) -> Result<&'a str, AppError> {
    let raw = value.and_then(Value::as_str).ok_or_else(|| {
        AppError::bad_request(format!("foundry change wake requires string {label}"))
    })?;
    // Foundry validates string lengths with JavaScript String.length (UTF-16
    // code units). Counting UTF-8 bytes instead rejects valid multilingual IDs.
    if raw.trim().is_empty()
        || raw.encode_utf16().count() > max_len
        || raw.chars().any(|ch| ch.is_control())
    {
        return Err(AppError::bad_request(format!(
            "foundry change wake has invalid {label}"
        )));
    }
    Ok(raw)
}

fn parse_non_negative_commit_digits<'a>(
    value: Option<&'a Value>,
    label: &str,
) -> Result<&'a str, AppError> {
    let digits = value.and_then(Value::as_str).ok_or_else(|| {
        AppError::bad_request(format!("foundry change wake requires string {label}"))
    })?;
    if digits.is_empty() || digits.len() > 64 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(AppError::bad_request(format!(
            "foundry change wake {label} must be a non-negative integer string"
        )));
    }
    Ok(digits)
}

pub(crate) fn compare_decimal_uint(left: &str, right: &str) -> std::cmp::Ordering {
    let left_trimmed = left.trim_start_matches('0');
    let right_trimmed = right.trim_start_matches('0');
    left_trimmed
        .len()
        .cmp(&right_trimmed.len())
        .then_with(|| left_trimmed.cmp(right_trimmed))
}

fn validate_foundry_object_ref(value: Option<&Value>, label: &str) -> Result<Value, AppError> {
    let obj = value.and_then(Value::as_object).ok_or_else(|| {
        AppError::bad_request(format!("foundry change wake requires object {label}"))
    })?;
    if obj.len() != 2 || !obj.contains_key("type") || !obj.contains_key("id") {
        return Err(AppError::bad_request(format!(
            "foundry change wake {label} must contain only type and id"
        )));
    }
    let object_type = validate_clean_foundry_str(obj.get("type"), &format!("{label}.type"), 128)?;
    let object_id = validate_clean_foundry_str(obj.get("id"), &format!("{label}.id"), 256)?;
    Ok(json!({ "type": object_type, "id": object_id }))
}

fn validate_sorted_unique_foundry_names(
    value: Option<&Value>,
    label: &str,
) -> Result<Vec<String>, AppError> {
    let items = value.and_then(Value::as_array).ok_or_else(|| {
        AppError::bad_request(format!("foundry change wake requires array {label}"))
    })?;
    if items.len() > MAX_FOUNDRY_WAKE_COLLECTION_ITEMS {
        return Err(AppError::bad_request(format!(
            "foundry change wake {label} exceeds maximum length"
        )));
    }
    let mut set = std::collections::BTreeSet::new();
    for item in items {
        let name = validate_clean_foundry_str(Some(item), label, 128)?;
        set.insert(name.to_string());
    }
    Ok(set.into_iter().collect())
}

pub(crate) fn validate_and_canonicalize_foundry_change_wake(
    event_type: &str,
    payload: &Value,
    body_idempotency_key: Option<&str>,
    header_idempotency_key: Option<&str>,
) -> Result<(String, Value), AppError> {
    if let (Some(body_key), Some(header_key)) = (body_idempotency_key, header_idempotency_key)
        && body_key != header_key
    {
        return Err(AppError::bad_request(
            "Idempotency-Key header does not match event idempotency_key",
        ));
    }
    let provided_key = body_idempotency_key
        .or(header_idempotency_key)
        .ok_or_else(|| {
            AppError::bad_request("foundry change wake event requires idempotency_key")
        })?;
    let obj = payload.as_object().ok_or_else(|| {
        AppError::bad_request("foundry change wake payload must be a JSON object")
    })?;

    let expected_event_name = match event_type {
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE => "ontology_changes",
        FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE => "machinery_replanned",
        other => {
            return Err(AppError::bad_request(format!(
                "unsupported foundry change wake event type {other}"
            )));
        }
    };
    let allowed_keys: &[&str] = match event_type {
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE => &[
            "schema_version",
            "source_system",
            "event",
            "subscription",
            "request_id",
            "conversation_id",
            "commits",
            "types",
            "links",
            "geofence_transitions",
            "summary",
        ],
        FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE => &[
            "schema_version",
            "source_system",
            "event",
            "subscription",
            "request_id",
            "conversation_id",
            "commits",
            "object",
            "release",
            "summary",
        ],
        _ => unreachable!(),
    };
    if let Some(unexpected) = obj.keys().find(|key| !allowed_keys.contains(&key.as_str())) {
        return Err(AppError::bad_request(format!(
            "foundry change wake payload contains unexpected field {unexpected}"
        )));
    }

    if obj.get("schema_version").and_then(Value::as_str) != Some(FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION)
    {
        return Err(AppError::bad_request(format!(
            "foundry change wake requires payload.schema_version == {FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION}"
        )));
    }
    if obj.get("source_system").and_then(Value::as_str) != Some(FOUNDRY_SOURCE_SYSTEM) {
        return Err(AppError::bad_request(format!(
            "foundry change wake requires payload.source_system == {FOUNDRY_SOURCE_SYSTEM}"
        )));
    }
    if obj.get("event").and_then(Value::as_str) != Some(expected_event_name) {
        return Err(AppError::bad_request(format!(
            "foundry change wake requires payload.event == {expected_event_name}"
        )));
    }
    let subscription_raw =
        validate_clean_foundry_str(obj.get("subscription"), "payload.subscription", 64)?;
    let subscription = Uuid::parse_str(subscription_raw).map_err(|_| {
        AppError::bad_request("foundry change wake payload.subscription must be a valid UUID")
    })?;
    let request_id = validate_clean_foundry_str(obj.get("request_id"), "payload.request_id", 128)?;
    let conversation_id =
        validate_clean_foundry_str(obj.get("conversation_id"), "payload.conversation_id", 256)?;
    let summary = validate_clean_foundry_str(
        obj.get("summary"),
        "payload.summary",
        MAX_FOUNDRY_WAKE_SUMMARY_LEN,
    )?;

    let commits = obj
        .get("commits")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            AppError::bad_request("foundry change wake requires payload.commits object")
        })?;
    if commits.len() != 2 || !commits.contains_key("after") || !commits.contains_key("through") {
        return Err(AppError::bad_request(
            "foundry change wake payload.commits must contain only after and through",
        ));
    }
    let after = parse_non_negative_commit_digits(commits.get("after"), "payload.commits.after")?;
    let through =
        parse_non_negative_commit_digits(commits.get("through"), "payload.commits.through")?;
    if compare_decimal_uint(through, after) == std::cmp::Ordering::Less {
        return Err(AppError::bad_request(
            "foundry change wake payload.commits.through must be >= payload.commits.after",
        ));
    }

    let canonical_key =
        derive_foundry_wake_idempotency_key(subscription, after, through, request_id);
    if provided_key != canonical_key {
        return Err(AppError::bad_request(
            "foundry change wake idempotency_key does not match canonical commit window identity",
        ));
    }

    let mut canonical = serde_json::Map::new();
    canonical.insert(
        "schema_version".to_string(),
        json!(FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION),
    );
    canonical.insert("source_system".to_string(), json!(FOUNDRY_SOURCE_SYSTEM));
    canonical.insert("event".to_string(), json!(expected_event_name));
    canonical.insert("subscription".to_string(), json!(subscription.to_string()));
    canonical.insert("request_id".to_string(), json!(request_id));
    canonical.insert("conversation_id".to_string(), json!(conversation_id));
    canonical.insert(
        "commits".to_string(),
        json!({ "after": after, "through": through }),
    );
    canonical.insert("idempotency_key".to_string(), json!(&canonical_key));

    if event_type == FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE {
        let types = validate_sorted_unique_foundry_names(obj.get("types"), "payload.types")?;
        let links = validate_sorted_unique_foundry_names(obj.get("links"), "payload.links")?;
        canonical.insert("types".to_string(), json!(types));
        canonical.insert("links".to_string(), json!(links));
        if let Some(raw_transitions) = obj.get("geofence_transitions").filter(|v| !v.is_null()) {
            let transitions = raw_transitions.as_array().ok_or_else(|| {
                AppError::bad_request(
                    "foundry change wake payload.geofence_transitions must be an array",
                )
            })?;
            if transitions.len() > MAX_FOUNDRY_WAKE_COLLECTION_ITEMS {
                return Err(AppError::bad_request(
                    "foundry change wake payload.geofence_transitions exceeds maximum length",
                ));
            }
            // Preserve validated submitted order to stay byte-for-byte compatible
            // with Foundry's localeCompare('en') ordering across idempotent replays.
            let mut validated_transitions = Vec::with_capacity(transitions.len());
            for entry in transitions {
                let entry_obj = entry.as_object().ok_or_else(|| {
                    AppError::bad_request(
                        "foundry change wake geofence_transitions entry must be an object",
                    )
                })?;
                if entry_obj.len() != 2
                    || !entry_obj.contains_key("object")
                    || !entry_obj.contains_key("transition")
                {
                    return Err(AppError::bad_request(
                        "foundry change wake geofence_transitions entry must contain only object and transition",
                    ));
                }
                let object_ref = validate_foundry_object_ref(
                    entry_obj.get("object"),
                    "payload.geofence_transitions[].object",
                )?;
                let transition = entry_obj
                    .get("transition")
                    .and_then(Value::as_str)
                    .filter(|value| matches!(*value, "enter" | "exit"))
                    .ok_or_else(|| {
                        AppError::bad_request(
                            "foundry change wake geofence_transitions[].transition must be enter or exit",
                        )
                    })?;
                validated_transitions.push(json!({
                    "object": object_ref,
                    "transition": transition,
                }));
            }
            if !validated_transitions.is_empty() {
                canonical.insert(
                    "geofence_transitions".to_string(),
                    Value::Array(validated_transitions),
                );
            }
        }
    } else {
        let object_ref = validate_foundry_object_ref(obj.get("object"), "payload.object")?;
        let release = validate_clean_foundry_str(obj.get("release"), "payload.release", 256)?;
        canonical.insert("object".to_string(), object_ref);
        canonical.insert("release".to_string(), json!(release));
    }

    canonical.insert("summary".to_string(), json!(summary));
    Ok((canonical_key, Value::Object(canonical)))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FoundryWakeIngressPolicy {
    pub(crate) strict_mode: bool,
    pub(crate) ingress_explicitly_enabled: bool,
    pub(crate) allowlist_env_present: bool,
    pub(crate) allowed_subjects: Vec<String>,
    pub(crate) fail_closed: bool,
    pub(crate) misconfigured: bool,
    pub(crate) status: &'static str,
    pub(crate) warning: Option<String>,
}

fn env_is_truthy_value(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes"
    )
}

fn env_is_production_value(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "production" | "prod"
    )
}

pub(crate) fn foundry_change_wake_ingress_policy_from_lookup<F>(
    lookup: &F,
) -> FoundryWakeIngressPolicy
where
    F: Fn(&str) -> Option<String>,
{
    let insecure_dev_auth = lookup("MDN_AGENTS_INSECURE_DEV_AUTH")
        .as_deref()
        .is_some_and(env_is_truthy_value);
    let production_env = lookup("MDN_AGENTS_PROVIDER_RUNTIME_ENV")
        .as_deref()
        .is_some_and(env_is_production_value)
        || lookup("MDN_AGENTS_AGENT_RELEASE_ENVIRONMENT")
            .as_deref()
            .is_some_and(env_is_production_value)
        || lookup("MDN_AGENTS_ENV")
            .as_deref()
            .is_some_and(env_is_production_value);
    let strict_mode = !insecure_dev_auth || production_env;
    let ingress_explicitly_enabled = lookup(FOUNDRY_WAKE_INGRESS_ENABLED_ENV)
        .as_deref()
        .is_some_and(env_is_truthy_value);

    let raw_allowlist = lookup(FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV);
    let allowlist_env_present = raw_allowlist.is_some();
    let allowed_subjects: Vec<String> = raw_allowlist
        .as_deref()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToString::to_string)
                .collect()
        })
        .unwrap_or_default();

    if !allowed_subjects.is_empty() {
        return FoundryWakeIngressPolicy {
            strict_mode,
            ingress_explicitly_enabled,
            allowlist_env_present,
            allowed_subjects,
            fail_closed: true,
            misconfigured: false,
            status: "configured",
            warning: None,
        };
    }

    if allowlist_env_present {
        return FoundryWakeIngressPolicy {
            strict_mode,
            ingress_explicitly_enabled,
            allowlist_env_present,
            allowed_subjects,
            fail_closed: true,
            misconfigured: true,
            status: "misconfigured_empty_allowlist",
            warning: Some(format!(
                "{FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV} is set but contains no valid service subjects; authoritative Foundry change wake ingress is fail-closed (403 Forbidden)"
            )),
        };
    }

    if strict_mode {
        let misconfigured = ingress_explicitly_enabled;
        let status = if misconfigured {
            "misconfigured_missing_allowlist"
        } else {
            "fail_closed_unconfigured"
        };
        let warning = Some(if misconfigured {
            format!(
                "{FOUNDRY_WAKE_INGRESS_ENABLED_ENV}=true requires non-empty {FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV} in strict/production mode; authoritative Foundry change wake ingress is fail-closed (403 Forbidden)"
            )
        } else {
            format!(
                "{FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV} is unset in strict/production mode; authoritative Foundry change wake ingress is fail-closed (403 Forbidden) until dedicated service subjects are configured"
            )
        });
        return FoundryWakeIngressPolicy {
            strict_mode,
            ingress_explicitly_enabled,
            allowlist_env_present,
            allowed_subjects,
            fail_closed: true,
            misconfigured,
            status,
            warning,
        };
    }

    FoundryWakeIngressPolicy {
        strict_mode,
        ingress_explicitly_enabled,
        allowlist_env_present,
        allowed_subjects,
        fail_closed: false,
        misconfigured: false,
        status: "dev_open",
        warning: Some(format!(
            "{FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV} is unset under explicit MDN_AGENTS_INSECURE_DEV_AUTH local development mode; any SessionsWrite caller may inject Foundry change wakes"
        )),
    }
}

pub(crate) fn foundry_change_wake_ingress_policy_from_env() -> FoundryWakeIngressPolicy {
    foundry_change_wake_ingress_policy_from_lookup(&|key| std::env::var(key).ok())
}

pub(crate) fn validate_foundry_change_wake_ingress_startup_from_lookup<F>(
    lookup: &F,
) -> Result<FoundryWakeIngressPolicy, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let policy = foundry_change_wake_ingress_policy_from_lookup(lookup);
    if policy.misconfigured {
        let detail = policy.warning.clone().unwrap_or_else(|| {
            format!("{FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV} is misconfigured for Foundry wake ingress")
        });
        return Err(AppError::bad_request(detail));
    }
    Ok(policy)
}

pub(crate) fn validate_foundry_change_wake_ingress_startup()
-> Result<FoundryWakeIngressPolicy, AppError> {
    let policy =
        validate_foundry_change_wake_ingress_startup_from_lookup(&|key| std::env::var(key).ok())?;
    if let Some(warning) = policy.warning.as_deref() {
        tracing::warn!(
            status = policy.status,
            strict_mode = policy.strict_mode,
            fail_closed = policy.fail_closed,
            "{warning}"
        );
    } else {
        tracing::info!(
            status = policy.status,
            strict_mode = policy.strict_mode,
            allowed_subject_count = policy.allowed_subjects.len(),
            "Foundry change wake ingress service-subject allowlist configured"
        );
    }
    Ok(policy)
}

pub(crate) fn authorize_foundry_change_wake_ingress_from_lookup<F>(
    principal: &Principal,
    lookup: &F,
) -> Result<(), AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let policy = foundry_change_wake_ingress_policy_from_lookup(lookup);
    if !policy.allowed_subjects.is_empty() {
        let subject = principal.subject_id.trim();
        if !subject.is_empty()
            && policy
                .allowed_subjects
                .iter()
                .any(|allowed| allowed == subject)
        {
            return Ok(());
        }
        return Err(AppError::forbidden(format!(
            "foundry_wake_subject_forbidden: principal '{}' is not authorized by {FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV} to inject Foundry change wake events",
            principal.subject_id
        )));
    }
    if policy.fail_closed {
        return Err(AppError::forbidden(format!(
            "foundry_wake_allowlist_unconfigured: authoritative Foundry change wake ingress is fail-closed until {FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV} configures dedicated service subjects"
        )));
    }
    Ok(())
}

pub(crate) fn authorize_foundry_change_wake_ingress(principal: &Principal) -> Result<(), AppError> {
    authorize_foundry_change_wake_ingress_from_lookup(principal, &|key| std::env::var(key).ok())
}

#[cfg(test)]
pub(crate) async fn append_incoming_session_event(
    state: &AppState,
    session_id: Uuid,
    event: IncomingSessionEvent,
) -> Result<SessionEvent, AppError> {
    let (stored, _) =
        append_incoming_session_event_with_idempotency(state, session_id, event, None, None, None)
            .await?;
    Ok(stored)
}

pub(crate) async fn append_incoming_session_event_with_idempotency(
    state: &AppState,
    session_id: Uuid,
    event: IncomingSessionEvent,
    body_idempotency_key: Option<&str>,
    header_idempotency_key: Option<&str>,
    source_principal: Option<&Principal>,
) -> Result<(SessionEvent, bool), AppError> {
    match event.event_type.as_str() {
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE | FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE => {
            let (canonical_key, mut canonical_payload) =
                validate_and_canonicalize_foundry_change_wake(
                    &event.event_type,
                    &event.payload,
                    body_idempotency_key,
                    header_idempotency_key,
                )?;
            if let Some(subject) = source_principal
                .map(|principal| principal.subject_id.trim())
                .filter(|s| !s.is_empty())
                && let Some(obj) = canonical_payload.as_object_mut()
            {
                obj.insert("source_subject".to_string(), json!(subject));
            }
            let event_id = derive_foundry_wake_event_id(session_id, &canonical_key);
            let audit_log = build_foundry_wake_ingested_audit_log(
                session_id,
                event_id,
                &event.event_type,
                &canonical_payload,
                source_principal,
            );
            state
                .append_foundry_change_wake_event(
                    event_id,
                    session_id,
                    &event.event_type,
                    canonical_payload,
                    audit_log,
                )
                .await
        }
        "user.message" => {
            let message = event
                .payload
                .get("message")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    AppError::bad_request("user.message event requires payload.message")
                })?
                .to_string();
            Ok((
                append_user_message_event(state, session_id, message).await?,
                false,
            ))
        }
        "user.custom_tool_result" => {
            let stored = state
                .append_event("user", None, session_id, &event.event_type, event.payload)
                .await?;
            state
                .append_event(
                    "agent",
                    Some(stored.id),
                    session_id,
                    "agent.custom_tool_result",
                    json!({
                        "source_event_id": stored.id,
                        "content": stored.payload
                    }),
                )
                .await?;
            Ok((stored, false))
        }
        "session.goal.created"
        | "session.goal.updated"
        | "session.goal.completed"
        | "session.goal.blocked" => {
            validate_session_goal_event_payload(&event.event_type, &event.payload)?;
            Ok((
                state
                    .append_event("user", None, session_id, &event.event_type, event.payload)
                    .await?,
                false,
            ))
        }
        "user.interrupt" => {
            if state.get_session(session_id).await?.status == SessionStatus::Failed {
                set_managed_session_status(
                    state,
                    session_id,
                    SessionStatus::Failed,
                    "session already failed",
                )
                .await?;
                return Err(AppError::conflict("session already failed"));
            }
            let (stored, replayed) = append_end_event(
                state,
                "user",
                None,
                session_id,
                "user.interrupt",
                event.payload,
            )
            .await?;
            set_managed_session_status(
                state,
                session_id,
                SessionStatus::Terminated,
                "user interrupt",
            )
            .await?;
            append_end_event(
                state,
                "system",
                Some(stored.id),
                session_id,
                "session.interrupted",
                json!({
                    "source_event_id": stored.id,
                    "reason": "user interrupt"
                }),
            )
            .await?;
            Ok((stored, replayed))
        }
        other => Err(AppError::bad_request(format!(
            "unsupported session event type {other}"
        ))),
    }
}

pub(crate) fn session_loop_reason_for_event(event_type: &str) -> Option<&str> {
    match event_type {
        "user.message"
        | "user.custom_tool_result"
        | "session.goal.created"
        | "session.goal.updated"
        | "tool.result"
        | FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE
        | FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE
        | crate::foundry_event_ingestion::FOUNDRY_BRIDGE_INGESTED_EVENT_TYPE => Some(event_type),
        "agent_handoff.started" => Some("agent handoff started"),
        "approval.approved" => Some("approval approved"),
        "approval.rejected" => Some("approval rejected"),
        "execution.completed" => Some("approved execution completed"),
        "execution.failed" => Some("approved execution failed"),
        _ => None,
    }
}

pub(crate) fn is_session_goal_event(event_type: &str) -> bool {
    matches!(
        event_type,
        "session.goal.created"
            | "session.goal.updated"
            | "session.goal.completed"
            | "session.goal.blocked"
    )
}

pub(crate) fn validate_session_goal_event_payload(
    event_type: &str,
    payload: &Value,
) -> Result<(), AppError> {
    let objective = payload
        .get("objective")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    let goal_id = payload
        .get("goal_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();

    if event_type == "session.goal.created" && objective.is_empty() {
        return Err(AppError::bad_request(
            "session.goal.created event requires payload.objective",
        ));
    }
    if event_type != "session.goal.created" && objective.is_empty() && goal_id.is_empty() {
        return Err(AppError::bad_request(format!(
            "{event_type} event requires payload.goal_id or payload.objective"
        )));
    }
    if event_type == "session.goal.blocked" {
        let reason = payload
            .get("reason")
            .or_else(|| payload.get("blocking_reason"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default();
        if reason.is_empty() {
            return Err(AppError::bad_request(
                "session.goal.blocked event requires payload.reason or payload.blocking_reason",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn append_user_message_event(
    state: &AppState,
    session_id: Uuid,
    message: String,
) -> Result<SessionEvent, AppError> {
    append_user_message_event_with_mode(state, session_id, message, None).await
}

pub(crate) async fn append_user_message_event_with_mode(
    state: &AppState,
    session_id: Uuid,
    message: String,
    mode: Option<&str>,
) -> Result<SessionEvent, AppError> {
    let payload = if let Some(active_mode) = mode {
        json!({ "message": message, "mode": active_mode })
    } else {
        json!({ "message": message })
    };
    state
        .append_event("user", None, session_id, "user.message", payload)
        .await
}

pub(crate) async fn ensure_primary_session_thread(
    state: &AppState,
    session_id: Uuid,
) -> Result<SessionThread, AppError> {
    if let Some(thread) = state.primary_session_thread(session_id).await? {
        return Ok(thread);
    }
    let session = state.get_session(session_id).await?;
    let now = Utc::now();
    let thread = state
        .create_session_thread(SessionThread {
            id: Uuid::new_v4(),
            session_id,
            parent_thread_id: None,
            thread_kind: "primary".to_string(),
            agent_id: session.agent_id,
            agent_version_id: session.agent_version_id,
            environment_id: session.environment_id,
            source_handoff_id: None,
            specialist_session_id: None,
            status: managed_thread_status_for_session(&session.status).to_string(),
            title: session.title.clone(),
            context: json!({
                "origin": "session",
                "session_id": session.id,
                "agent_id": session.agent_id,
                "environment_id": session.environment_id
            }),
            created_at: now,
            updated_at: now,
        })
        .await?;
    state
        .append_event(
            "system",
            Some(thread.id),
            session_id,
            "thread.created",
            session_thread_event_payload(&thread),
        )
        .await?;
    Ok(thread)
}

pub(crate) fn managed_thread_status_for_session(status: &SessionStatus) -> &'static str {
    match status {
        SessionStatus::Idle => "idle",
        SessionStatus::Running => "running",
        SessionStatus::RequiresAction => "requires_action",
        SessionStatus::Rescheduling => "rescheduling",
        SessionStatus::Terminated => "terminated",
        SessionStatus::Failed => "failed",
    }
}

pub(crate) fn managed_session_status_event(status: &SessionStatus) -> &'static str {
    match status {
        SessionStatus::Idle => "session.status_idle",
        SessionStatus::Running => "session.status_running",
        SessionStatus::RequiresAction => "session.status_requires_action",
        SessionStatus::Rescheduling => "session.status_rescheduling",
        SessionStatus::Terminated => "session.status_terminated",
        SessionStatus::Failed => "session.status_failed",
    }
}

pub(crate) async fn session_accepts_worker_execution(
    state: &AppState,
    session_id: Uuid,
) -> Result<bool, AppError> {
    let session = state.get_session(session_id).await?;
    if session.status == SessionStatus::RequiresAction
        && session.target_ontology.is_some()
        && crate::readonly_wake::configured(&state.agent_version_for_session(session_id).await?)
    {
        return Ok(false);
    }
    Ok(matches!(
        session.status,
        SessionStatus::Idle
            | SessionStatus::Running
            | SessionStatus::RequiresAction
            | SessionStatus::Rescheduling
    ))
}

// The first end reason wins, including when two callers finish together.
// A retry after either status write must be able to publish just the missing event.
async fn append_end_event(
    state: &AppState,
    actor: &str,
    actor_id: Option<Uuid>,
    session_id: Uuid,
    kind: &str,
    payload: Value,
) -> Result<(SessionEvent, bool), AppError> {
    let previous = || state.latest_session_event(session_id, actor_id, kind);
    if let Some(event) = previous().await?
        && (kind != "thread.status_changed" || event.payload["status"] == payload["status"])
    {
        return Ok((event, true));
    }
    let id = deterministic_record_id(actor_id.unwrap_or(session_id), "session-end", &[kind]);
    match state
        .append_event_once_with_replay(id, actor, actor_id, session_id, kind, payload)
        .await
    {
        Err(error) => match previous().await? {
            Some(event) if event.id == id => Ok((event, true)),
            _ => Err(error),
        },
        result => result,
    }
}

pub(crate) async fn set_managed_session_status(
    state: &AppState,
    session_id: Uuid,
    status: SessionStatus,
    reason: &str,
) -> Result<Session, AppError> {
    Box::pin(set_managed_session_status_inner(
        state, session_id, status, reason,
    ))
    .await
}

async fn set_managed_session_status_inner(
    state: &AppState,
    session_id: Uuid,
    status: SessionStatus,
    reason: &str,
) -> Result<Session, AppError> {
    let requested = status.as_str();
    let thread = ensure_primary_session_thread(state, session_id).await?;
    let thread_status = managed_thread_status_for_session(&status);
    let (session, updated_thread) = state
        .set_session_and_primary_thread_status(session_id, thread.id, status, thread_status)
        .await?;
    // Recover both events for the stored outcome even when another end won.
    // The losing request cannot supply the reason for that outcome.
    let reason = if session.status.as_str() == requested {
        reason
    } else {
        "session already ended"
    };
    let thread_status = managed_thread_status_for_session(&session.status);
    let kind = managed_session_status_event(&session.status);
    let payload = json!({
        "status":session.status, "reason":reason, "environment_id":session.environment_id
    });
    if session.status.is_terminal() {
        // The transaction may have completed in a previous call.
        let thread = match updated_thread {
            Some(updated) => updated,
            None if thread.status == thread_status => thread,
            None => state.get_session_thread(thread.id).await?,
        };
        append_end_event(
            state,
            "system",
            Some(thread.id),
            session_id,
            "thread.status_changed",
            session_thread_event_payload(&thread),
        )
        .await?;
        let (ended, _) = append_end_event(state, "system", None, session_id, kind, payload).await?;
        Box::pin(close_session_work(
            state,
            session_id,
            ended.payload["reason"].as_str().unwrap_or(reason),
        ))
        .await?;
    } else {
        if let Some(updated_thread) = updated_thread {
            state
                .append_event(
                    "system",
                    Some(updated_thread.id),
                    session_id,
                    "thread.status_changed",
                    session_thread_event_payload(&updated_thread),
                )
                .await?;
        }
        state
            .append_event("system", None, session_id, kind, payload)
            .await?;
    }
    Ok(session)
}

pub(crate) async fn close_completed_session_work(
    state: &AppState,
    session_id: Uuid,
    reason: &str,
) -> Result<(), AppError> {
    if workflow_run_for_session(state, session_id)
        .await?
        .is_some_and(|run| run.workflow_definition_id.is_none())
    {
        return close_session_work(state, session_id, reason).await;
    }
    cleanup_remote_computer_session_runtimes(state, session_id, reason).await?;
    Ok(())
}

async fn end_direct_specialists(state: &AppState, session_id: Uuid) -> Result<(), AppError> {
    let Some(run) = workflow_run_for_session(state, session_id).await? else {
        return Ok(());
    };
    if run.workflow_definition_id.is_some() {
        return Ok(());
    }
    // Walk assignments, including ones whose step never committed. Re-enter
    // terminal children too, so a retry repairs interrupted cleanup below them.
    let mut first_error = None;
    for assignment in state
        .list_agent_handoff_assignments(Some(session_id))
        .await?
    {
        if assignment.source_session_id == session_id
            && assignment.specialist_session_id != run.primary_session_id
            && let Err(error) = set_managed_session_status(
                state,
                assignment.specialist_session_id,
                SessionStatus::Terminated,
                "source session ended",
            )
            .await
        {
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

pub(crate) async fn close_session_work(
    state: &AppState,
    session_id: Uuid,
    reason: &str,
) -> Result<(), AppError> {
    // Attempt each step even if an earlier one failed. A retry finishes the rest.
    let approvals = state.close_session_approvals(session_id).await;
    let jobs = crate::handlers::execution_jobs::cancel_queued_session_jobs(state, session_id).await;
    let calls = state.deny_waiting_session_calls(session_id).await;
    let runtimes = cleanup_remote_computer_session_runtimes(state, session_id, reason).await;
    let children = end_direct_specialists(state, session_id).await;
    approvals?;
    jobs?;
    calls?;
    runtimes?;
    children
}

pub(crate) fn session_thread_event_payload(thread: &SessionThread) -> Value {
    json!({
        "thread_id": thread.id,
        "session_id": thread.session_id,
        "parent_thread_id": thread.parent_thread_id,
        "thread_kind": thread.thread_kind,
        "agent_id": thread.agent_id,
        "agent_version_id": thread.agent_version_id,
        "environment_id": thread.environment_id,
        "source_handoff_id": thread.source_handoff_id,
        "specialist_session_id": thread.specialist_session_id,
        "status": thread.status,
        "title": thread.title,
        "context": thread.context
    })
}

pub(crate) fn new_audit_log(
    session_id: Option<Uuid>,
    actor_type: &str,
    actor_id: Option<Uuid>,
    action: &str,
    resource_type: &str,
    resource_id: Option<Uuid>,
    details: Value,
) -> AuditLog {
    AuditLog {
        id: Uuid::new_v4(),
        session_id,
        actor_type: actor_type.to_string(),
        actor_id,
        action: action.to_string(),
        resource_type: resource_type.to_string(),
        resource_id,
        details,
        created_at: Utc::now(),
    }
}

pub(crate) fn capability_primary_action(agent: &Agent) -> &'static str {
    match agent.agent_role.as_str() {
        "manager" => "start_pack_manager_workflow",
        "specialist" => "claim_specialist_work",
        _ => "start_session",
    }
}

pub(crate) fn capability_failure_modes(agent: &Agent) -> Vec<&'static str> {
    let mut modes = vec!["missing_context", "approval_required"];
    if agent.tools.is_empty() {
        modes.push("no_tools_configured");
    }
    if agent.workflow_pack_ids.is_empty() {
        modes.push("no_workflow_pack_bound");
    }
    modes
}

pub(crate) fn capability_sample_tasks(agent: &Agent) -> Vec<String> {
    match agent.agent_role.as_str() {
        "manager" => vec![
            "拆解新的 WorkItem 并选择 specialist agent".to_string(),
            "巡检 blocked / overdue 队列并建立复审".to_string(),
        ],
        "specialist" => vec![
            "领取一个已派发的 WorkItem 并产出 evidence".to_string(),
            "根据 context packet 执行技能包内的步骤".to_string(),
        ],
        _ => vec!["启动一个受治理的 managed session".to_string()],
    }
}

pub(crate) async fn create_agent_handoff_event_for_session(
    state: &AppState,
    session_id: Uuid,
    input: CreateAgentHandoffEvent,
) -> Result<AgentHandoffEvent, AppError> {
    let session = state.get_session(session_id).await?;
    state.ensure_session_runnable(session.id).await?;
    if crate::store_entities::agent_release_enforcement_required() {
        require_active_task_grant_for_session(state, session.id).await?;
    }
    let source_version = state.agent_version_for_session(session_id).await?;
    let target_agent = state.get_agent(input.target_agent_id).await?;
    if target_agent.agent_role != "specialist" {
        return Err(AppError::bad_request(
            "agent handoff target must be a specialist agent",
        ));
    }
    let manager_plan = match input.manager_plan_id {
        Some(plan_id) => {
            let plan = state.get_manager_agent_plan(plan_id).await?;
            if plan.session_id != session_id {
                return Err(AppError::bad_request(
                    "manager_plan_id must belong to the source session",
                ));
            }
            if plan.manager_agent_id != session.agent_id {
                return Err(AppError::bad_request(
                    "manager_plan_id must belong to the source manager agent",
                ));
            }
            if let Some(planned_specialist_id) = plan.specialist_agent_id
                && planned_specialist_id != input.target_agent_id
            {
                return Err(AppError::bad_request(
                    "manager_plan_id specialist does not match target_agent_id",
                ));
            }
            Some(plan)
        }
        None => None,
    };
    let intent = validate_handoff_token("intent", &input.intent)?;
    let schema_version = validate_handoff_schema_version(&input.schema_version)?;
    let risk_level = normalize_handoff_risk_level(&input.risk_level)?;
    if risk_level == "high" && !input.approval_required {
        return Err(AppError::bad_request(
            "high-risk handoffs must require approval",
        ));
    }
    if !input.payload.is_object() {
        return Err(AppError::bad_request(
            "handoff payload must be a JSON object",
        ));
    }
    let rule = matching_handoff_rule(
        &source_version.runtime_config,
        input.target_agent_id,
        &intent,
        &schema_version,
        &risk_level,
        input.approval_required,
    )?;
    validate_handoff_payload_schema(&input.payload, rule.get("payload_schema"))?;
    let result_schema = rule.get("result_schema").cloned();
    if let Some(schema) = result_schema.as_ref() {
        crate::validate_handoff_result_schema_definition(schema)?;
    }
    let target_version = state
        .runnable_agent_version(input.target_agent_id, session.environment_id)
        .await?;
    let semantic_scopes = normalize_handoff_semantic_scopes(
        input
            .semantic_scopes
            .unwrap_or_else(|| target_version.semantic_scopes.clone()),
    )?;
    if crate::store_entities::agent_release_enforcement_required()
        && input.runtime_profile_id.is_some()
        && input.runtime_profile_id != target_version.runtime_profile_id
    {
        return Err(AppError::forbidden(
            "production handoff runtime profile must match the promoted target agent version",
        ));
    }
    let runtime_profile_id = input
        .runtime_profile_id
        .or(target_version.runtime_profile_id);
    let runtime_profile = match runtime_profile_id {
        Some(profile_id)
            if Some(profile_id) == target_version.runtime_profile_id
                && target_version
                    .runtime_profile_snapshot
                    .as_object()
                    .is_some_and(|snapshot| !snapshot.is_empty()) =>
        {
            Some(
                serde_json::from_value::<AgentRuntimeProfile>(
                    target_version.runtime_profile_snapshot.clone(),
                )
                .map_err(|error| {
                    AppError::forbidden(format!(
                        "target agent version runtime profile snapshot is invalid: {error}"
                    ))
                })?,
            )
        }
        Some(profile_id) => Some(state.get_agent_runtime_profile(profile_id).await?),
        None => None,
    };
    let mut governed_remote_computer_required = target_version
        .remote_computer_profile
        .get("required")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || runtime_profile
            .as_ref()
            .is_some_and(|profile| profile.remote_computer_required);
    if let Some(environment_id) = session.environment_id {
        let environment = state.get_environment(environment_id).await?;
        governed_remote_computer_required |= environment.environment_type == "remote_computer"
            || environment
                .remote_computer_profile
                .get("required")
                .and_then(Value::as_bool)
                .unwrap_or(false);
        if let Some(profile_id) = environment.runtime_profile_id {
            governed_remote_computer_required |= state
                .get_agent_runtime_profile(profile_id)
                .await?
                .remote_computer_required;
        }
    }
    if crate::store_entities::agent_release_enforcement_required()
        && governed_remote_computer_required
        && input.remote_computer_required == Some(false)
    {
        return Err(AppError::forbidden(
            "production handoff cannot disable the governed Remote Computer requirement",
        ));
    }
    let remote_computer_required = input
        .remote_computer_required
        .unwrap_or(governed_remote_computer_required);
    let review_status = normalize_handoff_review_status(
        input
            .review_status
            .as_deref()
            .unwrap_or_else(|| default_handoff_review_status(manager_plan.as_ref())),
    )?;
    let human_escalation_status = normalize_handoff_human_escalation_status(
        input.human_escalation_status.as_deref().unwrap_or("none"),
    )?;

    let now = Utc::now();
    let event = state
        .create_agent_handoff_event(AgentHandoffEvent {
            id: Uuid::new_v4(),
            source_session_id: session_id,
            source_agent_id: session.agent_id,
            target_agent_id: input.target_agent_id,
            manager_plan_id: input.manager_plan_id,
            intent,
            payload: input.payload,
            schema_version,
            result_schema,
            completion: None,
            risk_level,
            approval_required: input.approval_required,
            semantic_scopes,
            runtime_profile_id,
            remote_computer_required,
            review_status,
            human_escalation_status,
            status: "requested".to_string(),
            audit_trace_id: None,
            created_at: now,
            updated_at: now,
        })
        .await?;
    let audit =
        record_agent_handoff_audit_and_event(state, &event, "agent_handoff.requested", None)
            .await?;
    let event = state
        .update_agent_handoff_event_status(event.id, "requested", "requested", Some(audit.id))
        .await?;
    Ok(event)
}

pub(crate) async fn verified_workflow_step_for_handoff(
    state: &AppState,
    handoff: &AgentHandoffEvent,
    specialist_session_id: Option<Uuid>,
) -> Result<Option<(WorkflowStepRun, WorkflowRun)>, AppError> {
    let Some(step) = state.workflow_step_for_handoff(handoff.id).await? else {
        return Ok(None);
    };
    let run = state.get_workflow_run(step.workflow_run_id).await?;
    if !workflow_run_owns_session(state, &run, handoff.source_session_id).await? {
        return Err(AppError::forbidden(
            "workflow step linked to handoff does not belong to handoff source session workflow",
        ));
    }
    if let Some(expected_specialist) = specialist_session_id
        && step.session_id != Some(expected_specialist)
    {
        return Err(AppError::forbidden(
            "workflow step linked to handoff does not match assigned specialist session",
        ));
    }
    Ok(Some((step, run)))
}

pub(crate) async fn materialize_workflow_handoff_assignment(
    state: &AppState,
    handoff: &AgentHandoffEvent,
    assignment: &AgentHandoffAssignment,
    manager_plan: &ManagerAgentPlan,
    target_agent: &Agent,
    specialist_session: &Session,
    child_thread: &SessionThread,
    artifact_ids: Vec<Uuid>,
) -> Result<Option<(WorkflowStepRun, TaskGrant)>, AppError> {
    if let Some((step, run)) =
        verified_workflow_step_for_handoff(state, handoff, Some(specialist_session.id)).await?
    {
        let grant_id = step
            .task_grant_id
            .ok_or_else(|| AppError::conflict("handoff workflow step has no task grant"))?;
        let grant = state.get_task_grant(grant_id).await?;
        // Replay the initial evidence even if the worker has since used the grant.
        let mut initial_grant = grant.clone();
        initial_grant.status = "active".to_string();
        initial_grant.turns_used = 0;
        initial_grant.tool_calls_used = 0;
        initial_grant.cost_usd_micros_used = 0;
        let mut initial_step = step.clone();
        initial_step.status = assignment_handoff_step_status(assignment).to_string();
        record_task_grant_issued(state, &initial_grant, run.primary_session_id).await?;
        record_workflow_step_run_created(state, &run, &initial_step).await?;
        return Ok(Some((step, grant)));
    }
    let Some((run, parent_grant)) =
        active_task_grant_for_session(state, handoff.source_session_id).await?
    else {
        return Ok(None);
    };
    if let Some(reason) = workflow_run_execution_denial(&run.status) {
        return Err(AppError::forbidden(reason));
    }
    let specialist_version = state
        .agent_version_for_session(specialist_session.id)
        .await?;
    let step_id = Uuid::new_v4();
    let now = Utc::now();
    let policy_defaults = state
        .policy_for_session(specialist_session.id)
        .await?
        .defaults;
    let parent_lineage = state.task_grant_lineage(parent_grant.id).await?;
    let child_depth = parent_lineage.len();
    if child_depth > policy_defaults.max_delegation_depth {
        return Err(AppError::forbidden(format!(
            "task grant delegation depth {child_depth} exceeds maximum allowed depth {}",
            policy_defaults.max_delegation_depth
        )));
    }
    let parent_defaults = state.policy_defaults_for_task_grant(&parent_grant).await?;
    let remaining_budgets = task_grant_remaining_budgets(&parent_grant, now, &parent_defaults)?;
    // Direct handoffs use the specialist's pinned version. An empty grant
    // overlay leaves the assignment's semantic scopes intact. Carry forward
    // the wildcard so a nested specialist can also use its own tools.
    let direct = run.workflow_definition_id.is_none();
    let (connector_scope, external_effects) = if direct {
        (
            parent_grant.connector_scope.clone(),
            parent_grant.external_effects.clone(),
        )
    } else {
        child_connector_scopes_for_agent_version(
            &parent_grant.connector_scope,
            &parent_grant.external_effects,
            &specialist_version,
        )?
    };
    let objective = manager_plan
        .task_intake
        .get("goal")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(handoff.intent.as_str())
        .to_string();
    let child_grant = TaskGrant {
        id: Uuid::new_v4(),
        workflow_run_id: run.id,
        workflow_step_run_id: Some(step_id),
        session_id: Some(specialist_session.id),
        parent_grant_id: Some(parent_grant.id),
        source_event_id: None,
        source_handoff_id: Some(handoff.id),
        issuer_subject: assignment
            .assigned_by
            .clone()
            .unwrap_or_else(|| "system".to_string()),
        grantee_agent_id: Some(target_agent.id),
        grantee_session_id: Some(specialist_session.id),
        agent_class: Some("specialist".to_string()),
        objective,
        risk_level: handoff.risk_level.clone(),
        status: "active".to_string(),
        expires_at: parent_grant.expires_at,
        max_turns: remaining_budgets
            .max_turns
            .map(|v| v.min(policy_defaults.max_turns))
            .or(Some(policy_defaults.max_turns)),
        max_tool_calls: remaining_budgets
            .max_tool_calls
            .map(|v| v.min(policy_defaults.max_tool_calls))
            .or(Some(policy_defaults.max_tool_calls)),
        max_runtime_seconds: remaining_budgets
            .max_runtime_seconds
            .map(|v| v.min(policy_defaults.max_runtime_seconds))
            .or(Some(policy_defaults.max_runtime_seconds)),
        max_cost_usd_micros: remaining_budgets
            .max_cost_usd_micros
            .map(|v| v.min(policy_defaults.max_cost_usd_micros))
            .or(Some(policy_defaults.max_cost_usd_micros)),
        turns_used: 0,
        tool_calls_used: 0,
        cost_usd_micros_used: 0,
        semantic_scopes: if direct {
            empty_json_object()
        } else {
            handoff.semantic_scopes.clone()
        },
        memory_scope: child_handoff_memory_scope(&parent_grant.memory_scope),
        tool_scope: if direct {
            parent_grant.tool_scope.clone()
        } else {
            child_tool_scope_for_tools(&parent_grant.tool_scope, &specialist_version.tools)
        },
        connector_scope,
        approval_policy: parent_grant.approval_policy.clone(),
        external_effects,
        context_packet_id: None,
        policy_revision_id: parent_grant.policy_revision_id,
        immutable_args_hash: None,
        audit_trace_id: None,
        created_at: now,
        updated_at: now,
    };
    validate_task_grant_scope_objects(&child_grant)?;
    ensure_child_task_grant_within_parent_with_defaults(
        &parent_grant,
        &child_grant,
        &parent_defaults,
    )?;

    let agent_version_id = specialist_session.agent_version_id;
    let step = WorkflowStepRun {
        id: step_id,
        workflow_run_id: run.id,
        step_key: handoff.intent.clone(),
        step_type: "handoff".to_string(),
        agent_id: Some(target_agent.id),
        agent_version_id,
        session_id: Some(specialist_session.id),
        thread_id: Some(child_thread.id),
        handoff_id: Some(handoff.id),
        task_grant_id: Some(child_grant.id),
        environment_id: specialist_session.environment_id,
        status: assignment_handoff_step_status(assignment).to_string(),
        input_payload: json!({
            "agent_handoff_assignment_id": assignment.id,
            "agent_handoff_event_id": handoff.id,
            "manager_plan_id": manager_plan.id,
            "payload": handoff.payload.clone(),
            "semantic_scopes": assignment.semantic_scopes.clone(),
            "remote_computer_required": assignment.remote_computer_required,
            "initial_message": assignment.initial_message.clone()
        }),
        output_payload: empty_json_object(),
        artifact_ids,
        approval_ids: Vec::new(),
        tool_call_ids: Vec::new(),
        claimed_by_worker: None,
        claim_owner_version: 0,
        lease_expires_at: None,
        context_packet_id: None,
        external_run_ref: None,
        runtime_event_cursor: None,
        resume_after_event_seq: None,
        active_attempt_id: None,
        started_at: None,
        completed_at: None,
        scheduled_at: None,
        created_at: now,
        updated_at: now,
    };
    let (step, child_grant) = state
        .create_workflow_step_run_with_task_grant(step, child_grant)
        .await?;
    record_task_grant_issued(state, &child_grant, run.primary_session_id).await?;
    record_workflow_step_run_created(state, &run, &step).await?;
    Ok(Some((step, child_grant)))
}

fn assignment_handoff_step_status(assignment: &AgentHandoffAssignment) -> &'static str {
    if assignment.status == "waiting_remote_computer" {
        "requires_action"
    } else {
        "queued"
    }
}

/// Only materialize durable, content-bearing artifacts. Local paths and
/// runtime transport metadata do not confer read access in the receiving session.
fn transferable_handoff_artifact(artifact: &Artifact) -> Option<Value> {
    let mut content = match artifact.artifact_type.as_str() {
        "file" => json!({"text": artifact.content.get("text")?.as_str()?}),
        "markdown" => json!({"markdown": artifact.content.get("markdown")?.as_str()?}),
        "json" => {
            let mut value = artifact.content.clone();
            strip_handoff_diagnostics(&mut value);
            if value.is_object() {
                value
            } else {
                json!({"value": value})
            }
        }
        _ => return None,
    };
    content["source_artifact_id"] = json!(artifact.id);
    Some(content)
}

fn strip_handoff_diagnostics(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.retain(|name, value| {
                if matches!(
                    name.as_str(),
                    "stdout" | "stderr" | "logs" | "raw_events" | "raw_output"
                ) {
                    return false;
                }
                strip_handoff_diagnostics(value);
                true
            });
        }
        Value::Array(items) => items.iter_mut().for_each(strip_handoff_diagnostics),
        _ => {}
    }
}

pub(crate) async fn materialize_handoff_artifacts(
    state: &AppState,
    assignment: &AgentHandoffAssignment,
) -> Result<Vec<Uuid>, AppError> {
    let mut ids = Vec::new();
    let mut artifacts = state.list_artifacts(assignment.source_session_id).await?;
    artifacts.retain(|artifact| artifact.created_at <= assignment.created_at);
    artifacts.sort_by_key(|artifact| (artifact.created_at, artifact.id));
    for artifact in artifacts {
        let Some(mut content) = transferable_handoff_artifact(&artifact) else {
            continue;
        };
        if let Some(map) = content.as_object_mut() {
            map.insert(
                "handoff_input_assignment_id".to_string(),
                json!(assignment.id),
            );
        }
        let id =
            deterministic_record_id(assignment.id, "handoff-input", &[&artifact.id.to_string()]);
        state
            .insert_handoff_artifact_once(&Artifact {
                id,
                session_id: assignment.specialist_session_id,
                artifact_type: artifact.artifact_type,
                name: artifact.name,
                path: None,
                content,
                created_at: assignment.created_at,
            })
            .await?;
        ids.push(id);
    }
    if !ids.is_empty() {
        state
            .append_event_once(
                deterministic_record_id(assignment.id, "handoff-input-event", &[]),
                "system",
                Some(assignment.id),
                assignment.specialist_session_id,
                "agent_handoff.artifacts_materialized",
                json!({"agent_handoff_assignment_id": assignment.id, "artifact_ids": ids}),
            )
            .await?;
    }
    Ok(ids)
}

pub(crate) fn handoff_step_cancelled((step, run): &(WorkflowStepRun, WorkflowRun)) -> bool {
    matches!(step.status.as_str(), "cancelled" | "canceled")
        || matches!(run.status.as_str(), "cancelled" | "canceled")
}

pub(crate) async fn start_assigned_handoff_work(
    state: &AppState,
    assignment: &AgentHandoffAssignment,
    remote_attachment: bool,
) -> Result<(), AppError> {
    let handoff = state
        .get_agent_handoff_event(assignment.agent_handoff_event_id)
        .await?;
    if handoff.status != "accepted" || handoff.completion.is_some() {
        return Ok(());
    }
    let session = state.get_session(assignment.specialist_session_id).await?;
    let linked = verified_workflow_step_for_handoff(state, &handoff, Some(session.id)).await?;
    if session.status.is_terminal() || linked.as_ref().is_some_and(handoff_step_cancelled) {
        return Ok(());
    }
    if assignment.status == "assigned"
        && session.status == SessionStatus::Idle
        && !state.list_events(session.id).await?.iter().any(|event| {
            event.event_type == "session.status_running"
                && event.payload["reason"] == json!("agent handoff assignment started")
        })
    {
        set_managed_session_status(
            state,
            session.id,
            SessionStatus::Running,
            "agent handoff assignment started",
        )
        .await?;
    }
    // Only defined workflows dispatch through the step queue. Publishing a
    // user.message for them would also wake the native loop in PostgreSQL.
    // A direct handoff's step tracks accounting and completion only. It is
    // hidden from the board and cannot be claimed. Start its native loop
    // once, after the grant exists, preserving the Remote Computer wait.
    let step = linked
        .filter(|(_, run)| run.workflow_definition_id.is_some())
        .map(|(step, _)| step);
    let runs_via_workflow_step_queue = assignment.status == "assigned"
        && step
            .as_ref()
            .is_some_and(|step| !(remote_attachment && step.status == "requires_action"));
    if runs_via_workflow_step_queue {
        if let Some(message) = assignment.initial_message.as_ref() {
            state
                .append_event_once(
                    deterministic_record_id(assignment.id, "handoff-prompt-staged", &[]),
                    "system",
                    Some(assignment.id),
                    session.id,
                    "agent_handoff.prompt_staged",
                    json!({
                        "agent_handoff_assignment_id": assignment.id,
                        "message": message
                    }),
                )
                .await?;
        }
        return Ok(());
    }
    // PostgreSQL projects user.message to the session loop at insertion time.
    // Publish the original input only after the assignment projections exist.
    let initial_input = if let Some(message) = assignment.initial_message.as_ref() {
        Some(
            state
                .append_event_once(
                    deterministic_record_id(assignment.id, "handoff-initial-message", &[]),
                    "user",
                    None,
                    session.id,
                    "user.message",
                    json!({"message": message}),
                )
                .await?,
        )
    } else {
        None
    };
    // Keep the original message visible on waiting assignments. The session
    // loop already waits for Remote Computer attachment before model execution.
    if assignment.status != "assigned" {
        return Ok(());
    }
    if step.is_none()
        || (remote_attachment && step.is_some_and(|step| step.status == "requires_action"))
    {
        let event = state
            .append_event_once(
                deterministic_record_id(assignment.id, "handoff-start", &[]),
                "system",
                Some(assignment.id),
                session.id,
                "agent_handoff.started",
                json!({"agent_handoff_assignment_id": assignment.id}),
            )
            .await?;
        let event = if remote_attachment {
            &event
        } else {
            initial_input.as_ref().unwrap_or(&event)
        };
        if session_accepts_worker_execution(state, session.id).await?
            && !state
                .list_session_loop_jobs_for_session(session.id)
                .await?
                .iter()
                .any(|job| {
                    job.trigger_event_id == Some(event.id)
                        || job.processed_event_seq.is_some_and(|seq| seq >= event.seq)
                        || job
                            .pending_event_seq_start
                            .zip(job.pending_event_seq_end)
                            .is_some_and(|(start, end)| (start..=end).contains(&event.seq))
                })
        {
            project_session_event_to_loop_from(state, event, Some(1)).await?;
        }
    }
    Ok(())
}

pub(crate) async fn specialist_handoff_for_session(
    state: &AppState,
    session_id: Uuid,
) -> Result<Option<(AgentHandoffAssignment, AgentHandoffEvent)>, AppError> {
    for assignment in state
        .list_agent_handoff_assignments(Some(session_id))
        .await?
    {
        if assignment.specialist_session_id != session_id {
            continue;
        }
        let handoff = state
            .get_agent_handoff_event(assignment.agent_handoff_event_id)
            .await?;
        if handoff.status == "accepted" && handoff.completion.is_none() {
            return Ok(Some((assignment, handoff)));
        }
    }
    Ok(None)
}

async fn handoff_has_unresolved_actions(
    state: &AppState,
    session_id: Uuid,
) -> Result<bool, AppError> {
    Ok(state
        .list_approvals()
        .await?
        .iter()
        .any(|approval| approval.session_id == session_id && approval.status == "pending")
        || state
            .list_tool_calls(Some(session_id))
            .await?
            .iter()
            .any(|call| {
                matches!(
                    call.status.as_str(),
                    "running" | "waiting_approval" | "outcome_unknown"
                )
            }))
}

pub(crate) async fn validate_handoff_completion_scope(
    state: &AppState,
    handoff: &AgentHandoffEvent,
    assignment: Option<&AgentHandoffAssignment>,
    from_worker: bool,
    delivers_result: bool,
) -> Result<(), AppError> {
    if let Some(assignment) = assignment {
        if !from_worker
            && assignment.request_digest.is_some()
            && assignment.audit_trace_id.is_none()
        {
            return Err(AppError::conflict(
                "agent handoff assignment initialization in progress",
            ));
        }
        if assignment.status != "assigned" {
            return Err(AppError::conflict(
                "handoff is waiting for Remote Computer assignment",
            ));
        }
        if !from_worker
            && state
                .list_session_loop_jobs_for_session(assignment.specialist_session_id)
                .await?
                .iter()
                .any(|job| job.status == SessionLoopJobStatus::Running)
        {
            return Err(AppError::conflict(
                "handoff specialist session is owned by a worker",
            ));
        }
        // The legacy reason-only endpoint can close an administrative handoff
        // without delivering a result. Business completion keeps the action fence.
        if (from_worker || delivers_result || handoff.result_schema.is_some())
            && handoff_has_unresolved_actions(state, assignment.specialist_session_id).await?
        {
            return Err(AppError::conflict(
                "handoff has unresolved specialist actions",
            ));
        }
    }
    if let Some((step, run)) = verified_workflow_step_for_handoff(
        state,
        handoff,
        assignment.map(|a| a.specialist_session_id),
    )
    .await?
    {
        if let Some(reason) = workflow_run_execution_denial(&run.status) {
            return Err(AppError::conflict(reason));
        }
        if workflow_step_status_terminal(&step.status) {
            return Err(AppError::conflict("handoff workflow step is terminal"));
        }
        if !from_worker && step.status == "running" && step.claimed_by_worker.is_some() {
            return Err(AppError::conflict(
                "handoff workflow step is owned by a worker",
            ));
        }
    }
    Ok(())
}

pub(crate) enum HandoffSettlement {
    NotHandoff,
    Handled(Option<Box<WorkflowStepRun>>),
}

pub(crate) async fn finish_specialist_handoff_from_outputs(
    state: &AppState,
    job: &SessionLoopJob,
    worker_id: &str,
) -> Result<HandoffSettlement, AppError> {
    let Some(call) = successful_provider_completion_for_job(state, job).await? else {
        return Ok(HandoffSettlement::NotHandoff);
    };
    let Some(handoff_id) = call.args.get("agent_handoff_id") else {
        return Ok(HandoffSettlement::NotHandoff);
    };
    let handoff = state
        .get_agent_handoff_event(serde_json::from_value(handoff_id.clone())?)
        .await?;
    let assignment = state
        .get_agent_handoff_assignment_for_handoff(handoff.id)
        .await?
        .filter(|assignment| assignment.specialist_session_id == job.session_id)
        .ok_or_else(|| {
            AppError::conflict("completion does not belong to the handoff specialist")
        })?;
    let verified_step =
        verified_workflow_step_for_handoff(state, &handoff, Some(assignment.specialist_session_id))
            .await?;
    if matches!(handoff.status.as_str(), "failed" | "rejected") {
        let _ = cleanup_remote_computer_session_runtimes(
            state,
            job.session_id,
            "handoff already terminated",
        )
        .await;
        return Ok(HandoffSettlement::Handled(
            verified_step.map(|(step, _)| Box::new(step)),
        ));
    }
    if let Some((step, run)) = verified_step {
        if workflow_run_execution_denial(&run.status).is_some() {
            // The step and completion may have committed atomically before artifact copy,
            // audit insertion, cleanup, and the final audit link (even if the workflow
            // subsequently finished, failed, or was cancelled). Re-enter only the idempotent
            // tail for that already-committed result so audit_logs, artifacts, threads, and
            // leases never diverge or leak.
            if handoff.status == "accepted"
                && step.status == "completed"
                && step.task_grant_id == call.task_grant_id
                && step.session_id == Some(job.session_id)
                && let Some(saved) = handoff.completion.as_ref()
                && saved.assignment_id == Some(assignment.id)
                && saved.specialist_session_id == Some(job.session_id)
                && saved.source_tool_call_id == Some(call.id)
                && saved.result.as_ref() == call.args.get("handoff_result")
                && step.output_payload["agent_handoff_event_id"] == json!(handoff.id)
                && step.output_payload["agent_handoff_assignment_id"] == json!(assignment.id)
                && step.output_payload["source_tool_call_id"] == json!(call.id)
                && step.output_payload["result"] == json!(saved.result)
            {
                let mut completed_handoff = handoff.clone();
                completed_handoff.status = "completed".to_string();
                copy_handoff_output_artifacts(state, &completed_handoff, saved).await?;
                let audit = record_agent_handoff_audit_and_event(
                    state,
                    &completed_handoff,
                    "agent_handoff.completed",
                    saved.reason.clone(),
                )
                .await?;
                if run.status == "completed" {
                    finish_completed_workflow_session(state, &run).await?;
                }
                finalize_completed_handoff_projections(state, &completed_handoff, saved, audit.id)
                    .await?;
                return Ok(HandoffSettlement::Handled(Some(Box::new(step))));
            }
            let _ = cleanup_remote_computer_session_runtimes(
                state,
                job.session_id,
                "workflow run denied handoff completion",
            )
            .await;
            return Ok(HandoffSettlement::Handled(Some(Box::new(step))));
        }
        if step.status == "running" && step.claimed_by_worker.as_deref() != Some(worker_id) {
            state
                .adopt_workflow_step_for_loop(step.id, job, worker_id)
                .await?;
        }
    }
    if handoff.status == "accepted" && handoff.completion.is_none() {
        validate_handoff_completion_scope(state, &handoff, Some(&assignment), true, true).await?;
    }
    let (_, step) = commit_completed_handoff(
        state,
        handoff,
        Some(&assignment),
        call.args.get("handoff_result").cloned(),
        None,
        None,
        Some(call.id),
        Some(worker_id),
    )
    .await?;
    // Ensure Remote Computer leases on the specialist session are always released even if
    // commit_completed_handoff took an already-completed early return or recovered a parent
    // completion without a result payload.
    cleanup_remote_computer_session_runtimes(state, job.session_id, "specialist handoff completed")
        .await?;
    Ok(HandoffSettlement::Handled(step.map(Box::new)))
}

async fn copy_handoff_output_artifacts(
    state: &AppState,
    handoff: &AgentHandoffEvent,
    completion: &AgentHandoffCompletion,
) -> Result<(), AppError> {
    if let Some(session_id) = completion.specialist_session_id {
        let source_artifacts = state.list_artifacts(session_id).await?;
        for reference in &completion.artifacts {
            let artifact = source_artifacts
                .iter()
                .find(|artifact| artifact.id == reference.specialist_artifact_id)
                .ok_or_else(|| AppError::conflict("handoff output artifact is missing"))?;
            let content = transferable_handoff_artifact(artifact).ok_or_else(|| {
                AppError::conflict("handoff output artifact is no longer transferable")
            })?;
            state
                .insert_handoff_artifact_once(&Artifact {
                    id: reference.parent_artifact_id,
                    session_id: handoff.source_session_id,
                    artifact_type: artifact.artifact_type.clone(),
                    name: artifact.name.clone(),
                    path: None,
                    content,
                    created_at: handoff.updated_at,
                })
                .await?;
        }
    }
    Ok(())
}

async fn commit_completed_handoff(
    state: &AppState,
    mut handoff: AgentHandoffEvent,
    assignment: Option<&AgentHandoffAssignment>,
    result: Option<Value>,
    reason: Option<String>,
    subject_id: Option<String>,
    source_tool_call_id: Option<Uuid>,
    worker: Option<&str>,
) -> Result<(AgentHandoffEvent, Option<WorkflowStepRun>), AppError> {
    if handoff.audit_trace_id.is_some() && handoff.status == "completed" {
        let step = verified_workflow_step_for_handoff(
            state,
            &handoff,
            handoff
                .completion
                .as_ref()
                .and_then(|c| c.specialist_session_id),
        )
        .await?
        .map(|(step, _)| step);
        return Ok((handoff, step));
    }
    let mut committed_step_and_run: Option<(WorkflowStepRun, WorkflowRun)> = None;
    let mut step_previous_status: Option<String> = None;
    if handoff.status != "completed" && handoff.completion.is_none() {
        ensure_agent_handoff_transition(&handoff.status, "completed")?;
        validate_handoff_result_schema(result.as_ref(), handoff.result_schema.as_ref())?;
        let mut artifacts = Vec::new();
        if let Some(assignment) = assignment {
            for artifact in state
                .list_artifacts(assignment.specialist_session_id)
                .await?
            {
                let is_staged_input = artifact
                    .content
                    .get("handoff_input_assignment_id")
                    .and_then(Value::as_str)
                    == Some(&assignment.id.to_string())
                    || artifact.id
                        == deterministic_record_id(
                            assignment.id,
                            "handoff-input",
                            &[artifact
                                .content
                                .get("source_artifact_id")
                                .and_then(Value::as_str)
                                .unwrap_or_default()],
                        );
                if !is_staged_input && transferable_handoff_artifact(&artifact).is_some() {
                    artifacts.push(HandoffArtifact {
                        specialist_artifact_id: artifact.id,
                        parent_artifact_id: deterministic_record_id(
                            assignment.id,
                            "handoff-output",
                            &[&artifact.id.to_string()],
                        ),
                    });
                }
            }
            artifacts.sort_by_key(|artifact| artifact.specialist_artifact_id);
        }
        let pending_completion = AgentHandoffCompletion {
            result,
            reason,
            subject_id,
            source_tool_call_id,
            artifacts,
            assignment_id: assignment.map(|assignment| assignment.id),
            specialist_session_id: assignment.map(|assignment| assignment.specialist_session_id),
        };
        let (expected_step, next_step) = match verified_workflow_step_for_handoff(
            state,
            &handoff,
            pending_completion.specialist_session_id,
        )
        .await?
        {
            Some((step, run)) => {
                if let Some(denial) = workflow_run_execution_denial(&run.status) {
                    return Err(AppError::conflict(denial));
                }
                if workflow_step_status_terminal(&step.status) {
                    return Err(AppError::conflict(
                        "handoff workflow step is already terminal and cannot be completed",
                    ));
                }
                if let Some(worker) = worker
                    && step.status == "running"
                    && step.claimed_by_worker.as_deref() != Some(worker)
                {
                    return Err(AppError::conflict(
                        "handoff step claim has not been adopted",
                    ));
                }
                let next = build_completed_handoff_step(&step, &handoff, &pending_completion);
                (Some(step), Some(next))
            }
            None => (None, None),
        };
        let atomic = state
            .commit_agent_handoff_completion_atomically(
                handoff.id,
                pending_completion,
                expected_step.as_ref(),
                next_step,
                worker,
            )
            .await?;
        handoff = atomic.handoff;
        committed_step_and_run = atomic.step_and_run;
        step_previous_status = atomic.previous_step_status;
    } else if let Some(saved) = handoff.completion.as_ref() {
        committed_step_and_run =
            verified_workflow_step_for_handoff(state, &handoff, saved.specialist_session_id)
                .await?;
    }
    if handoff.audit_trace_id.is_some() && handoff.status == "completed" {
        return Ok((handoff, committed_step_and_run.map(|(step, _)| step)));
    }
    let Some(completion) = &handoff.completion else {
        // Rows completed before result delivery retain their original history.
        return Ok((handoff, None));
    };
    if let (Some((updated_step, run)), Some(prev_status)) =
        (&committed_step_and_run, &step_previous_status)
    {
        record_workflow_step_run_updated(state, run, updated_step, prev_status).await?;
    }
    handoff.status = "completed".to_string();
    copy_handoff_output_artifacts(state, &handoff, completion).await?;
    let audit = record_agent_handoff_audit_and_event(
        state,
        &handoff,
        "agent_handoff.completed",
        completion.reason.clone(),
    )
    .await?;
    let step = if let Some((updated_step, run)) = committed_step_and_run {
        if workflow_run_execution_denial(&run.status).is_none() {
            advance_workflow_graph_after_step_update(state, &run, &updated_step).await?;
        }
        Some(updated_step)
    } else {
        None
    };
    let handoff =
        finalize_completed_handoff_projections(state, &handoff, completion, audit.id).await?;
    Ok((handoff, step))
}

fn build_completed_handoff_step(
    step: &WorkflowStepRun,
    handoff: &AgentHandoffEvent,
    completion: &AgentHandoffCompletion,
) -> WorkflowStepRun {
    let mut next = step.clone();
    next.status = "completed".to_string();
    next.started_at = next.started_at.or(Some(handoff.updated_at));
    next.completed_at = Some(handoff.updated_at);
    next.updated_at = Utc::now();
    next.lease_expires_at = None;
    next.output_payload = json!({
        "agent_handoff_event_id": handoff.id,
        "agent_handoff_assignment_id": completion.assignment_id,
        "specialist_session_id": completion.specialist_session_id,
        "source_tool_call_id": completion.source_tool_call_id,
        "result": completion.result,
        "artifacts": completion.artifacts,
    });
    for id in completion
        .artifacts
        .iter()
        .map(|artifact| artifact.specialist_artifact_id)
    {
        if !next.artifact_ids.contains(&id) {
            next.artifact_ids.push(id);
        }
    }
    if let Some(id) = completion.source_tool_call_id
        && !next.tool_call_ids.contains(&id)
    {
        next.tool_call_ids.push(id);
    }
    next
}

fn handoff_completion_audit_id(handoff_id: Uuid) -> Uuid {
    deterministic_record_id(handoff_id, "handoff-completed-audit", &[])
}

async fn finalize_completed_handoff_projections(
    state: &AppState,
    handoff: &AgentHandoffEvent,
    completion: &AgentHandoffCompletion,
    audit_id: Uuid,
) -> Result<AgentHandoffEvent, AppError> {
    if let Some(session_id) = completion.specialist_session_id {
        if completion.source_tool_call_id.is_some() {
            close_completed_session_work(state, session_id, "specialist handoff completed").await?;
        } else if completion.result.is_some() || handoff.result_schema.is_some() {
            if session_accepts_worker_execution(state, session_id).await? {
                set_managed_session_status(
                    state,
                    session_id,
                    SessionStatus::Terminated,
                    "handoff completed by parent",
                )
                .await?;
            } else {
                close_completed_session_work(state, session_id, "handoff completed by parent")
                    .await?;
            }
        }
    }
    close_handoff_thread(state, handoff, "terminated", true).await?;
    state
        .link_agent_handoff_completion_audit(handoff.id, audit_id)
        .await
}

pub(crate) fn child_handoff_memory_scope(parent: &Value) -> Value {
    let mut memory_scope = parent.clone();
    if let Some(object) = memory_scope.as_object_mut()
        && object.contains_key("writeback_allowed")
    {
        object.insert("writeback_allowed".to_string(), json!(false));
    }
    memory_scope
}

pub(crate) fn child_tool_scope_for_tools(parent: &Value, tools: &[String]) -> Value {
    let agent_tools = tools.iter().map(String::as_str).collect::<HashSet<_>>();
    let mut scope = serde_json::Map::new();
    for key in ["read", "write", "external_write"] {
        let values = parent
            .get(key)
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .flat_map(|tool| {
                        if tool == "*" {
                            agent_tools.iter().copied().collect::<Vec<_>>()
                        } else if agent_tools.contains(tool) {
                            vec![tool]
                        } else {
                            Vec::new()
                        }
                    })
                    .map(|tool| Value::String(tool.to_string()))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        scope.insert(key.to_string(), Value::Array(values));
    }
    Value::Object(scope)
}

pub(crate) fn child_connector_scopes_for_agent_version(
    parent_connector_scope: &Value,
    parent_external_effects: &Value,
    agent_version: &AgentVersion,
) -> Result<(Value, Value), AppError> {
    if !agent_version
        .tools
        .iter()
        .any(|tool| tool == "native.connector.call")
    {
        return Ok((
            parent_connector_scope.clone(),
            parent_external_effects.clone(),
        ));
    }

    let Some(agent_connector_scope) = agent_version.approval_policy.get("connector_scope") else {
        return Ok(deny_child_native_connector_scope(
            parent_connector_scope,
            parent_external_effects,
        ));
    };
    if !agent_connector_scope.is_object() {
        return Err(AppError::bad_request(
            "agent version connector_scope policy must be an object",
        ));
    }
    if agent_connector_scope.get("mode").and_then(Value::as_str) != Some("commit_write") {
        return Ok(deny_child_native_connector_scope(
            parent_connector_scope,
            parent_external_effects,
        ));
    }
    let agent_external_effects = agent_version
        .approval_policy
        .get("external_effects")
        .unwrap_or(&Value::Null);
    if !agent_external_effects.is_null() && !agent_external_effects.is_object() {
        return Err(AppError::bad_request(
            "agent version external_effects policy must be an object",
        ));
    }

    let mut child_connector_scope = parent_connector_scope.clone();
    let child_object = child_connector_scope.as_object_mut().ok_or_else(|| {
        AppError::bad_request("parent task grant connector_scope must be an object")
    })?;
    let parent_bindings = native_operation_bindings(parent_connector_scope)?;
    let agent_bindings = native_operation_bindings(agent_connector_scope)?;
    let retained_bindings = match (parent_bindings.as_ref(), agent_bindings.as_ref()) {
        (Some(parent), Some(agent)) => agent
            .iter()
            .filter(|binding| {
                parent.contains(binding)
                    && native_operation_binding_within_scope(binding, parent_connector_scope)
                    && native_operation_binding_within_scope(binding, agent_connector_scope)
            })
            .cloned()
            .collect::<Vec<_>>(),
        _ => Vec::new(),
    };

    let connector_ids = retained_bindings
        .iter()
        .filter_map(|binding| binding.get("connector_id").and_then(Value::as_str))
        .map(str::to_string)
        .collect::<BTreeSet<_>>();
    let operation_ids = retained_bindings
        .iter()
        .filter_map(|binding| binding.get("operation").and_then(Value::as_str))
        .map(str::to_string)
        .collect::<BTreeSet<_>>();
    let side_effect_classes = retained_bindings
        .iter()
        .filter_map(|binding| binding.get("side_effect_class").and_then(Value::as_str))
        .map(str::to_string)
        .collect::<BTreeSet<_>>();

    child_object.insert("allowed_connector_ids".to_string(), json!(connector_ids));
    child_object.insert("allowed_tool_names".to_string(), json!(operation_ids));
    child_object.insert(
        "side_effect_classes".to_string(),
        json!(side_effect_classes),
    );
    if parent_bindings.is_some() {
        child_object.insert(
            "native_operation_bindings".to_string(),
            Value::Array(retained_bindings),
        );
    }
    if let (Some(parent_tenant_scope), Some(agent_tenant_scope)) = (
        parent_connector_scope.get("tenant_scope"),
        agent_connector_scope.get("tenant_scope"),
    ) && agent_tenant_scope
        .as_object()
        .is_some_and(|scope| !scope.is_empty())
        && json_scope_contains(parent_tenant_scope, agent_tenant_scope)
    {
        child_object.insert("tenant_scope".to_string(), agent_tenant_scope.clone());
    }

    let child_external_effects = intersect_external_effects(
        parent_external_effects,
        agent_external_effects,
        &side_effect_classes,
    )?;
    Ok((child_connector_scope, child_external_effects))
}

fn deny_child_native_connector_scope(
    parent_connector_scope: &Value,
    parent_external_effects: &Value,
) -> (Value, Value) {
    let mut connector_scope = parent_connector_scope.clone();
    if let Some(object) = connector_scope.as_object_mut() {
        for key in [
            "allowed_connector_ids",
            "allowed_tool_names",
            "side_effect_classes",
        ] {
            object.insert(key.to_string(), json!([]));
        }
        if object.contains_key("native_operation_bindings") {
            object.insert("native_operation_bindings".to_string(), json!([]));
        }
    }
    let external_effects = parent_external_effects
        .as_object()
        .map(|effects| {
            Value::Object(
                effects
                    .keys()
                    .map(|key| (key.clone(), json!(false)))
                    .collect(),
            )
        })
        .unwrap_or_else(empty_json_object);
    (connector_scope, external_effects)
}

fn native_operation_bindings(scope: &Value) -> Result<Option<Vec<Value>>, AppError> {
    let Some(bindings) = scope.get("native_operation_bindings") else {
        return Ok(None);
    };
    let bindings = bindings.as_array().ok_or_else(|| {
        AppError::bad_request("connector_scope native_operation_bindings must be an array")
    })?;
    Ok(Some(bindings.clone()))
}

fn native_operation_binding_within_scope(binding: &Value, scope: &Value) -> bool {
    let Some(connector_id) = binding.get("connector_id").and_then(Value::as_str) else {
        return false;
    };
    let Some(operation) = binding.get("operation").and_then(Value::as_str) else {
        return false;
    };
    let Some(side_effect_class) = binding.get("side_effect_class").and_then(Value::as_str) else {
        return false;
    };
    json_string_array_contains(scope.get("allowed_connector_ids"), connector_id)
        && json_string_array_contains(scope.get("allowed_tool_names"), operation)
        && json_string_array_contains(scope.get("side_effect_classes"), side_effect_class)
}

fn intersect_external_effects(
    parent: &Value,
    agent: &Value,
    allowed_side_effects: &BTreeSet<String>,
) -> Result<Value, AppError> {
    let parent = parent
        .as_object()
        .ok_or_else(|| AppError::bad_request("parent external_effects must be an object"))?;
    let agent = agent.as_object();
    Ok(Value::Object(
        parent
            .iter()
            .map(|(key, value)| {
                let allowed = value.as_bool() == Some(true)
                    && allowed_side_effects.contains(key.as_str())
                    && agent
                        .and_then(|effects| effects.get(key))
                        .and_then(Value::as_bool)
                        == Some(true);
                (key.clone(), json!(allowed))
            })
            .collect(),
    ))
}

// Once the specialist has ended, an unfinished assignment cannot be resumed.
// The store still refuses transitions while an initializer holds the lock.
pub(crate) async fn ended_workflow_specialist(
    state: &AppState,
    assignment: &AgentHandoffAssignment,
) -> Result<bool, AppError> {
    let session = state.get_session(assignment.specialist_session_id).await?;
    Ok(
        session.status.is_terminal()
            && workflow_run_for_session(state, session.id).await?.is_some(),
    )
}

pub(crate) async fn transition_agent_handoff_event(
    state: AppState,
    id: Uuid,
    headers: HeaderMap,
    input: TransitionAgentHandoffEvent,
    next_status: &str,
) -> Result<Json<AgentHandoffEvent>, AppError> {
    let current = state.get_agent_handoff_event(id).await?;
    let permission = if next_status == "accepted"
        && (current.approval_required || current.risk_level == "high")
    {
        Permission::ApprovalsDecide
    } else {
        Permission::SessionsRun
    };
    let principal = authorized_resource_principal(
        &state,
        &headers,
        permission,
        "session",
        Some(current.source_session_id),
    )
    .await?;
    let terminal_transition = matches!(next_status, "completed" | "failed" | "rejected");
    if !terminal_transition {
        state
            .ensure_session_runnable(current.source_session_id)
            .await?;
    }
    if crate::store_entities::agent_release_enforcement_required() && !terminal_transition {
        require_active_task_grant_for_session(&state, current.source_session_id).await?;
    }
    if next_status == "completed" {
        let assignment = state
            .get_agent_handoff_assignment_for_handoff(current.id)
            .await?;
        if assignment
            .as_ref()
            .is_some_and(|a| a.request_digest.is_some() && a.audit_trace_id.is_none())
        {
            return Err(AppError::conflict(
                "agent handoff assignment initialization in progress",
            ));
        }
        if current.status != "completed" && current.completion.is_none() {
            validate_handoff_completion_scope(
                &state,
                &current,
                assignment.as_ref(),
                false,
                input.result.is_some(),
            )
            .await?;
            Box::pin(crate::session_person::before_instruction(
                &state,
                current.source_session_id,
                &headers,
                "/api/agent-handoffs/{id}/complete",
            ))
            .await?;
        }
        let (updated, _) = commit_completed_handoff(
            &state,
            current,
            assignment.as_ref(),
            input.result,
            input.reason,
            Some(principal.subject_id),
            None,
            None,
        )
        .await?;
        return Ok(Json(updated));
    }
    ensure_agent_handoff_transition(&current.status, next_status)?;
    if let Some(assignment) = state
        .get_agent_handoff_assignment_for_handoff(current.id)
        .await?
        && assignment.request_digest.is_some()
        && assignment.audit_trace_id.is_none()
        && (next_status != "failed" || !ended_workflow_specialist(&state, &assignment).await?)
    {
        return Err(AppError::conflict(
            "agent handoff assignment initialization in progress",
        ));
    }
    // Run CAS transition BEFORE appending transition audit/events so a lost CAS race
    // never records false failure/rejection audit entries, then link the persisted audit_trace_id
    // after audit_logs insertion so Postgres FK agent_handoff_events_audit_trace_id_fkey holds.
    let updated = state
        .update_agent_handoff_event_status(current.id, &current.status, next_status, None)
        .await?;
    let event_type = format!("agent_handoff.{next_status}");
    let audit =
        record_agent_handoff_audit_and_event(&state, &updated, &event_type, input.reason).await?;
    let updated = state
        .link_agent_handoff_event_audit(updated.id, next_status, audit.id)
        .await?;
    if next_status == "failed" {
        if let Some((step, run)) =
            verified_workflow_step_for_handoff(&state, &updated, None).await?
            && !workflow_step_status_terminal(&step.status)
        {
            let now = Utc::now();
            let mut next = step.clone();
            next.status = "failed".to_string();
            next.started_at = next.started_at.or(Some(now));
            next.completed_at = Some(now);
            next.updated_at = now;
            let updated_step = state.update_workflow_step_run(next).await?;
            record_workflow_step_run_updated(&state, &run, &updated_step, &step.status).await?;
            advance_workflow_graph_after_step_update(&state, &run, &updated_step).await?;
        }
        close_handoff_thread(&state, &updated, "failed", false).await?;
    }
    Ok(Json(handoff_readback(updated)))
}

pub(crate) fn handoff_readback(mut event: AgentHandoffEvent) -> AgentHandoffEvent {
    if event.status != "completed" {
        event.completion = None;
    }
    event
}

async fn close_handoff_thread(
    state: &AppState,
    handoff: &AgentHandoffEvent,
    status: &str,
    idempotent: bool,
) -> Result<(), AppError> {
    let Some(mut thread) = state.session_thread_for_handoff(handoff.id).await? else {
        return Ok(());
    };
    if thread.status != status {
        thread = state
            .update_session_thread_status(thread.id, status)
            .await?;
    }
    for session_id in [
        Some(handoff.source_session_id),
        thread.specialist_session_id,
    ]
    .into_iter()
    .flatten()
    {
        let payload = session_thread_event_payload(&thread);
        if idempotent {
            state
                .append_event_once(
                    deterministic_record_id(
                        handoff.id,
                        "handoff-thread-completed",
                        &[&session_id.to_string()],
                    ),
                    "system",
                    Some(thread.id),
                    session_id,
                    "thread.status_changed",
                    payload,
                )
                .await?;
        } else {
            state
                .append_event(
                    "system",
                    Some(thread.id),
                    session_id,
                    "thread.status_changed",
                    payload,
                )
                .await?;
        }
    }
    Ok(())
}

pub(crate) async fn record_agent_handoff_audit_and_event(
    state: &AppState,
    handoff: &AgentHandoffEvent,
    action: &str,
    reason: Option<String>,
) -> Result<AuditLog, AppError> {
    let mut details = json!({
        "agent_handoff_event_id": handoff.id,
        "source_session_id": handoff.source_session_id,
        "source_agent_id": handoff.source_agent_id,
        "target_agent_id": handoff.target_agent_id,
        "manager_plan_id": handoff.manager_plan_id,
        "intent": handoff.intent,
        "schema_version": handoff.schema_version,
        "risk_level": handoff.risk_level,
        "approval_required": handoff.approval_required,
        "semantic_scopes": handoff.semantic_scopes,
        "runtime_profile_id": handoff.runtime_profile_id,
        "remote_computer_required": handoff.remote_computer_required,
        "status": handoff.status,
        "reason": reason,
    });
    if action != "agent_handoff.completed" {
        details["review_status"] = json!(handoff.review_status);
        details["human_escalation_status"] = json!(handoff.human_escalation_status);
    }
    if action == "agent_handoff.completed"
        && let Some(completion) = &handoff.completion
    {
        details["result"] = json!(completion.result);
        details["agent_handoff_assignment_id"] = json!(completion.assignment_id);
        details["specialist_session_id"] = json!(completion.specialist_session_id);
        details["source_tool_call_id"] = json!(completion.source_tool_call_id);
        details["source_subject"] = json!(completion.subject_id);
        details["artifacts"] = json!(completion.artifacts);
        let actor_id = completion
            .source_tool_call_id
            .map(|_| handoff.target_agent_id);
        let actor_type = if completion.source_tool_call_id.is_some() {
            "agent"
        } else {
            "user"
        };
        for session_id in [
            Some(handoff.source_session_id),
            completion.specialist_session_id,
        ]
        .into_iter()
        .flatten()
        {
            state
                .append_event_once(
                    deterministic_record_id(
                        handoff.id,
                        "handoff-completed",
                        &[&session_id.to_string()],
                    ),
                    actor_type,
                    actor_id,
                    session_id,
                    action,
                    details.clone(),
                )
                .await?;
        }
        let mut audit = new_audit_log(
            Some(handoff.source_session_id),
            actor_type,
            actor_id,
            action,
            "agent_handoff_event",
            Some(handoff.id),
            details,
        );
        audit.id = handoff_completion_audit_id(handoff.id);
        return state.append_audit_log(audit).await;
    }
    state
        .append_event(
            "agent",
            Some(handoff.source_agent_id),
            handoff.source_session_id,
            action,
            details.clone(),
        )
        .await?;
    let audit = new_audit_log(
        Some(handoff.source_session_id),
        "agent",
        Some(handoff.source_agent_id),
        action,
        "agent_handoff_event",
        Some(handoff.id),
        details,
    );
    state.append_audit_log(audit).await
}

pub(crate) async fn record_agent_handoff_assignment_audit_and_events(
    state: &AppState,
    assignment: &AgentHandoffAssignment,
    handoff: &AgentHandoffEvent,
) -> Result<AuditLog, AppError> {
    let details = json!({
        "agent_handoff_assignment_id": assignment.id,
        "agent_handoff_event_id": assignment.agent_handoff_event_id,
        "manager_plan_id": assignment.manager_plan_id,
        "source_session_id": assignment.source_session_id,
        "specialist_session_id": assignment.specialist_session_id,
        "source_agent_id": assignment.source_agent_id,
        "target_agent_id": assignment.target_agent_id,
        "intent": handoff.intent,
        "risk_level": handoff.risk_level,
        "approval_required": handoff.approval_required,
        "semantic_scopes": assignment.semantic_scopes,
        "runtime_profile_id": assignment.runtime_profile_id,
        "remote_computer_required": assignment.remote_computer_required,
        "remote_computer_job_assignment_id": assignment.remote_computer_job_assignment_id,
        "status": assignment.status,
        "assigned_by": assignment.assigned_by,
        "metadata": assignment.metadata,
    });
    state
        .append_event_once(
            deterministic_record_id(assignment.id, "handoff-assigned", &[]),
            "agent",
            Some(assignment.source_agent_id),
            assignment.source_session_id,
            "agent_handoff.assigned",
            details.clone(),
        )
        .await?;
    state
        .append_event_once(
            deterministic_record_id(assignment.id, "handoff-assignment-received", &[]),
            "agent",
            Some(assignment.source_agent_id),
            assignment.specialist_session_id,
            "agent_handoff.assignment_received",
            details.clone(),
        )
        .await?;
    let mut audit = new_audit_log(
        Some(assignment.source_session_id),
        "agent",
        Some(assignment.source_agent_id),
        "agent_handoff.assigned",
        "agent_handoff_assignment",
        Some(assignment.id),
        details,
    );
    audit.id = deterministic_record_id(assignment.id, "handoff-assignment-audit", &[]);
    state.append_audit_log(audit).await
}

pub(crate) async fn record_agent_handoff_assignment_remote_computer_event(
    state: &AppState,
    assignment: &AgentHandoffAssignment,
    remote_assignment: &RemoteComputerJobAssignment,
) -> Result<(), AppError> {
    let details = json!({
        "agent_handoff_assignment_id": assignment.id,
        "agent_handoff_event_id": assignment.agent_handoff_event_id,
        "manager_plan_id": assignment.manager_plan_id,
        "source_session_id": assignment.source_session_id,
        "specialist_session_id": assignment.specialist_session_id,
        "remote_computer_job_assignment_id": remote_assignment.id,
        "execution_job_id": remote_assignment.execution_job_id,
        "remote_computer_id": remote_assignment.remote_computer_id,
        "lease_id": remote_assignment.lease_id,
        "status": assignment.status,
        "metadata": assignment.metadata,
    });
    state
        .append_event(
            "system",
            Some(remote_assignment.id),
            assignment.source_session_id,
            "agent_handoff.remote_computer_assignment_attached",
            details.clone(),
        )
        .await?;
    state
        .append_event(
            "system",
            Some(remote_assignment.id),
            assignment.specialist_session_id,
            "agent_handoff.remote_computer_assignment_attached",
            details.clone(),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(assignment.specialist_session_id),
            "system",
            Some(remote_assignment.id),
            "agent_handoff.remote_computer_assignment_attached",
            "agent_handoff_assignment",
            Some(assignment.id),
            details,
        ))
        .await?;
    Ok(())
}

pub(crate) async fn create_handoff_session_thread(
    state: &AppState,
    assignment: &AgentHandoffAssignment,
    handoff: &AgentHandoffEvent,
    specialist_session: &Session,
    parent_thread_id: Option<Uuid>,
) -> Result<SessionThread, AppError> {
    if let Some(existing) = state.session_thread_for_handoff(handoff.id).await? {
        return Ok(existing);
    }
    let now = Utc::now();
    state
        .create_session_thread(SessionThread {
            id: Uuid::new_v4(),
            session_id: handoff.source_session_id,
            parent_thread_id,
            thread_kind: "specialist".to_string(),
            agent_id: assignment.target_agent_id,
            agent_version_id: specialist_session.agent_version_id,
            environment_id: specialist_session.environment_id,
            source_handoff_id: Some(handoff.id),
            specialist_session_id: Some(specialist_session.id),
            status: if assignment.status == "waiting_remote_computer" {
                "waiting_environment".to_string()
            } else {
                "running".to_string()
            },
            title: specialist_session.title.clone(),
            context: json!({
                "origin": "agent_handoff",
                "agent_handoff_assignment_id": assignment.id,
                "agent_handoff_event_id": handoff.id,
                "manager_plan_id": assignment.manager_plan_id,
                "intent": handoff.intent,
                "risk_level": handoff.risk_level,
                "approval_required": handoff.approval_required,
                "semantic_scopes": assignment.semantic_scopes,
                "remote_computer_required": assignment.remote_computer_required,
                "remote_computer_job_assignment_id": assignment.remote_computer_job_assignment_id
            }),
            created_at: now,
            updated_at: now,
        })
        .await
}

pub(crate) async fn record_manager_agent_plan_audit_and_event(
    state: &AppState,
    plan: &ManagerAgentPlan,
    action: &str,
) -> Result<AuditLog, AppError> {
    let details = json!({
        "manager_agent_plan_id": plan.id,
        "session_id": plan.session_id,
        "manager_agent_id": plan.manager_agent_id,
        "work_item_id": plan.work_item_id,
        "specialist_agent_id": plan.specialist_agent_id,
        "risk_classification": plan.risk_classification,
        "status": plan.status,
        "task_intake": plan.task_intake,
        "decomposition": plan.decomposition,
        "specialist_selection": plan.specialist_selection,
        "review": plan.review,
    });
    state
        .append_event(
            "agent",
            Some(plan.manager_agent_id),
            plan.session_id,
            action,
            details.clone(),
        )
        .await?;
    state
        .append_audit_log(new_audit_log(
            Some(plan.session_id),
            "agent",
            Some(plan.manager_agent_id),
            action,
            "manager_agent_plan",
            Some(plan.id),
            details,
        ))
        .await
}

pub(crate) async fn record_manager_agent_plan_work_item_activity(
    state: &AppState,
    plan: &ManagerAgentPlan,
    action: &str,
) -> Result<(), AppError> {
    let Some(work_item_id) = plan.work_item_id else {
        return Ok(());
    };
    let summary = match action {
        "manager_plan.created" => format!("Created manager plan: {}", plan.id),
        "manager_plan.reviewed" => format!("Reviewed manager plan with status: {}", plan.status),
        _ => format!("Updated manager plan: {}", plan.id),
    };
    state
        .append_work_item_activity_entry(
            work_item_id,
            action,
            Some(plan.manager_agent_id.to_string()),
            Some("manager_agent_plan"),
            Some(plan.id),
            summary,
            json!({
                "manager_agent_plan_id": plan.id,
                "session_id": plan.session_id,
                "manager_agent_id": plan.manager_agent_id,
                "specialist_agent_id": plan.specialist_agent_id,
                "risk_classification": plan.risk_classification,
                "status": plan.status,
                "review": plan.review,
            }),
        )
        .await?;
    Ok(())
}
