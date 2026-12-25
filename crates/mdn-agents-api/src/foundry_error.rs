use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::AppError;

pub(crate) const DEFAULT_GRAPH_TRAVERSAL_LIMIT: u64 = 50;
pub(crate) const MAX_FOLLOW_LINKS_LIMIT: u64 = 500;
pub(crate) const MAX_EXPLORE_GRAPH_LIMIT: u64 = 150;
pub(crate) const MAX_OBJECT_SET_QUERY_LIMIT: u64 = 100;

pub(crate) const DEFAULT_RATE_LIMIT_RETRY_AFTER_MS: u64 = 1_000;
pub(crate) const DEFAULT_MAX_FOUNDRY_RETRY_AFTER_MS: u64 = 60_000;
pub(crate) const DEFAULT_RATE_LIMIT_IN_CALL_MAX_SLEEP_MS: u64 = 2_000;
pub(crate) const DEFAULT_RATE_LIMIT_MAX_INLINE_RETRIES: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum FoundryErrorCode {
    RateLimited,
    Conflict,
    ObjectSetLimitExceeded,
    PreconditionFailed,
    ValidationError,
    NotFound,
    Unauthorized,
    Forbidden,
    McpCircuitOpen,
    OtherDeterministic(String),
}

impl FoundryErrorCode {
    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::RateLimited => "RATE_LIMITED",
            Self::Conflict => "CONFLICT",
            Self::ObjectSetLimitExceeded => "OBJECT_SET_LIMIT_EXCEEDED",
            Self::PreconditionFailed => "PRECONDITION_FAILED",
            Self::ValidationError => "VALIDATION_ERROR",
            Self::NotFound => "NOT_FOUND",
            Self::Unauthorized => "UNAUTHORIZED",
            Self::Forbidden => "FORBIDDEN",
            Self::McpCircuitOpen => "MCP_CIRCUIT_OPEN",
            Self::OtherDeterministic(code) => code.as_str(),
        }
    }

    pub(crate) fn parse_known(raw: &str) -> Option<Self> {
        let normalized = raw.trim().to_ascii_uppercase().replace('-', "_");
        match normalized.as_str() {
            "RATE_LIMITED" | "TOO_MANY_REQUESTS" | "THROTTLED" => Some(Self::RateLimited),
            "OBJECT_SET_LIMIT_EXCEEDED"
            | "CARDINALITY_LIMIT_EXCEEDED"
            | "GRAPH_LIMIT_EXCEEDED"
            | "FANOUT_LIMIT_EXCEEDED"
            | "LINK_OVERFLOW" => Some(Self::ObjectSetLimitExceeded),
            "CONFLICT" | "STALE_BASE" | "VERSION_CONFLICT" | "OPTIMISTIC_LOCK_CONFLICT" => {
                Some(Self::Conflict)
            }
            "PRECONDITION_FAILED" => Some(Self::PreconditionFailed),
            "VALIDATION_ERROR" | "INVALID_ARGUMENT" | "BAD_REQUEST" | "SCHEMA_VALIDATION_ERROR" => {
                Some(Self::ValidationError)
            }
            "NOT_FOUND" | "OBJECT_NOT_FOUND" | "ONTOLOGY_NOT_FOUND" => Some(Self::NotFound),
            "UNAUTHORIZED" | "UNAUTHENTICATED" | "INVALID_TOKEN" => Some(Self::Unauthorized),
            "FORBIDDEN" | "PERMISSION_DENIED" | "ACCESS_DENIED" | "CLEARANCE_DENIED" => {
                Some(Self::Forbidden)
            }
            "MCP_CIRCUIT_OPEN" => Some(Self::McpCircuitOpen),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FoundryStructuredError {
    pub(crate) code: FoundryErrorCode,
    pub(crate) http_status: Option<u16>,
    pub(crate) message: String,
    pub(crate) retryable: bool,
    pub(crate) retry_after_ms: Option<u64>,
    pub(crate) upstream_limit: Option<u64>,
    pub(crate) next_cursor: Option<String>,
}

impl FoundryStructuredError {
    pub(crate) fn is_rate_limited(&self) -> bool {
        self.code == FoundryErrorCode::RateLimited
    }

    pub(crate) fn is_object_set_limit_exceeded(&self) -> bool {
        self.code == FoundryErrorCode::ObjectSetLimitExceeded
    }

    pub(crate) fn narrowing_hint(&self, tool_name: Option<&str>) -> Option<String> {
        if !self.is_object_set_limit_exceeded() {
            return None;
        }
        let tool = tool_name.unwrap_or("graph traversal");
        Some(format!(
            "Foundry cardinality limit exceeded for '{tool}'. Narrow the query with a smaller `limit`, explicit `where`/`filter` predicates, lower `depth`, or paginate with `cursor`."
        ))
    }

    pub(crate) fn into_app_error(self, tool_name: Option<&str>) -> AppError {
        let code_str = self.code.as_str();
        let prefix = match tool_name {
            Some(tool) => format!("MCP tool {tool} failed ({code_str})"),
            None => format!("Foundry MCP request failed ({code_str})"),
        };
        let message = if self.message.trim().is_empty() {
            prefix
        } else {
            format!("{prefix}: {}", self.message.trim())
        };

        let mut details = json!({
            "code": code_str,
            "retryable": self.retryable,
            "execution_outcome_known": true,
        });
        if let Some(http_status) = self.http_status {
            details["http_status"] = json!(http_status);
        }
        if let Some(retry_after_ms) = self.retry_after_ms {
            details["retry_after_ms"] = json!(retry_after_ms);
        }
        if let Some(upstream_limit) = self.upstream_limit {
            details["upstream_limit"] = json!(upstream_limit);
        }
        if let Some(next_cursor) = self.next_cursor.as_deref() {
            details["next_cursor"] = json!(next_cursor);
        }
        if let Some(hint) = self.narrowing_hint(tool_name) {
            details["narrowing_hint"] = json!(hint);
        }

        match self.code {
            FoundryErrorCode::RateLimited => {
                let bounded_ms = clamp_retry_after_ms(
                    self.retry_after_ms
                        .unwrap_or(DEFAULT_RATE_LIMIT_RETRY_AFTER_MS),
                );
                details["retry_after_ms"] = json!(bounded_ms);
                details["retryable"] = json!(self.retryable);
                let err = AppError::too_many_requests(message)
                    .with_error_code(code_str)
                    .with_structured_details(details);
                if self.retryable {
                    err.with_retryable_pre_execution_outcome(Some(bounded_ms))
                } else {
                    err.with_known_execution_outcome()
                        .with_retry_after_ms(Some(bounded_ms))
                }
            }
            FoundryErrorCode::Conflict | FoundryErrorCode::ObjectSetLimitExceeded => {
                AppError::conflict(message)
                    .with_known_execution_outcome()
                    .with_error_code(code_str)
                    .with_structured_details(details)
            }
            FoundryErrorCode::PreconditionFailed => {
                let base = if self.http_status == Some(StatusCode::CONFLICT.as_u16()) {
                    AppError::conflict(message)
                } else {
                    AppError::precondition_failed(message)
                };
                base.with_known_execution_outcome()
                    .with_error_code(code_str)
                    .with_structured_details(details)
            }
            FoundryErrorCode::Unauthorized | FoundryErrorCode::Forbidden => {
                AppError::forbidden(message)
                    .with_known_execution_outcome()
                    .with_error_code(code_str)
                    .with_structured_details(details)
            }
            FoundryErrorCode::NotFound => AppError::not_found(message)
                .with_known_execution_outcome()
                .with_error_code(code_str)
                .with_structured_details(details),
            FoundryErrorCode::McpCircuitOpen => {
                let bounded_ms = self
                    .retry_after_ms
                    .map(clamp_retry_after_ms)
                    .unwrap_or(DEFAULT_RATE_LIMIT_RETRY_AFTER_MS);
                AppError::service_unavailable(message)
                    .with_retryable_pre_execution_outcome(Some(bounded_ms))
                    .with_error_code(code_str)
                    .with_structured_details(details)
            }
            FoundryErrorCode::ValidationError | FoundryErrorCode::OtherDeterministic(_) => {
                let base = self
                    .http_status
                    .and_then(|raw| StatusCode::from_u16(raw).ok())
                    .filter(|st| st.is_client_error() && *st != StatusCode::REQUEST_TIMEOUT)
                    .map(|st| AppError::from_status(st, message.clone()))
                    .unwrap_or_else(|| AppError::bad_request(message));
                base.with_known_execution_outcome()
                    .with_error_code(code_str)
                    .with_structured_details(details)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum FoundryHttpErrorClassification {
    Deterministic(FoundryStructuredError),
    Ambiguous {
        status: StatusCode,
        message: String,
        is_infrastructure_failure: bool,
    },
}

pub(crate) fn max_foundry_retry_after_ms() -> u64 {
    std::env::var("MDN_AGENTS_FOUNDRY_MAX_RETRY_AFTER_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|v| v.clamp(100, 300_000))
        .unwrap_or(DEFAULT_MAX_FOUNDRY_RETRY_AFTER_MS)
}

pub(crate) fn rate_limit_in_call_max_sleep_ms() -> u64 {
    std::env::var("MDN_AGENTS_MCP_RATE_LIMIT_IN_CALL_MAX_SLEEP_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|v| v.clamp(0, max_foundry_retry_after_ms()))
        .unwrap_or(DEFAULT_RATE_LIMIT_IN_CALL_MAX_SLEEP_MS)
}

pub(crate) fn rate_limit_max_inline_retries() -> u32 {
    std::env::var("MDN_AGENTS_MCP_RATE_LIMIT_MAX_INLINE_RETRIES")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .map(|v| v.min(5))
        .unwrap_or(DEFAULT_RATE_LIMIT_MAX_INLINE_RETRIES)
}

pub(crate) fn clamp_retry_after_ms(raw_ms: u64) -> u64 {
    raw_ms.clamp(1, max_foundry_retry_after_ms())
}

pub(crate) fn parse_retry_after_header(headers: &HeaderMap) -> Option<u64> {
    let raw = headers
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())?;
    if let Ok(seconds) = raw.parse::<u64>() {
        return Some(clamp_retry_after_ms(seconds.saturating_mul(1_000).max(1)));
    }
    if let Ok(seconds_f64) = raw.parse::<f64>()
        && seconds_f64.is_finite()
        && seconds_f64 > 0.0
    {
        let ms = (seconds_f64 * 1_000.0).ceil() as u64;
        return Some(clamp_retry_after_ms(ms.max(1)));
    }
    if let Ok(target) = DateTime::parse_from_rfc2822(raw) {
        let delta_ms = target
            .with_timezone(&chrono::Utc)
            .signed_duration_since(chrono::Utc::now())
            .num_milliseconds();
        if delta_ms > 0 {
            return Some(clamp_retry_after_ms(delta_ms as u64));
        }
        return Some(1);
    }
    None
}

#[derive(Debug, Default)]
struct ParsedFoundryPayload {
    code_raw: Option<String>,
    message: Option<String>,
    retryable: Option<bool>,
    retry_after_ms: Option<u64>,
    upstream_limit: Option<u64>,
    next_cursor: Option<String>,
}

fn extract_u64_field(obj: &Map<String, Value>, keys: &[&str]) -> Option<u64> {
    for key in keys {
        if let Some(val) = obj.get(*key) {
            if let Some(n) = val.as_u64() {
                return Some(n);
            }
            if let Some(f) = val.as_f64()
                && f.is_finite()
                && f >= 0.0
            {
                return Some(f.ceil() as u64);
            }
            if let Some(s) = val.as_str()
                && let Ok(n) = s.trim().parse::<u64>()
            {
                return Some(n);
            }
        }
    }
    None
}

fn extract_retry_after_ms_from_obj(obj: &Map<String, Value>) -> Option<u64> {
    if let Some(ms) = extract_u64_field(obj, &["retryAfterMs", "retry_after_ms"]) {
        return Some(clamp_retry_after_ms(ms.max(1)));
    }
    for key in [
        "retryAfter",
        "retry_after",
        "retryAfterSeconds",
        "retry_after_seconds",
    ] {
        if let Some(val) = obj.get(key) {
            if let Some(secs) = val.as_u64() {
                return Some(clamp_retry_after_ms(secs.saturating_mul(1_000).max(1)));
            }
            if let Some(secs_f) = val.as_f64()
                && secs_f.is_finite()
                && secs_f > 0.0
            {
                return Some(clamp_retry_after_ms((secs_f * 1_000.0).ceil() as u64));
            }
            if let Some(s) = val.as_str()
                && let Ok(secs) = s.trim().parse::<u64>()
            {
                return Some(clamp_retry_after_ms(secs.saturating_mul(1_000).max(1)));
            }
        }
    }
    None
}

fn parse_foundry_payload_from_object(obj: &Map<String, Value>, out: &mut ParsedFoundryPayload) {
    if out.code_raw.is_none() {
        out.code_raw = obj
            .get("code")
            .or_else(|| obj.get("errorCode"))
            .or_else(|| obj.get("error_code"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToString::to_string);
    }
    if out.message.is_none() {
        out.message = obj
            .get("message")
            .or_else(|| obj.get("detail"))
            .or_else(|| obj.get("error").filter(|v| v.is_string()))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToString::to_string);
    }
    if out.retryable.is_none() {
        out.retryable = obj.get("retryable").and_then(Value::as_bool);
    }
    if out.retry_after_ms.is_none() {
        out.retry_after_ms = extract_retry_after_ms_from_obj(obj);
    }
    if out.upstream_limit.is_none() {
        out.upstream_limit =
            extract_u64_field(obj, &["limit", "maxObjects", "max_objects", "maxLimit"]);
    }
    if out.next_cursor.is_none() {
        out.next_cursor =
            first_non_empty_string_alias(obj, &["nextCursor", "next_cursor", "cursor"])
                .map(ToString::to_string);
    }
}

fn parse_foundry_payload(value: &Value) -> ParsedFoundryPayload {
    let mut out = ParsedFoundryPayload::default();
    if let Some(obj) = value.as_object() {
        if let Some(nested_err) = obj.get("error").and_then(Value::as_object) {
            parse_foundry_payload_from_object(nested_err, &mut out);
            if let Some(nested_details) = nested_err
                .get("details")
                .or_else(|| nested_err.get("data"))
                .and_then(Value::as_object)
            {
                parse_foundry_payload_from_object(nested_details, &mut out);
            }
        }
        if let Some(data_obj) = obj.get("data").and_then(Value::as_object) {
            parse_foundry_payload_from_object(data_obj, &mut out);
        }
        if let Some(details_obj) = obj.get("details").and_then(Value::as_object) {
            parse_foundry_payload_from_object(details_obj, &mut out);
        }
        parse_foundry_payload_from_object(obj, &mut out);
    }
    out
}

fn looks_like_object_set_limit_message(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("object_set_limit_exceeded")
        || lower.contains("object set limit")
        || lower.contains("cardinality limit")
        || lower.contains("fan-out limit")
        || lower.contains("fanout limit")
        || (lower.contains("10000") && (lower.contains("limit") || lower.contains("exceed")))
        || (lower.contains("10,000") && (lower.contains("limit") || lower.contains("exceed")))
}

pub(crate) fn classify_foundry_http_error(
    status: StatusCode,
    headers: &HeaderMap,
    raw_body: &str,
    sanitized_detail: &str,
) -> FoundryHttpErrorClassification {
    let parsed_json = serde_json::from_str::<Value>(raw_body.trim()).ok();
    let payload = parsed_json
        .as_ref()
        .map(parse_foundry_payload)
        .unwrap_or_default();
    let header_retry_after_ms = parse_retry_after_header(headers);
    let effective_retry_after_ms = payload.retry_after_ms.or(header_retry_after_ms);
    let effective_message = if !sanitized_detail.trim().is_empty() {
        sanitized_detail.trim().to_string()
    } else if let Some(msg) = payload.message.as_deref() {
        msg.to_string()
    } else {
        format!("MCP server returned HTTP status {status}")
    };

    // HTTP 408 Request Timeout and HTTP 5xx remain ambiguous (OutcomeUnknown) + infrastructure failures.
    if status == StatusCode::REQUEST_TIMEOUT || status.is_server_error() {
        return FoundryHttpErrorClassification::Ambiguous {
            status,
            message: effective_message,
            is_infrastructure_failure: true,
        };
    }

    // Explicit deterministic pre-execution client statuses (including 409 and 429!).
    if status == StatusCode::TOO_MANY_REQUESTS {
        let code = payload
            .code_raw
            .as_deref()
            .and_then(FoundryErrorCode::parse_known)
            .unwrap_or(FoundryErrorCode::RateLimited);
        let retry_after_ms =
            Some(effective_retry_after_ms.unwrap_or(DEFAULT_RATE_LIMIT_RETRY_AFTER_MS));
        return FoundryHttpErrorClassification::Deterministic(FoundryStructuredError {
            code,
            http_status: Some(status.as_u16()),
            message: effective_message,
            retryable: payload.retryable.unwrap_or(true),
            retry_after_ms,
            upstream_limit: payload.upstream_limit,
            next_cursor: payload.next_cursor,
        });
    }

    if status == StatusCode::CONFLICT {
        let code = payload
            .code_raw
            .as_deref()
            .and_then(FoundryErrorCode::parse_known)
            .unwrap_or_else(|| {
                if looks_like_object_set_limit_message(&effective_message)
                    || looks_like_object_set_limit_message(raw_body)
                {
                    FoundryErrorCode::ObjectSetLimitExceeded
                } else {
                    FoundryErrorCode::Conflict
                }
            });
        return FoundryHttpErrorClassification::Deterministic(FoundryStructuredError {
            code,
            http_status: Some(status.as_u16()),
            message: effective_message,
            retryable: payload.retryable.unwrap_or(false),
            retry_after_ms: effective_retry_after_ms,
            upstream_limit: payload.upstream_limit,
            next_cursor: payload.next_cursor,
        });
    }

    // Classify ALL remaining 4xx client rejections (including 428, 431, etc. even with empty
    // bodies) deterministically out of OutcomeUnknown. Note that 408 Request Timeout was already
    // returned as Ambiguous above, and 409/429 were handled explicitly above.
    if status.is_client_error() {
        let code = payload
            .code_raw
            .as_deref()
            .and_then(FoundryErrorCode::parse_known)
            .unwrap_or_else(|| match status {
                StatusCode::UNAUTHORIZED => FoundryErrorCode::Unauthorized,
                StatusCode::FORBIDDEN => FoundryErrorCode::Forbidden,
                StatusCode::NOT_FOUND => FoundryErrorCode::NotFound,
                StatusCode::PRECONDITION_FAILED => FoundryErrorCode::PreconditionFailed,
                StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => {
                    if looks_like_object_set_limit_message(&effective_message) {
                        FoundryErrorCode::ObjectSetLimitExceeded
                    } else {
                        FoundryErrorCode::ValidationError
                    }
                }
                _ => FoundryErrorCode::OtherDeterministic(format!("HTTP_{}", status.as_u16())),
            });
        let retryable = payload
            .retryable
            .unwrap_or(code == FoundryErrorCode::RateLimited);
        return FoundryHttpErrorClassification::Deterministic(FoundryStructuredError {
            code,
            http_status: Some(status.as_u16()),
            message: effective_message,
            retryable,
            retry_after_ms: effective_retry_after_ms,
            upstream_limit: payload.upstream_limit,
            next_cursor: payload.next_cursor,
        });
    }

    // Any other non-2xx status (e.g. unusual 4xx/3xx): if Foundry sent a known deterministic code, honor it;
    // otherwise leave ambiguous (OutcomeUnknown).
    if let Some(known_code) = payload
        .code_raw
        .as_deref()
        .and_then(FoundryErrorCode::parse_known)
    {
        return FoundryHttpErrorClassification::Deterministic(FoundryStructuredError {
            retryable: payload
                .retryable
                .unwrap_or(known_code == FoundryErrorCode::RateLimited),
            code: known_code,
            http_status: Some(status.as_u16()),
            message: effective_message,
            retry_after_ms: effective_retry_after_ms,
            upstream_limit: payload.upstream_limit,
            next_cursor: payload.next_cursor,
        });
    }

    FoundryHttpErrorClassification::Ambiguous {
        status,
        message: effective_message,
        is_infrastructure_failure: false,
    }
}

pub(crate) fn classify_foundry_jsonrpc_error(
    rpc_code: i64,
    sanitized_message: &str,
    data: Option<&Value>,
) -> Option<FoundryStructuredError> {
    let mut payload = data.map(parse_foundry_payload).unwrap_or_default();
    if payload.code_raw.is_none()
        && let Ok(parsed_msg) = serde_json::from_str::<Value>(sanitized_message.trim())
    {
        payload = parse_foundry_payload(&parsed_msg);
    }

    if let Some(known_code) = payload
        .code_raw
        .as_deref()
        .and_then(FoundryErrorCode::parse_known)
    {
        let retry_after_ms = if known_code == FoundryErrorCode::RateLimited {
            Some(
                payload
                    .retry_after_ms
                    .unwrap_or(DEFAULT_RATE_LIMIT_RETRY_AFTER_MS),
            )
        } else {
            payload.retry_after_ms
        };
        return Some(FoundryStructuredError {
            retryable: payload
                .retryable
                .unwrap_or(known_code == FoundryErrorCode::RateLimited),
            code: known_code,
            http_status: None,
            message: sanitized_message.to_string(),
            retry_after_ms,
            upstream_limit: payload.upstream_limit,
            next_cursor: payload.next_cursor,
        });
    }

    // Standard JSON-RPC pre-execution protocol/validation errors remain deterministic.
    // Note: -32603 (Internal Error) without a deterministic Foundry code MUST return None
    // so it stays execution_outcome_known = false (OutcomeUnknown).
    if matches!(rpc_code, -32700 | -32600 | -32601 | -32602) {
        return Some(FoundryStructuredError {
            code: FoundryErrorCode::ValidationError,
            http_status: None,
            message: format!(
                "MCP server returned JSON-RPC error ({rpc_code}): {sanitized_message}"
            ),
            retryable: false,
            retry_after_ms: None,
            upstream_limit: payload.upstream_limit,
            next_cursor: payload.next_cursor,
        });
    }

    None
}

pub(crate) fn classify_foundry_mcp_is_error(
    result: &Value,
    sanitized_detail: &str,
) -> Option<FoundryStructuredError> {
    let mut payload = result
        .get("structuredContent")
        .map(parse_foundry_payload)
        .unwrap_or_default();

    if payload.code_raw.is_none()
        && let Some(items) = result.get("content").and_then(Value::as_array)
    {
        for item in items {
            if let Some(text) = item.get("text").and_then(Value::as_str)
                && let Ok(parsed) = serde_json::from_str::<Value>(text.trim())
            {
                let candidate = parse_foundry_payload(&parsed);
                if candidate.code_raw.is_some()
                    || candidate.retry_after_ms.is_some()
                    || candidate.upstream_limit.is_some()
                {
                    payload = candidate;
                    break;
                }
            }
        }
    }

    let code = payload
        .code_raw
        .as_deref()
        .and_then(FoundryErrorCode::parse_known)
        .or_else(|| {
            if looks_like_object_set_limit_message(sanitized_detail) {
                Some(FoundryErrorCode::ObjectSetLimitExceeded)
            } else {
                None
            }
        })?;

    let retry_after_ms = if code == FoundryErrorCode::RateLimited {
        Some(
            payload
                .retry_after_ms
                .unwrap_or(DEFAULT_RATE_LIMIT_RETRY_AFTER_MS),
        )
    } else {
        payload.retry_after_ms
    };

    Some(FoundryStructuredError {
        retryable: payload
            .retryable
            .unwrap_or(code == FoundryErrorCode::RateLimited),
        code,
        http_status: None,
        message: sanitized_detail.to_string(),
        retry_after_ms,
        upstream_limit: payload.upstream_limit,
        next_cursor: payload.next_cursor,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GraphLimitLocation {
    TopLevel,
    NestedQuery,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GraphTraversalLimitSpec {
    location: GraphLimitLocation,
    default_limit: u64,
    max_limit: u64,
}

fn graph_traversal_limit_spec(tool_name: &str) -> Option<GraphTraversalLimitSpec> {
    match tool_name.trim() {
        "follow_links" | "follow_as_of" | "ontology_follow_links" | "ontology_follow_as_of" => {
            Some(GraphTraversalLimitSpec {
                location: GraphLimitLocation::TopLevel,
                default_limit: DEFAULT_GRAPH_TRAVERSAL_LIMIT,
                max_limit: MAX_FOLLOW_LINKS_LIMIT,
            })
        }
        "explore_graph" | "ontology_explore_graph" => Some(GraphTraversalLimitSpec {
            location: GraphLimitLocation::TopLevel,
            default_limit: DEFAULT_GRAPH_TRAVERSAL_LIMIT,
            max_limit: MAX_EXPLORE_GRAPH_LIMIT,
        }),
        "ontology_evaluate_set" | "evaluate_object_set" => Some(GraphTraversalLimitSpec {
            location: GraphLimitLocation::TopLevel,
            default_limit: DEFAULT_GRAPH_TRAVERSAL_LIMIT,
            max_limit: MAX_OBJECT_SET_QUERY_LIMIT,
        }),
        "query_ontology" => Some(GraphTraversalLimitSpec {
            location: GraphLimitLocation::NestedQuery,
            default_limit: DEFAULT_GRAPH_TRAVERSAL_LIMIT,
            max_limit: MAX_OBJECT_SET_QUERY_LIMIT,
        }),
        _ => None,
    }
}

pub(crate) fn is_graph_traversal_tool(tool_name: &str) -> bool {
    graph_traversal_limit_spec(tool_name).is_some()
}

fn apply_limit_to_map(
    map: &mut Map<String, Value>,
    spec: GraphTraversalLimitSpec,
    tool_name: &str,
) -> Result<u64, AppError> {
    match map.get("limit") {
        None | Some(Value::Null) => {
            map.insert("limit".to_string(), json!(spec.default_limit));
            Ok(spec.default_limit)
        }
        Some(value) => {
            if let Some(n) = value.as_u64() {
                let bounded = n.clamp(1, spec.max_limit);
                map.insert("limit".to_string(), json!(bounded));
                Ok(bounded)
            } else if let Some(signed) = value.as_i64() {
                if signed < 0 {
                    return Err(AppError::bad_request(format!(
                        "MCP tool '{tool_name}' argument 'limit' must be a positive integer"
                    ))
                    .with_known_execution_outcome()
                    .with_error_code("VALIDATION_ERROR"));
                }
                let bounded = (signed as u64).clamp(1, spec.max_limit);
                map.insert("limit".to_string(), json!(bounded));
                Ok(bounded)
            } else {
                Err(AppError::bad_request(format!(
                    "MCP tool '{tool_name}' argument 'limit' must be an integer"
                ))
                .with_known_execution_outcome()
                .with_error_code("VALIDATION_ERROR"))
            }
        }
    }
}

/// Injects a safe bounded default `limit` on graph traversal and object-set query calls
/// when omitted, and clamps caller-supplied limits to the platform maximum to avoid
/// triggering Foundry's 10k 409 cardinality cliff.
pub(crate) fn apply_graph_traversal_default_limits(
    tool_name: &str,
    args: &mut Value,
) -> Result<Option<u64>, AppError> {
    let Some(spec) = graph_traversal_limit_spec(tool_name) else {
        return Ok(None);
    };
    let Some(root) = args.as_object_mut() else {
        return Ok(None);
    };
    match spec.location {
        GraphLimitLocation::TopLevel => {
            let applied = apply_limit_to_map(root, spec, tool_name)?;
            Ok(Some(applied))
        }
        GraphLimitLocation::NestedQuery => {
            // Only inject/clamp `query.limit` when a `query` object is present
            // (preserving strict `additionalProperties: false` schema on `query_ontology`).
            let Some(query_map) = root.get_mut("query").and_then(Value::as_object_mut) else {
                return Ok(None);
            };
            let applied = apply_limit_to_map(query_map, spec, tool_name)?;
            Ok(Some(applied))
        }
    }
}

pub(crate) fn build_degraded_object_set_limit_result(
    tool_name: &str,
    applied_limit: Option<u64>,
    err: &FoundryStructuredError,
) -> Value {
    let effective_limit = applied_limit.unwrap_or(DEFAULT_GRAPH_TRAVERSAL_LIMIT);
    let hint = err
        .narrowing_hint(Some(tool_name))
        .unwrap_or_else(|| {
            format!(
                "Foundry cardinality limit exceeded for '{tool_name}'. Narrow the query with a smaller `limit`, explicit `where`/`filter` predicates, lower `depth`, or paginate with `cursor`."
            )
        });
    let mut payload = json!({
        "items": [],
        "truncated": true,
        "degraded": true,
        "reason": "OBJECT_SET_LIMIT_EXCEEDED",
        "error_code": err.code.as_str(),
        "applied_limit": effective_limit,
        "next_cursor": err.next_cursor,
        "narrowing_hint": hint,
        "upstream_message": err.message,
    });
    if let Some(upstream_limit) = err.upstream_limit {
        payload["upstream_limit"] = json!(upstream_limit);
    }
    payload
}

/// Returns `true` if ANY alias key in `keys` is present with boolean `true`.
/// Never allows a sibling `Value::Null` (or non-bool) alias to mask a valid `true`.
pub(crate) fn any_true_bool_alias(obj: &Map<String, Value>, keys: &[&str]) -> bool {
    keys.iter()
        .any(|key| obj.get(*key).and_then(Value::as_bool) == Some(true))
}

/// Returns the first non-empty trimmed string across `keys`, ignoring `Value::Null`,
/// non-string values, and empty/whitespace-only strings so a null/empty alias never
/// masks a valid sibling alias.
pub(crate) fn first_non_empty_string_alias<'a>(
    obj: &'a Map<String, Value>,
    keys: &[&str],
) -> Option<&'a str> {
    keys.iter().find_map(|key| {
        obj.get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
    })
}

pub(crate) fn enrich_truncated_graph_result(
    tool_name: &str,
    applied_limit: Option<u64>,
    mut result: Value,
) -> Value {
    if !is_graph_traversal_tool(tool_name) {
        return result;
    }
    let Some(obj) = result.as_object_mut() else {
        return result;
    };

    let has_more = any_true_bool_alias(obj, &["hasMore", "has_more"]);
    let already_truncated = any_true_bool_alias(obj, &["truncated"]);
    let next_cursor = first_non_empty_string_alias(obj, &["nextCursor", "next_cursor", "cursor"])
        .map(ToString::to_string);

    if has_more || already_truncated || next_cursor.is_some() {
        obj.insert("truncated".to_string(), json!(true));
        if !obj.contains_key("applied_limit")
            && let Some(limit) = applied_limit
        {
            obj.insert("applied_limit".to_string(), json!(limit));
        }
        let existing_next_cursor_non_empty = obj
            .get("next_cursor")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|v| !v.is_empty());
        if !existing_next_cursor_non_empty {
            match next_cursor {
                Some(c) => {
                    obj.insert("next_cursor".to_string(), Value::String(c));
                }
                None if !obj.contains_key("next_cursor") => {
                    obj.insert("next_cursor".to_string(), Value::Null);
                }
                None => {}
            }
        }
        if !obj.contains_key("narrowing_hint") {
            obj.insert(
                "narrowing_hint".to_string(),
                json!(format!(
                    "Result for '{tool_name}' was bounded/truncated. Continue with `cursor` (next_cursor) or narrow with `where`/`filter` predicates or a smaller `depth`."
                )),
            );
        }
    }

    result
}

pub(crate) fn compute_inline_rate_limit_sleep(
    retry_after_ms: u64,
    remaining_deadline: Duration,
    attempt: u32,
) -> Option<Duration> {
    if attempt >= rate_limit_max_inline_retries() {
        return None;
    }
    let bounded = clamp_retry_after_ms(retry_after_ms);
    let max_inline = rate_limit_in_call_max_sleep_ms();
    if bounded > max_inline {
        return None;
    }
    let wait = Duration::from_millis(bounded);
    // Leave at least 250ms for the retried HTTP request so we don't sleep right into a timeout.
    if wait + Duration::from_millis(250) >= remaining_deadline {
        return None;
    }
    Some(wait)
}

#[cfg(test)]
mod tests {
    use axum::http::{HeaderMap, HeaderValue, StatusCode};
    use serde_json::json;

    use super::*;

    #[test]
    fn classifies_429_rate_limited_with_body_and_header_backoff_out_of_outcome_unknown() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("3"));
        let body = r#"{"error":{"code":"RATE_LIMITED","message":"burst limit hit","retryable":true,"retryAfterMs":450}}"#;
        let classified =
            classify_foundry_http_error(StatusCode::TOO_MANY_REQUESTS, &headers, body, body);
        let FoundryHttpErrorClassification::Deterministic(structured) = classified else {
            panic!("429 must be deterministic, never ambiguous");
        };
        assert_eq!(structured.code, FoundryErrorCode::RateLimited);
        assert!(structured.retryable);
        assert_eq!(structured.retry_after_ms, Some(450));

        let app_err = structured.into_app_error(Some("query_ontology"));
        assert_eq!(app_err.status, StatusCode::TOO_MANY_REQUESTS);
        assert!(app_err.execution_outcome_known);
        assert!(app_err.execution_retry_safe);
        assert_eq!(app_err.error_code.as_deref(), Some("RATE_LIMITED"));
        assert_eq!(app_err.retry_after_ms, Some(450));

        // Header fallback when body lacks retryAfterMs, and cap huge Retry-After safely.
        let mut huge_headers = HeaderMap::new();
        huge_headers.insert("retry-after", HeaderValue::from_static("999999"));
        let classified_huge = classify_foundry_http_error(
            StatusCode::TOO_MANY_REQUESTS,
            &huge_headers,
            "rate limited",
            "rate limited",
        );
        let FoundryHttpErrorClassification::Deterministic(huge) = classified_huge else {
            panic!("429 with header must be deterministic");
        };
        assert_eq!(
            huge.retry_after_ms,
            Some(DEFAULT_MAX_FOUNDRY_RETRY_AFTER_MS)
        );
    }

    #[test]
    fn classifies_409_conflict_and_object_set_limit_exceeded_out_of_outcome_unknown() {
        let headers = HeaderMap::new();
        let conflict_body = r#"{"error":{"code":"CONFLICT","message":"stale version"}}"#;
        let FoundryHttpErrorClassification::Deterministic(conflict) = classify_foundry_http_error(
            StatusCode::CONFLICT,
            &headers,
            conflict_body,
            conflict_body,
        ) else {
            panic!("409 CONFLICT must be deterministic");
        };
        assert_eq!(conflict.code, FoundryErrorCode::Conflict);
        let err = conflict.into_app_error(Some("apply_ontology_action"));
        assert_eq!(err.status, StatusCode::CONFLICT);
        assert!(err.execution_outcome_known);
        assert!(!err.execution_retry_safe);
        assert_eq!(err.error_code.as_deref(), Some("CONFLICT"));

        let limit_body = r#"{"error":{"code":"OBJECT_SET_LIMIT_EXCEEDED","message":"exceeded 10000 objects","limit":10000}}"#;
        let FoundryHttpErrorClassification::Deterministic(limit_err) =
            classify_foundry_http_error(StatusCode::CONFLICT, &headers, limit_body, limit_body)
        else {
            panic!("409 OBJECT_SET_LIMIT_EXCEEDED must be deterministic");
        };
        assert!(limit_err.is_object_set_limit_exceeded());
        assert_eq!(limit_err.upstream_limit, Some(10_000));
        let degraded =
            build_degraded_object_set_limit_result("ontology_follow_links", Some(50), &limit_err);
        assert_eq!(degraded["truncated"], json!(true));
        assert_eq!(degraded["degraded"], json!(true));
        assert_eq!(degraded["applied_limit"], json!(50));
        assert_eq!(degraded["upstream_limit"], json!(10_000));
        assert!(
            degraded["narrowing_hint"]
                .as_str()
                .is_some_and(|h| h.contains("ontology_follow_links"))
        );
    }

    #[test]
    fn keeps_408_and_5xx_and_bare_rpc_32603_as_ambiguous_outcome_unknown() {
        let headers = HeaderMap::new();
        for status in [
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::GATEWAY_TIMEOUT,
        ] {
            let classified =
                classify_foundry_http_error(status, &headers, "upstream error", "upstream error");
            assert!(
                matches!(
                    classified,
                    FoundryHttpErrorClassification::Ambiguous {
                        is_infrastructure_failure: true,
                        ..
                    }
                ),
                "status {status} must remain ambiguous infrastructure failure"
            );
        }
        assert!(
            classify_foundry_jsonrpc_error(-32603, "internal error", None).is_none(),
            "bare -32603 must remain OutcomeUnknown"
        );
        let structured_rpc = classify_foundry_jsonrpc_error(
            -32000,
            "limit hit",
            Some(&json!({"code": "OBJECT_SET_LIMIT_EXCEEDED", "limit": 10000})),
        )
        .expect("structured Foundry code in JSON-RPC data must classify deterministically");
        assert_eq!(
            structured_rpc.code,
            FoundryErrorCode::ObjectSetLimitExceeded
        );
    }

    #[test]
    fn injects_and_clamps_graph_traversal_default_limits_and_enriches_truncated_results() {
        let mut follow_args = json!({
            "object": { "type": "Account", "id": "acc-1" },
            "link": "hasOpportunities"
        });
        let applied =
            apply_graph_traversal_default_limits("ontology_follow_links", &mut follow_args)
                .expect("inject default limit");
        assert_eq!(applied, Some(50));
        assert_eq!(follow_args["limit"], json!(50));

        let mut huge_explore = json!({
            "object": { "type": "Account", "id": "acc-1" },
            "limit": 99999
        });
        let clamped =
            apply_graph_traversal_default_limits("ontology_explore_graph", &mut huge_explore)
                .expect("clamp explore_graph limit");
        assert_eq!(clamped, Some(150));
        assert_eq!(huge_explore["limit"], json!(150));

        let mut query_args = json!({
            "query": { "type": "Opportunity" }
        });
        let query_applied = apply_graph_traversal_default_limits("query_ontology", &mut query_args)
            .expect("inject query.limit");
        assert_eq!(query_applied, Some(50));
        assert_eq!(query_args["query"]["limit"], json!(50));
        assert!(query_args.get("limit").is_none());

        let enriched = enrich_truncated_graph_result(
            "ontology_follow_links",
            Some(50),
            json!({ "items": [{"id": "opp-1"}], "hasMore": true, "nextCursor": "cur-2" }),
        );
        assert_eq!(enriched["truncated"], json!(true));
        assert_eq!(enriched["applied_limit"], json!(50));
        assert_eq!(enriched["next_cursor"], json!("cur-2"));
        assert!(enriched["narrowing_hint"].is_string());

        let non_truncated = enrich_truncated_graph_result(
            "ontology_follow_links",
            Some(50),
            json!({ "items": [{"id": "opp-1"}] }),
        );
        assert!(non_truncated.get("truncated").is_none());

        // Null aliases must NEVER mask valid sibling aliases!
        let null_has_more = enrich_truncated_graph_result(
            "query_ontology",
            Some(50),
            json!({ "items": [], "hasMore": null, "has_more": true }),
        );
        assert_eq!(null_has_more["truncated"], json!(true));

        let null_next_cursor = enrich_truncated_graph_result(
            "query_ontology",
            Some(50),
            json!({ "items": [{"id": "one"}], "nextCursor": null, "next_cursor": "pg2" }),
        );
        assert_eq!(null_next_cursor["truncated"], json!(true));
        assert_eq!(null_next_cursor["next_cursor"], json!("pg2"));

        let null_snake_cursor = enrich_truncated_graph_result(
            "query_ontology",
            Some(50),
            json!({ "items": [{"id": "one"}], "next_cursor": null, "nextCursor": "pg3" }),
        );
        assert_eq!(null_snake_cursor["truncated"], json!(true));
        assert_eq!(null_snake_cursor["next_cursor"], json!("pg3"));
    }

    #[test]
    fn classifies_empty_body_428_431_and_other_4xx_as_deterministic_out_of_outcome_unknown() {
        let headers = HeaderMap::new();
        for status in [
            StatusCode::PRECONDITION_REQUIRED,
            StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
            StatusCode::NOT_ACCEPTABLE,
            StatusCode::GONE,
        ] {
            let classified = classify_foundry_http_error(status, &headers, "", "");
            let FoundryHttpErrorClassification::Deterministic(structured) = classified else {
                panic!("empty-body {status} must classify deterministically out of OutcomeUnknown");
            };
            assert_eq!(structured.http_status, Some(status.as_u16()));
            let app_err = structured.into_app_error(Some("apply_ontology_action"));
            assert_eq!(app_err.status, status);
            assert!(
                app_err.execution_outcome_known,
                "status {status} must have execution_outcome_known == true"
            );
            assert!(!app_err.execution_retry_safe);
        }

        // 408 Request Timeout must STILL remain Ambiguous (OutcomeUnknown) + infra failure!
        let timeout_408 =
            classify_foundry_http_error(StatusCode::REQUEST_TIMEOUT, &headers, "", "");
        assert!(matches!(
            timeout_408,
            FoundryHttpErrorClassification::Ambiguous {
                status: StatusCode::REQUEST_TIMEOUT,
                is_infrastructure_failure: true,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn honors_explicit_retryable_false_on_429_rate_limited() {
        use axum::response::IntoResponse;

        let headers = HeaderMap::new();
        let body = r#"{"error":{"code":"RATE_LIMITED","message":"hard quota reached","retryable":false,"retryAfterMs":10}}"#;
        let FoundryHttpErrorClassification::Deterministic(structured) =
            classify_foundry_http_error(StatusCode::TOO_MANY_REQUESTS, &headers, body, body)
        else {
            panic!("429 must be deterministic");
        };
        assert_eq!(structured.code, FoundryErrorCode::RateLimited);
        assert!(
            !structured.retryable,
            "explicit retryable:false on 429 must be preserved"
        );
        assert_eq!(structured.retry_after_ms, Some(10));

        let app_err = structured.into_app_error(Some("query_ontology"));
        assert_eq!(app_err.status, StatusCode::TOO_MANY_REQUESTS);
        assert!(app_err.execution_outcome_known);
        assert!(
            !app_err.execution_retry_safe,
            "429 with retryable:false must NOT set execution_retry_safe"
        );
        assert_eq!(app_err.retry_after_ms, Some(10));

        let tool_payload = app_err.to_tool_error_payload();
        assert_eq!(tool_payload["retryable"], json!(false));
        assert_eq!(tool_payload["details"]["retryable"], json!(false));
        assert_eq!(tool_payload["retry_after_ms"], json!(10));
        assert_eq!(tool_payload["code"], json!("RATE_LIMITED"));

        let response = app_err.into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let resp_bytes = axum::body::to_bytes(response.into_body(), 16 * 1024)
            .await
            .expect("read error response body");
        let resp_json: Value = serde_json::from_slice(&resp_bytes).expect("parse error json");
        assert_eq!(
            resp_json["retryable"],
            json!(false),
            "HTTP IntoResponse top-level retryable must be false: {resp_json}"
        );
        assert_eq!(resp_json["details"]["retryable"], json!(false));
        assert_eq!(resp_json["code"], json!("RATE_LIMITED"));
        assert_eq!(resp_json["retry_after_ms"], json!(10));

        // Contrast: omitting `retryable` on 429 still defaults to `retryable: true`.
        let default_body =
            r#"{"error":{"code":"RATE_LIMITED","message":"burst limit","retryAfterMs":25}}"#;
        let FoundryHttpErrorClassification::Deterministic(default_429) =
            classify_foundry_http_error(
                StatusCode::TOO_MANY_REQUESTS,
                &headers,
                default_body,
                default_body,
            )
        else {
            panic!("429 omitting retryable must be deterministic");
        };
        assert!(default_429.retryable);
        let default_err = default_429.into_app_error(Some("query_ontology"));
        assert!(default_err.execution_retry_safe);
        assert_eq!(
            default_err.to_tool_error_payload()["retryable"],
            json!(true)
        );
    }
}
