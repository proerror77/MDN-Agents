use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant as StdInstant},
};

use async_trait::async_trait;
use reqwest::{
    StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
    redirect::Policy as RedirectPolicy,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppError,
    foundry_error::{
        DEFAULT_RATE_LIMIT_RETRY_AFTER_MS, FoundryHttpErrorClassification, FoundryStructuredError,
        apply_graph_traversal_default_limits, build_degraded_object_set_limit_result,
        classify_foundry_http_error, classify_foundry_jsonrpc_error, classify_foundry_mcp_is_error,
        compute_inline_rate_limit_sleep, enrich_truncated_graph_result, is_graph_traversal_tool,
    },
    mcp_circuit_breaker::{
        CircuitBreakerPermit, WarmMcpCircuitBreakerConfig, WarmMcpCircuitBreakerRegistry,
        global_warm_mcp_circuit_breaker,
    },
    mcp_identity::{HEADER as ON_BEHALF_OF, McpIdentity},
    model_clearance::{CLASSIFICATION_META_KEY, Classification},
};

pub(crate) const MCP_TRANSPORT_STREAMABLE_HTTP: &str = "streamable_http";
const STREAMABLE_HTTP_MCP_PROTOCOL_VERSION: &str = "2025-06-18";
const STREAMABLE_HTTP_DEFAULT_TIMEOUT_SECONDS: u64 = 15;
const STREAMABLE_HTTP_MAX_TIMEOUT_SECONDS: u64 = 60;
const STREAMABLE_HTTP_MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const STREAMABLE_HTTP_MAX_DISCOVERY_PAGES: usize = 10;
const STREAMABLE_HTTP_MAX_INSPECTED_TOOLS: usize = 512;
const STREAMABLE_HTTP_MAX_DISCOVERED_TOOLS: usize = 256;
const STREAMABLE_HTTP_MAX_CURSOR_BYTES: usize = 4 * 1024;
const STREAMABLE_HTTP_TEARDOWN_TIMEOUT_MS: u64 = 1500;
const STREAMABLE_HTTP_DNS_PIN_TTL: Duration = Duration::from_secs(30);
const STREAMABLE_HTTP_CLIENT_IDLE_TTL: Duration = Duration::from_secs(180);
const STREAMABLE_HTTP_MAX_CACHED_DNS_ENTRIES: usize = 128;
const STREAMABLE_HTTP_MAX_POOLED_CLIENTS: usize = 128;
const STREAMABLE_HTTP_WARM_SESSION_IDLE_TTL: Duration = Duration::from_secs(60);
const STREAMABLE_HTTP_WARM_SESSION_MAX_AGE: Duration = Duration::from_secs(300);
const STREAMABLE_HTTP_MAX_WARM_SESSIONS: usize = 64;

const ALLOWED_STREAMABLE_HTTP_CONFIG_KEYS: &[&str] = &[
    "endpoint",
    "health_url",
    "auth_secret_ref",
    "on_behalf_of",
    "secret_refs",
    "timeout_seconds",
    "discovery_mode",
    "pinned_ontology",
    "pinned_organization_id",
    "circuit_breaker",
    "discovered_tools",
    "health_check",
    "pending_rollout",
    "last_rollout",
];

const FORBIDDEN_PLAINTEXT_SECRET_KEYS_NORMALIZED: &[&str] = &[
    "bearertoken",
    "accesstoken",
    "authtoken",
    "token",
    "apikey",
    "xapikey",
    "authorization",
    "password",
    "passwd",
    "secret",
    "clientsecret",
    "privatekey",
];

const MDN_FOUNDRY_ONTOLOGY_ARG_TOOLS: &[&str] = &[
    "describe_ontology",
    "query_ontology",
    "query_ontology_sql",
    "evaluate_ontology",
    "stream_ontology_function",
    "apply_ontology_action",
    "complete_with_action",
    "create_scenario",
    "list_scenarios",
    "inspect_scenario",
    "discard_scenario",
    "subscribe_changes",
    "watch_machinery_process",
    "inbound_listeners",
    "InboundListeners",
];

pub(crate) const ONTOLOGY_WRITE_ACTION_TOOLS: &[&str] = &[
    "apply_ontology_action",
    "complete_with_action",
    "execute_ontology_action",
    "ontology_apply_action_batch",
];

pub(crate) const ONTOLOGY_READ_PROVENANCE_TOOLS: &[&str] = &[
    "query_ontology",
    "execute_ontology",
    "ontology_read_object",
    "query_ontology_sql",
    "ontology_follow_links",
    "ontology_explore_graph",
    "ontology_semantic_search",
];

/// Explicit read-only allowlist for fail-closed Foundry MCP write classification.
/// Any tool outside this list is treated as mutating when `fail_closed_write_classification`
/// is active so newly added or admin Foundry mutation tools can never slip past `ontology_read_guard`.
pub(crate) const ONTOLOGY_READONLY_TOOLS: &[&str] = &[
    // Core read/discovery/query/view/scenario-read tools
    "describe_ontology",
    "query_ontology",
    "query_ontology_sql",
    "execute_ontology",
    "evaluate_ontology",
    "stream_ontology_function",
    "get_task",
    "list_pa_requests",
    "inspect_scenario",
    "list_scenarios",
    "ontology_read_object",
    "ontology_read_as_of",
    "ontology_follow_links",
    "ontology_follow_as_of",
    "ontology_explore_graph",
    "ontology_semantic_search",
    "ontology_semantic_status",
    "ontology_object_view",
    // Read-only introspection, lineage, evaluation, and status queries
    "ontology_lookup_entity",
    "ontology_entity_history",
    "ontology_edit_history",
    "ontology_edit_policy",
    "ontology_execution_trace",
    "ontology_trace_object_lineage",
    "ontology_trace_property_lineage",
    "ontology_resource_lineage",
    "ontology_raw_definition",
    "ontology_function_versions",
    "ontology_rules",
    "ontology_workflows",
    "ontology_published_workflows",
    "ontology_workflow_runs",
    "ontology_inspect_workflow_revisions",
    "ontology_inspect_workflow_adoption",
    "ontology_inspect_workflow_evidence",
    "ontology_inspect_workflow_monitor",
    "ontology_preview_workflow_structure",
    "ontology_get_trial_workflow_receipt",
    "ontology_list_trial_workflow_receipts",
    "ontology_get_workflow_graph_receipt",
    "ontology_check_model_clearance",
    "ontology_list_cleared_models",
    "ontology_evaluation_suites",
    "ontology_evaluation_cases_from_set",
    "ontology_index_status",
    "ontology_process_status",
    "ontology_process_notifications",
    "ontology_read_process_notification",
    "ontology_read_data_health_metrics",
    "ontology_read_materialization",
    "ontology_read_time_series",
    "ontology_pending_scenario_reviews",
    "ontology_inspect_scenario_review",
    "ontology_inspect_scenario_continuation",
    "ontology_scenario_continuation_sources",
    "ontology_scenario_trial_options",
    "ontology_compare_scenarios",
    "ontology_compare_sample_builds",
    "ontology_diff_candidate_bundles",
    "ontology_proposal_diff",
    "ontology_analyze_change_impact",
    "ontology_evaluate_set",
    "ontology_aggregate_set",
    "ontology_map_objects",
    "ontology_materialized_links",
    "ontology_validate_action",
    "ontology_preview_automation",
    "ontology_preview_input_snapshot",
    "ontology_preview_pipeline",
    "ontology_probe_compute_endpoint",
    "ontology_probe_data_connection",
    "ontology_summarize_compute_outcomes",
    "ontology_change_consumer_lag",
    "ontology_effect_status",
    "ontology_inbound_listener_deliveries",
    "inbound_listeners",
    "InboundListeners",
    "ontology_machinery_analysis",
    "ontology_machinery_next_actions",
    "ontology_machinery_processes",
    "ontology_machinery_review",
    "ontology_machinery_reviews",
    "ontology_machinery_rule_bindings",
    "ontology_observation_interests",
    "ontology_installed_solution_views",
    "ontology_workbench_access",
    "ontology_tasks",
    "ontology_project",
    "ontology_resolve_solution_for_customer",
    "ontology_migration_receipt",
    // Read-only get_* and list_* operations
    "ontology_get_branch",
    "ontology_get_bundle_delivery_provenance",
    "ontology_get_bundle_policy",
    "ontology_get_candidate_bundle",
    "ontology_get_compute_invocation",
    "ontology_get_data_health_check",
    "ontology_get_model_artifact",
    "ontology_get_object_sync_status",
    "ontology_get_organization",
    "ontology_get_pipeline",
    "ontology_get_pipeline_build",
    "ontology_get_set",
    "ontology_get_solution_installation",
    "ontology_get_solution_installation_alignment",
    "ontology_get_training_run",
    "ontology_list_action_log",
    "ontology_list_applied_components",
    "ontology_list_branches",
    "ontology_list_candidate_bundles",
    "ontology_list_change_subscriptions",
    "ontology_list_compute_endpoints",
    "ontology_list_compute_invocations",
    "ontology_list_compute_outcomes",
    "ontology_list_data_connections",
    "ontology_list_data_health_alerts",
    "ontology_list_data_health_checks",
    "ontology_list_data_health_evaluations",
    "ontology_list_endpoint_model_bindings",
    "ontology_list_inbound_listeners",
    "ontology_list_input_snapshots",
    "ontology_list_model_artifacts",
    "ontology_list_organization_members",
    "ontology_list_organizations",
    "ontology_list_pipeline_builds",
    "ontology_list_pipeline_sync_schedules",
    "ontology_list_pipelines",
    "ontology_list_quarantined_rows",
    "ontology_list_resources",
    "ontology_list_schema_migrations",
    "ontology_list_sets",
    "ontology_list_solution_install_jobs",
    "ontology_list_solution_installations",
    "ontology_list_training_runs",
];

pub(crate) fn is_ontology_write_action_tool(tool_name: &str) -> bool {
    ONTOLOGY_WRITE_ACTION_TOOLS.contains(&tool_name.trim())
}

pub(crate) fn is_ontology_readonly_tool(tool_name: &str) -> bool {
    ONTOLOGY_READONLY_TOOLS.contains(&tool_name.trim())
}

/// Fail-closed mutating tool classifier for Ontology MCP tools.
/// - Always returns `true` for the core 4 write action tools.
/// - When `fail_closed` is `false` (legacy `OagMode::Off`), falls back to the 4-tool check.
/// - When `fail_closed` is `true`, returns `true` if MCP annotations indicate a write
///   (`destructiveHint == true` or `readOnlyHint == false`) OR if the tool is not on the
///   explicit `ONTOLOGY_READONLY_TOOLS` allowlist.
pub(crate) fn is_ontology_mutating_mcp_tool(
    tool_name: &str,
    discovered_annotations: Option<&Value>,
    fail_closed: bool,
) -> bool {
    let trimmed = tool_name.trim();
    if is_ontology_write_action_tool(trimmed) {
        return true;
    }
    if !fail_closed {
        return false;
    }
    if let Some(annotations) = discovered_annotations {
        if annotations.get("destructiveHint").and_then(Value::as_bool) == Some(true) {
            return true;
        }
        if annotations.get("readOnlyHint").and_then(Value::as_bool) == Some(false) {
            return true;
        }
    }
    !is_ontology_readonly_tool(trimmed)
}

pub(crate) fn discovered_tool_annotations_from_server(
    server: &crate::McpServerRecord,
    tool_name: &str,
) -> Option<Value> {
    let trimmed = tool_name.trim();
    server
        .config
        .get("discovered_tools")
        .and_then(Value::as_array)
        .and_then(|tools| {
            tools.iter().find_map(|entry| {
                let name = entry.get("name").and_then(Value::as_str)?;
                if name.trim() == trimmed {
                    entry.get("annotations").cloned()
                } else {
                    None
                }
            })
        })
}

pub(crate) fn is_ontology_read_provenance_tool(tool_name: &str) -> bool {
    ONTOLOGY_READ_PROVENANCE_TOOLS.contains(&tool_name.trim())
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct McpGatewayConfig {
    pub(crate) endpoint: String,
    pub(crate) timeout_seconds: u64,
    pub(crate) allowed_servers: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[allow(dead_code)]
pub(crate) struct McpCallRequest {
    pub(crate) server: String,
    pub(crate) tool: String,
    #[serde(default)]
    pub(crate) args: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) context_packet_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) dependency_object_ids: Vec<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected_source_revisions: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expected_release_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) verify_live_foundry: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[allow(dead_code)]
pub(crate) struct McpCallResponse {
    pub(crate) result: Value,
    /// The label from `_meta` of the result. `None`: the classification is unknown.
    #[serde(skip)]
    pub(crate) classification: Option<Classification>,
    /// Why the model may not see `result`, which is null then.
    #[serde(skip)]
    pub(crate) withheld: Option<String>,
}

impl McpCallResponse {
    /// Adds the data and its label to the other fields of a tool result.
    pub(crate) fn into_tool_result(self, mut fields: Value) -> Value {
        fields["classification"] = json!(self.classification);
        fields["result"] = self.result;
        if let Some(reason) = self.withheld {
            fields["withheld"] = json!(reason);
        }
        fields
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[allow(dead_code)]
pub(crate) struct McpToolDescriptor {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) annotations: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum McpDiscoveryMode {
    All,
    ReadOnly,
}

impl McpDiscoveryMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::ReadOnly => "read_only",
        }
    }

    pub(crate) fn parse(raw: &str) -> Result<Self, AppError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "read_only" => Ok(Self::ReadOnly),
            other => Err(AppError::bad_request(format!(
                "unsupported MCP discovery_mode '{other}'; expected 'all' or 'read_only'"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreamableHttpMcpServerConfig {
    pub(crate) endpoint: String,
    pub(crate) health_url: Option<String>,
    pub(crate) auth_secret_ref: Option<String>,
    pub(crate) on_behalf_of: Option<crate::mcp_identity::OnBehalfOf>,
    pub(crate) timeout_seconds: u64,
    pub(crate) discovery_mode: McpDiscoveryMode,
    pub(crate) pinned_ontology: Option<String>,
    pub(crate) pinned_organization_id: Option<String>,
    pub(crate) circuit_breaker: Option<WarmMcpCircuitBreakerConfig>,
}

impl StreamableHttpMcpServerConfig {
    pub(crate) fn effective_circuit_breaker_config(&self) -> WarmMcpCircuitBreakerConfig {
        self.circuit_breaker
            .unwrap_or_else(WarmMcpCircuitBreakerConfig::from_env)
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct StreamableHttpMcpTraceContext {
    pub(crate) tenant_id: Option<Uuid>,
    pub(crate) session_id: Option<Uuid>,
    pub(crate) tool_call_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StreamableHttpSessionPoolKey {
    endpoint: String,
    person: Option<String>,
    has_bearer: bool,
    bearer_fingerprint: [u8; 32],
    pinned_addrs: Vec<SocketAddr>,
    timeout_seconds: u64,
}

impl StreamableHttpSessionPoolKey {
    fn new(
        endpoint: &Url,
        identity: &McpIdentity<'_>,
        pinned_addrs: Vec<SocketAddr>,
        timeout_seconds: u64,
    ) -> Self {
        let normalized_token = identity.bearer().map(str::trim).filter(|t| !t.is_empty());
        let mut hasher = Sha256::new();
        if let Some(token) = normalized_token {
            hasher.update(token.as_bytes());
        }
        let digest = hasher.finalize();
        let mut bearer_fingerprint = [0u8; 32];
        bearer_fingerprint.copy_from_slice(&digest);
        Self {
            endpoint: endpoint.to_string(),
            person: identity.subject().map(str::to_owned),
            has_bearer: normalized_token.is_some(),
            bearer_fingerprint,
            pinned_addrs,
            timeout_seconds,
        }
    }
}

struct WarmStreamableHttpMcpSession {
    generation: u64,
    endpoint: Url,
    client: reqwest::Client,
    mcp_session_id: Option<String>,
    protocol_version: String,
    created_at: StdInstant,
    last_used_ms: AtomicU64,
    next_request_id: AtomicU64,
}

impl WarmStreamableHttpMcpSession {
    fn new(
        generation: u64,
        endpoint: Url,
        client: reqwest::Client,
        mcp_session_id: Option<String>,
        protocol_version: String,
    ) -> Self {
        Self {
            generation,
            endpoint,
            client,
            mcp_session_id,
            protocol_version,
            created_at: StdInstant::now(),
            last_used_ms: AtomicU64::new(0),
            next_request_id: AtomicU64::new(2),
        }
    }

    fn touch(&self) {
        let elapsed_ms = self.created_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
        self.last_used_ms.store(elapsed_ms, Ordering::Relaxed);
    }

    fn is_fresh(&self) -> bool {
        let age = self.created_at.elapsed();
        if age >= STREAMABLE_HTTP_WARM_SESSION_MAX_AGE {
            return false;
        }
        let last_used = Duration::from_millis(self.last_used_ms.load(Ordering::Relaxed));
        age.saturating_sub(last_used) < STREAMABLE_HTTP_WARM_SESSION_IDLE_TTL
    }
}

type WarmSessionSlot = Arc<tokio::sync::Mutex<Option<Arc<WarmStreamableHttpMcpSession>>>>;

struct StreamableHttpSessionPoolState {
    next_generation: u64,
    slots: HashMap<StreamableHttpSessionPoolKey, (WarmSessionSlot, StdInstant)>,
}

fn streamable_http_session_pool() -> &'static Mutex<StreamableHttpSessionPoolState> {
    static POOL: OnceLock<Mutex<StreamableHttpSessionPoolState>> = OnceLock::new();
    POOL.get_or_init(|| {
        Mutex::new(StreamableHttpSessionPoolState {
            next_generation: 1,
            slots: HashMap::new(),
        })
    })
}

pub(crate) struct PreparedStreamableHttpMcpCall {
    cfg: StreamableHttpMcpServerConfig,
    pool_key: StreamableHttpSessionPoolKey,
    session: Arc<WarmStreamableHttpMcpSession>,
    was_reused: bool,
    pub(crate) tool: String,
    pub(crate) effective_args: Value,
    applied_limit: Option<u64>,
    circuit_permit: Option<CircuitBreakerPermit>,
    deadline: tokio::time::Instant,
}

impl StreamableHttpMcpServerConfig {
    pub(crate) fn from_config(config: &Value) -> Result<Self, AppError> {
        Self::from_config_with_lookup(config, &|key| std::env::var(key).ok())
    }

    pub(crate) fn from_config_with_lookup<F>(config: &Value, lookup: &F) -> Result<Self, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let map = config
            .as_object()
            .ok_or_else(|| AppError::bad_request("MCP server config must be a JSON object"))?;
        reject_plaintext_secret_keys_in_value(config)?;
        for key in map.keys() {
            if !ALLOWED_STREAMABLE_HTTP_CONFIG_KEYS.contains(&key.as_str()) {
                return Err(AppError::bad_request(format!(
                    "unsupported streamable_http MCP server config field '{key}'"
                )));
            }
        }

        let endpoint = map
            .get("endpoint")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                AppError::bad_request("streamable_http MCP server requires config.endpoint")
            })?;
        let parsed_endpoint =
            validate_streamable_http_url_with_lookup(endpoint, "config.endpoint", lookup)?;

        let health_url = match map.get("health_url") {
            None | Some(Value::Null) => None,
            Some(Value::String(raw)) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    let parsed = validate_streamable_http_url_with_lookup(
                        trimmed,
                        "config.health_url",
                        lookup,
                    )?;
                    if canonical_url_origin(&parsed) != canonical_url_origin(&parsed_endpoint) {
                        return Err(AppError::bad_request(
                            "streamable_http MCP server config.health_url must match config.endpoint origin (scheme, host, and port)",
                        ));
                    }
                    Some(parsed.to_string())
                }
            }
            Some(_) => {
                return Err(AppError::bad_request(
                    "streamable_http MCP server config.health_url must be a string",
                ));
            }
        };

        let auth_secret_ref = match map.get("auth_secret_ref") {
            None | Some(Value::Null) => None,
            Some(Value::String(raw)) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(crate::normalize_mcp_secret_ref(trimmed)?)
                }
            }
            Some(_) => {
                return Err(AppError::bad_request(
                    "streamable_http MCP server config.auth_secret_ref must be a string",
                ));
            }
        };

        let on_behalf_of = map
            .get("on_behalf_of")
            .map(|value| crate::mcp_identity::OnBehalfOf::parse(value, auth_secret_ref.as_deref()))
            .transpose()?;

        let timeout_seconds = match map.get("timeout_seconds") {
            None | Some(Value::Null) => STREAMABLE_HTTP_DEFAULT_TIMEOUT_SECONDS,
            Some(value) => {
                let seconds = value.as_u64().ok_or_else(|| {
                    AppError::bad_request(
                        "streamable_http MCP server config.timeout_seconds must be a positive integer",
                    )
                })?;
                if seconds == 0 || seconds > STREAMABLE_HTTP_MAX_TIMEOUT_SECONDS {
                    return Err(AppError::bad_request(format!(
                        "streamable_http MCP server config.timeout_seconds must be between 1 and {STREAMABLE_HTTP_MAX_TIMEOUT_SECONDS}"
                    )));
                }
                seconds
            }
        };

        let discovery_mode = match map.get("discovery_mode") {
            None | Some(Value::Null) => McpDiscoveryMode::All,
            Some(Value::String(raw)) => McpDiscoveryMode::parse(raw)?,
            Some(_) => {
                return Err(AppError::bad_request(
                    "streamable_http MCP server config.discovery_mode must be a string",
                ));
            }
        };

        let pinned_ontology = match map.get("pinned_ontology") {
            None | Some(Value::Null) => None,
            Some(Value::String(raw)) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    validate_pinned_ontology_name(trimmed)?;
                    Some(trimmed.to_string())
                }
            }
            Some(_) => {
                return Err(AppError::bad_request(
                    "streamable_http MCP server config.pinned_ontology must be a string",
                ));
            }
        };

        let pinned_organization_id = match map.get("pinned_organization_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(raw)) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    validate_pinned_organization_id(trimmed)?;
                    Some(trimmed.to_string())
                }
            }
            Some(_) => {
                return Err(AppError::bad_request(
                    "streamable_http MCP server config.pinned_organization_id must be a string",
                ));
            }
        };

        if let Some(raw_discovered) = map.get("discovered_tools")
            && !raw_discovered.is_null()
        {
            let entries = raw_discovered.as_array().ok_or_else(|| {
                AppError::bad_request(
                    "streamable_http MCP server config.discovered_tools must be an array",
                )
            })?;
            for entry in entries {
                let obj = entry.as_object().ok_or_else(|| {
                    AppError::bad_request(
                        "streamable_http MCP server config.discovered_tools entries must be objects",
                    )
                })?;
                if obj
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .is_none()
                {
                    return Err(AppError::bad_request(
                        "streamable_http MCP server config.discovered_tools entry requires non-empty string 'name'",
                    ));
                }
                if let Some(annotations) = obj.get("annotations")
                    && !annotations.is_null()
                    && !annotations.is_object()
                {
                    return Err(AppError::bad_request(
                        "streamable_http MCP server config.discovered_tools entry 'annotations' must be an object",
                    ));
                }
            }
        }

        let circuit_breaker = match map.get("circuit_breaker") {
            None | Some(Value::Null) => None,
            Some(value) => Some(WarmMcpCircuitBreakerConfig::from_json_value(value)?),
        };

        Ok(Self {
            endpoint: parsed_endpoint.to_string(),
            health_url,
            auth_secret_ref,
            on_behalf_of,
            timeout_seconds,
            discovery_mode,
            pinned_ontology,
            pinned_organization_id,
            circuit_breaker,
        })
    }
}

pub(crate) fn is_streamable_http_transport(transport: &str) -> bool {
    transport
        .trim()
        .eq_ignore_ascii_case(MCP_TRANSPORT_STREAMABLE_HTTP)
}

fn normalize_key_for_security(key: &str) -> String {
    key.chars()
        .filter(|ch| *ch != '_' && *ch != '-' && !ch.is_whitespace())
        .map(|ch| ch.to_ascii_lowercase())
        .collect()
}

pub(crate) fn reject_plaintext_secret_keys_in_value(value: &Value) -> Result<(), AppError> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let normalized = normalize_key_for_security(key);
                if FORBIDDEN_PLAINTEXT_SECRET_KEYS_NORMALIZED.contains(&normalized.as_str()) {
                    return Err(AppError::bad_request(format!(
                        "MCP server config cannot contain plaintext secret field '{key}'; use vault:path#key in auth_secret_ref or secret_refs"
                    )));
                }
                reject_plaintext_secret_keys_in_value(child)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                reject_plaintext_secret_keys_in_value(item)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn validate_pinned_ontology_name(value: &str) -> Result<(), AppError> {
    let bytes = value.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 80
        || !bytes[0].is_ascii_alphabetic()
        || !bytes.iter().all(u8::is_ascii_alphanumeric)
    {
        return Err(AppError::bad_request(
            "config.pinned_ontology must match ^[A-Za-z][A-Za-z0-9]{0,79}$",
        ));
    }
    Ok(())
}

fn validate_pinned_organization_id(value: &str) -> Result<(), AppError> {
    let bytes = value.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 64
        || !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        || !bytes.iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_' || *byte == b'-'
        })
    {
        return Err(AppError::bad_request(
            "config.pinned_organization_id must match ^[a-z0-9][a-z0-9_-]{0,63}$",
        ));
    }
    Ok(())
}

pub(crate) fn is_always_blocked_streamable_http_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_always_blocked_ipv4(v4),
        IpAddr::V6(v6) => is_always_blocked_ipv6(v6),
    }
}

fn is_always_blocked_ipv4(v4: Ipv4Addr) -> bool {
    let octets = v4.octets();
    let is_cgnat = octets[0] == 100 && (octets[1] & 0xc0) == 64;
    v4.is_unspecified()
        || octets[0] == 0
        || v4.is_link_local()
        || is_cgnat
        || v4.is_multicast()
        || v4.is_broadcast()
        || octets[0] >= 240
}

fn is_always_blocked_ipv6(v6: Ipv6Addr) -> bool {
    if let Some(v4) = v6.to_ipv4_mapped() {
        return is_always_blocked_ipv4(v4);
    }
    let segments = v6.segments();
    let is_link_local = (segments[0] & 0xffc0) == 0xfe80;
    let is_site_local = (segments[0] & 0xffc0) == 0xfec0;
    let is_aws_imds = segments == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254];
    let is_ipv4_compatible =
        segments[0..6] == [0, 0, 0, 0, 0, 0] && !v6.is_unspecified() && !v6.is_loopback();
    let is_siit_translated = segments[0..6] == [0, 0, 0, 0, 0xffff, 0];
    let is_nat64_well_known = segments[0..6] == [0x0064, 0xff9b, 0, 0, 0, 0];
    let is_nat64_local_use =
        segments[0] == 0x0064 && segments[1] == 0xff9b && segments[2] == 0x0001;
    let is_6to4 = segments[0] == 0x2002;
    let is_teredo = segments[0] == 0x2001 && segments[1] == 0x0000;

    v6.is_unspecified()
        || v6.is_multicast()
        || is_link_local
        || is_site_local
        || is_aws_imds
        || is_ipv4_compatible
        || is_siit_translated
        || is_nat64_well_known
        || is_nat64_local_use
        || is_6to4
        || is_teredo
}

fn requires_explicit_allowlist_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return v4.is_loopback();
            }
            let is_ula = (v6.segments()[0] & 0xfe00) == 0xfc00;
            v6.is_loopback() || is_ula
        }
    }
}

fn canonical_host(host_str: &str) -> String {
    let unbracketed = host_str.trim_matches(['[', ']']);
    if let Ok(ip) = unbracketed.parse::<IpAddr>() {
        ip.to_string()
    } else {
        unbracketed.trim_end_matches('.').to_ascii_lowercase()
    }
}

fn canonical_url_origin(url: &Url) -> Option<(String, String, u16)> {
    let host = url.host_str()?;
    let port = url.port_or_known_default()?;
    Some((
        url.scheme().to_ascii_lowercase(),
        canonical_host(host),
        port,
    ))
}

fn parse_allowlist_entry(raw_entry: &str) -> Option<(String, Option<u16>)> {
    let trimmed = raw_entry.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let (addr_part, suffix) = rest.split_once(']')?;
        let canonical = canonical_host(addr_part);
        if suffix.is_empty() {
            return Some((canonical, None));
        }
        let port = suffix.strip_prefix(':')?.parse::<u16>().ok()?;
        return Some((canonical, Some(port)));
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return Some((ip.to_string(), None));
    }
    if let Some((host_part, port_part)) = trimmed.rsplit_once(':')
        && !host_part.contains(':')
        && let Ok(port) = port_part.parse::<u16>()
    {
        let canonical = canonical_host(host_part);
        if canonical.is_empty() {
            return None;
        }
        return Some((canonical, Some(port)));
    }
    let canonical = canonical_host(trimmed);
    if canonical.is_empty() {
        None
    } else {
        Some((canonical, None))
    }
}

fn host_matches_allowlist(url: &Url, allowed_hosts: &[String]) -> bool {
    let Some(host_str) = url.host_str() else {
        return false;
    };
    let port = url.port_or_known_default();
    let target_host = canonical_host(host_str);
    allowed_hosts.iter().any(|entry| {
        let Some((allowed_host, allowed_port)) = parse_allowlist_entry(entry) else {
            return false;
        };
        if allowed_host != target_host {
            return false;
        }
        match allowed_port {
            Some(expected_port) => port == Some(expected_port),
            None => true,
        }
    })
}

fn is_localhost_domain(canonical: &str) -> bool {
    canonical == "localhost" || canonical.ends_with(".localhost")
}

pub(crate) fn validate_streamable_http_url_with_lookup<F>(
    raw: &str,
    field: &str,
    lookup: &F,
) -> Result<Url, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    validate_http_url_with_allowlist_env_lookup(raw, field, "MDN_AGENTS_MCP_ALLOWED_HOSTS", lookup)
}

pub(crate) fn validate_http_url_with_allowlist_env_lookup<F>(
    raw: &str,
    field: &str,
    allowlist_env: &str,
    lookup: &F,
) -> Result<Url, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let url = Url::parse(raw)
        .map_err(|error| AppError::bad_request(format!("invalid {field} URL: {error}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(AppError::bad_request(format!(
            "{field} must use http or https scheme"
        )));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(AppError::bad_request(format!(
            "{field} must not contain embedded credentials"
        )));
    }
    if url.query().is_some() {
        return Err(AppError::bad_request(format!(
            "{field} must not contain query parameters"
        )));
    }
    if url.fragment().is_some() {
        return Err(AppError::bad_request(format!(
            "{field} must not contain a URL fragment"
        )));
    }
    let Some(host_str) = url.host_str() else {
        return Err(AppError::bad_request(format!(
            "{field} must include a host"
        )));
    };
    let target_host = canonical_host(host_str);
    let allowlist_matched = match lookup(allowlist_env) {
        Some(raw_allowlist) => {
            let allowed = parse_csv(&raw_allowlist);
            if allowed.is_empty() {
                return Err(AppError::forbidden(format!(
                    "{allowlist_env} is set but contains no valid hosts"
                )));
            }
            if !host_matches_allowlist(&url, &allowed) {
                return Err(AppError::forbidden(format!(
                    "{field} host is not in {allowlist_env}"
                )));
            }
            true
        }
        None => false,
    };

    let unbracketed_host = host_str.trim_matches(['[', ']']);
    if let Ok(ip) = unbracketed_host.parse::<IpAddr>() {
        if is_always_blocked_streamable_http_ip(ip) {
            return Err(AppError::forbidden(format!(
                "{field} targets a blocked IP address"
            )));
        }
        if requires_explicit_allowlist_ip(ip) && !allowlist_matched {
            return Err(AppError::forbidden(format!(
                "{field} targets loopback/ULA address without explicit {allowlist_env} allowlist entry"
            )));
        }
    } else if is_localhost_domain(&target_host) && !allowlist_matched {
        return Err(AppError::forbidden(format!(
            "{field} targets localhost without explicit {allowlist_env} allowlist entry"
        )));
    }
    Ok(url)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PinnedClientCacheKey {
    scheme: String,
    host: String,
    port: u16,
    pinned_addrs: Vec<SocketAddr>,
    timeout_seconds: u64,
}

struct CachedDnsResolution {
    addrs: Vec<SocketAddr>,
    resolved_at: StdInstant,
}

struct CachedPinnedClient {
    client: reqwest::Client,
    last_used: StdInstant,
}

fn pinned_dns_cache() -> &'static Mutex<HashMap<(String, u16), CachedDnsResolution>> {
    static CACHE: OnceLock<Mutex<HashMap<(String, u16), CachedDnsResolution>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn pinned_http_client_pool() -> &'static Mutex<HashMap<PinnedClientCacheKey, CachedPinnedClient>> {
    static POOL: OnceLock<Mutex<HashMap<PinnedClientCacheKey, CachedPinnedClient>>> =
        OnceLock::new();
    POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

async fn build_pinned_http_client_with_addrs_for_allowlist_env(
    raw_url: &str,
    field: &str,
    allowlist_env: &str,
    timeout_seconds: u64,
) -> Result<(Url, reqwest::Client, Vec<SocketAddr>), AppError> {
    let url = validate_http_url_with_allowlist_env_lookup(raw_url, field, allowlist_env, &|key| {
        std::env::var(key).ok()
    })?;
    let allowlist_configured = std::env::var(allowlist_env).is_ok();
    let port = url
        .port_or_known_default()
        .ok_or_else(|| AppError::bad_request(format!("{field} missing port")))?;

    let Some(host_str) = url.host_str() else {
        return Err(AppError::bad_request(format!(
            "{field} must include a host"
        )));
    };
    let unbracketed_host = host_str.trim_matches(['[', ']']);
    let host_lower = unbracketed_host.to_ascii_lowercase();

    let (pinned_addrs, needs_dns_override) = match unbracketed_host.parse::<IpAddr>() {
        Ok(ip) => (vec![SocketAddr::new(ip, port)], false),
        Err(_) => {
            let cached_addrs = {
                let mut cache = pinned_dns_cache().lock().unwrap_or_else(|e| e.into_inner());
                cache.retain(|_, entry| entry.resolved_at.elapsed() < STREAMABLE_HTTP_DNS_PIN_TTL);
                cache
                    .get(&(host_lower.clone(), port))
                    .map(|entry| entry.addrs.clone())
            };
            let resolved = match cached_addrs {
                Some(addrs) => addrs,
                None => {
                    let mut looked_up: Vec<SocketAddr> = tokio::net::lookup_host((host_str, port))
                        .await
                        .map_err(|_| {
                            AppError::bad_request(format!("failed to resolve {field} host"))
                                .with_known_execution_outcome()
                        })?
                        .collect();
                    looked_up.sort_unstable();
                    looked_up.dedup();
                    if looked_up.is_empty() {
                        return Err(AppError::bad_request(format!(
                            "{field} host resolved to no addresses"
                        ))
                        .with_known_execution_outcome());
                    }
                    if looked_up
                        .iter()
                        .any(|addr| is_always_blocked_streamable_http_ip(addr.ip()))
                    {
                        return Err(AppError::forbidden(format!(
                            "{field} resolved to a blocked IP address"
                        ))
                        .with_known_execution_outcome());
                    }
                    {
                        let mut cache =
                            pinned_dns_cache().lock().unwrap_or_else(|e| e.into_inner());
                        if cache.len() >= STREAMABLE_HTTP_MAX_CACHED_DNS_ENTRIES
                            && let Some(oldest_key) = cache
                                .iter()
                                .min_by_key(|(_, v)| v.resolved_at)
                                .map(|(k, _)| k.clone())
                        {
                            cache.remove(&oldest_key);
                        }
                        cache.insert(
                            (host_lower.clone(), port),
                            CachedDnsResolution {
                                addrs: looked_up.clone(),
                                resolved_at: StdInstant::now(),
                            },
                        );
                    }
                    looked_up
                }
            };

            if resolved
                .iter()
                .any(|addr| is_always_blocked_streamable_http_ip(addr.ip()))
            {
                return Err(AppError::forbidden(format!(
                    "{field} resolved to a blocked IP address"
                ))
                .with_known_execution_outcome());
            }
            if !allowlist_configured
                && resolved
                    .iter()
                    .any(|addr| requires_explicit_allowlist_ip(addr.ip()))
            {
                return Err(AppError::forbidden(format!(
                    "{field} resolved to loopback/ULA address without explicit {allowlist_env} allowlist entry"
                ))
                .with_known_execution_outcome());
            }
            (resolved, true)
        }
    };

    let client_key = PinnedClientCacheKey {
        scheme: url.scheme().to_ascii_lowercase(),
        host: host_lower,
        port,
        pinned_addrs: pinned_addrs.clone(),
        timeout_seconds,
    };

    if let Some(existing) = {
        let mut pool = pinned_http_client_pool()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        pool.retain(|_, entry| entry.last_used.elapsed() < STREAMABLE_HTTP_CLIENT_IDLE_TTL);
        if let Some(entry) = pool.get_mut(&client_key) {
            entry.last_used = StdInstant::now();
            Some(entry.client.clone())
        } else {
            None
        }
    } {
        return Ok((url, existing, pinned_addrs));
    }

    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .redirect(RedirectPolicy::none())
        .pool_idle_timeout(Duration::from_secs(90))
        .timeout(Duration::from_secs(timeout_seconds));
    if needs_dns_override {
        builder = builder.resolve_to_addrs(host_str, &pinned_addrs);
    }

    let client = builder.build().map_err(|error| {
        AppError::bad_request(format!("failed to construct HTTP client: {error}"))
            .with_known_execution_outcome()
    })?;

    {
        let mut pool = pinned_http_client_pool()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if pool.len() >= STREAMABLE_HTTP_MAX_POOLED_CLIENTS
            && let Some(oldest_key) = pool
                .iter()
                .min_by_key(|(_, v)| v.last_used)
                .map(|(k, _)| k.clone())
        {
            pool.remove(&oldest_key);
        }
        pool.insert(
            client_key,
            CachedPinnedClient {
                client: client.clone(),
                last_used: StdInstant::now(),
            },
        );
    }

    Ok((url, client, pinned_addrs))
}

pub(crate) async fn build_pinned_http_client_for_allowlist_env(
    raw_url: &str,
    field: &str,
    allowlist_env: &str,
    timeout_seconds: u64,
) -> Result<(Url, reqwest::Client), AppError> {
    let (url, client, _) = build_pinned_http_client_with_addrs_for_allowlist_env(
        raw_url,
        field,
        allowlist_env,
        timeout_seconds,
    )
    .await?;
    Ok((url, client))
}

async fn build_pinned_streamable_http_client(
    raw_url: &str,
    field: &str,
    timeout_seconds: u64,
) -> Result<(Url, reqwest::Client), AppError> {
    build_pinned_http_client_for_allowlist_env(
        raw_url,
        field,
        "MDN_AGENTS_MCP_ALLOWED_HOSTS",
        timeout_seconds,
    )
    .await
}

async fn build_pinned_streamable_http_client_with_addrs(
    raw_url: &str,
    field: &str,
    timeout_seconds: u64,
) -> Result<(Url, reqwest::Client, Vec<SocketAddr>), AppError> {
    build_pinned_http_client_with_addrs_for_allowlist_env(
        raw_url,
        field,
        "MDN_AGENTS_MCP_ALLOWED_HOSTS",
        timeout_seconds,
    )
    .await
}

fn validate_nested_scope_pins(
    value: &Value,
    pinned_ontology: Option<&str>,
    pinned_org: Option<&str>,
) -> Result<(), AppError> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let normalized = normalize_key_for_security(key);
                if let Some(expected_ontology) = pinned_ontology
                    && matches!(
                        normalized.as_str(),
                        "ontology" | "ontologyname" | "ontologyid"
                    )
                    && child.as_str() != Some(expected_ontology)
                {
                    return Err(AppError::forbidden(format!(
                        "MCP tool argument '{key}' does not match server pinned_ontology"
                    ))
                    .with_known_execution_outcome());
                }
                if let Some(expected_org) = pinned_org
                    && matches!(
                        normalized.as_str(),
                        "organization" | "organizationid" | "orgid"
                    )
                    && child.as_str() != Some(expected_org)
                {
                    return Err(AppError::forbidden(format!(
                        "MCP tool argument '{key}' does not match server pinned_organization_id"
                    ))
                    .with_known_execution_outcome());
                }
                validate_nested_scope_pins(child, pinned_ontology, pinned_org)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                validate_nested_scope_pins(item, pinned_ontology, pinned_org)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn apply_streamable_http_scope_pinning(
    cfg: &StreamableHttpMcpServerConfig,
    tool_name: &str,
    args: &Value,
) -> Result<Value, AppError> {
    let mut effective = match args {
        Value::Null => Map::new(),
        Value::Object(map) => map.clone(),
        _ => {
            return Err(
                AppError::bad_request("MCP tool arguments must be a JSON object")
                    .with_known_execution_outcome(),
            );
        }
    };

    let is_ontology_service = tool_name.starts_with("ontology_");
    let is_builtin_ontology_tool = MDN_FOUNDRY_ONTOLOGY_ARG_TOOLS.contains(&tool_name);

    if cfg.pinned_ontology.is_some() && !is_ontology_service && !is_builtin_ontology_tool {
        return Err(AppError::forbidden(format!(
            "MCP tool '{tool_name}' does not support wire-level pinned_ontology enforcement"
        ))
        .with_known_execution_outcome());
    }
    // Foundry scopes direct reads with plain keys. A task can select a different release.
    // Keep task and scenario contexts outside this dual-pinned read path.
    let direct_read = matches!(tool_name, "query_ontology" | "evaluate_ontology")
        && cfg.pinned_ontology.is_some()
        && !effective.contains_key("taskId")
        && !effective.contains_key("scenarioId");
    if cfg.pinned_organization_id.is_some() && !is_ontology_service && !direct_read {
        return Err(AppError::forbidden(format!(
            "MCP tool '{tool_name}' does not support wire-level pinned_organization_id enforcement for this request"
        ))
        .with_known_execution_outcome());
    }

    validate_nested_scope_pins(
        args,
        cfg.pinned_ontology.as_deref(),
        cfg.pinned_organization_id.as_deref(),
    )?;

    let (ontology_key, organization_key) = if is_ontology_service {
        ("_ontology", "_organization")
    } else {
        ("ontology", "organization")
    };
    if let Some(ontology) = &cfg.pinned_ontology {
        effective.insert(ontology_key.to_string(), json!(ontology));
    }
    if let Some(organization) = &cfg.pinned_organization_id {
        effective.insert(organization_key.to_string(), json!(organization));
    }

    Ok(Value::Object(effective))
}

fn build_streamable_http_headers(
    identity: &McpIdentity<'_>,
    mcp_session_id: Option<&str>,
    protocol_version: Option<&str>,
    trace: &StreamableHttpMcpTraceContext,
) -> Result<HeaderMap, AppError> {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(
        ACCEPT,
        HeaderValue::from_static("application/json, text/event-stream"),
    );
    if let Some(version) = protocol_version
        && let Ok(value) = HeaderValue::from_str(version)
    {
        headers.insert(HeaderName::from_static("mcp-protocol-version"), value);
    }
    if let Some(token) = identity.bearer() {
        let trimmed = token.trim();
        if trimmed.is_empty() || trimmed.contains('\r') || trimmed.contains('\n') {
            return Err(AppError::forbidden(
                "resolved MCP Bearer token is empty or contains invalid header characters",
            )
            .with_known_execution_outcome());
        }
        let value = HeaderValue::from_str(&format!("Bearer {trimmed}")).map_err(|_| {
            AppError::forbidden(
                "resolved MCP Bearer token cannot be encoded as Authorization header",
            )
            .with_known_execution_outcome()
        })?;
        headers.insert(AUTHORIZATION, value);
    }
    if let Some(assertion) = identity.assertion(chrono::Utc::now().timestamp())? {
        let mut value = HeaderValue::from_str(&assertion)
            .map_err(|_| AppError::forbidden("cannot build on_behalf_of header"))?;
        value.set_sensitive(true);
        headers.insert(ON_BEHALF_OF, value);
    }
    if let Some(session_id) = mcp_session_id
        && let Ok(value) = HeaderValue::from_str(session_id)
    {
        headers.insert(HeaderName::from_static("mcp-session-id"), value);
    }
    if let Some(tenant_id) = trace.tenant_id
        && let Ok(value) = HeaderValue::from_str(&tenant_id.to_string())
    {
        headers.insert(HeaderName::from_static("x-mdn-agents-tenant-id"), value);
    }
    if let Some(session_id) = trace.session_id
        && let Ok(value) = HeaderValue::from_str(&session_id.to_string())
    {
        headers.insert(HeaderName::from_static("x-mdn-agents-session-id"), value);
    }
    if let Some(tool_call_id) = trace.tool_call_id
        && let Ok(value) = HeaderValue::from_str(&tool_call_id.to_string())
    {
        headers.insert(HeaderName::from_static("x-mdn-agents-tool-call-id"), value);
    }
    Ok(headers)
}

fn remaining_deadline(deadline: tokio::time::Instant) -> Result<Duration, AppError> {
    let now = tokio::time::Instant::now();
    if deadline <= now {
        return Err(AppError::bad_request("MCP operation timed out"));
    }
    Ok(deadline.saturating_duration_since(now))
}

async fn read_bounded_response_bytes(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, AppError> {
    if let Some(content_length) = response.content_length()
        && usize::try_from(content_length).map_or(true, |len| len > max_bytes)
    {
        return Err(AppError::bad_request(format!(
            "MCP server response exceeds maximum size of {max_bytes} bytes"
        )));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(AppError::bad_request(format!(
                "MCP server response exceeds maximum size of {max_bytes} bytes"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn redact_generic_bearer_tokens(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if i + 7 <= bytes.len() && bytes[i..i + 7].eq_ignore_ascii_case(b"bearer ") {
            out.push_str(&input[i..i + 7]);
            i += 7;
            while i < bytes.len() && bytes[i] == b' ' {
                out.push(' ');
                i += 1;
            }
            let start = i;
            while i < bytes.len()
                && !bytes[i].is_ascii_whitespace()
                && !matches!(bytes[i], b'"' | b'\'' | b',' | b')' | b']' | b'}' | b';')
            {
                i += 1;
            }
            if i > start {
                out.push_str("<redacted>");
            }
            continue;
        }
        let ch = input[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn redact_bearer_from_text(text: &str, bearer_token: Option<&str>) -> String {
    let redacted_exact = match bearer_token
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(token) => text.replace(token, "<redacted>"),
        None => text.to_string(),
    };
    redact_generic_bearer_tokens(&redacted_exact)
}

fn sanitize_and_redact_error(raw: &str, bearer_token: Option<&str>, max_chars: usize) -> String {
    let redacted = redact_bearer_from_text(raw, bearer_token);
    let cleaned: String = redacted
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        let mut prefix: String = trimmed.chars().take(max_chars).collect();
        prefix.push_str("...");
        prefix
    }
}

fn parse_sse_jsonrpc_messages(body: &str) -> Result<Vec<Value>, AppError> {
    let stripped = body.strip_prefix('\u{feff}').unwrap_or(body);
    let normalized = stripped.replace("\r\n", "\n").replace('\r', "\n");
    let mut messages = Vec::new();
    for event_block in normalized.split("\n\n") {
        let mut event_type: Option<&str> = None;
        let mut data_lines = Vec::new();
        for line in event_block.lines() {
            if let Some(rest) = line.strip_prefix("event:") {
                event_type = Some(rest.strip_prefix(' ').unwrap_or(rest).trim());
            } else if let Some(rest) = line.strip_prefix("data:") {
                let data = rest.strip_prefix(' ').unwrap_or(rest);
                data_lines.push(data);
            }
        }
        if data_lines.is_empty() {
            continue;
        }
        if let Some(ev) = event_type
            && !ev.is_empty()
            && ev != "message"
        {
            continue;
        }
        let payload = data_lines.join("\n");
        let trimmed = payload.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: Value = serde_json::from_str(trimmed).map_err(|error| {
            AppError::bad_request(format!("invalid JSON in MCP SSE data frame: {error}"))
        })?;
        messages.push(parsed);
    }
    Ok(messages)
}

fn is_jsonrpc_response_for_id(item: &Value, expected: &Value) -> bool {
    item.get("id") == Some(expected)
        && item.get("method").is_none()
        && (item.get("result").is_some() || item.get("error").is_some())
}

fn extract_matching_jsonrpc_response(
    messages: Vec<Value>,
    expected_id: u64,
    bearer_token: Option<&str>,
) -> Result<Value, StreamableHttpRpcError> {
    let expected = json!(expected_id);
    for msg in messages {
        if let Some(arr) = msg.as_array() {
            for item in arr {
                if is_jsonrpc_response_for_id(item, &expected) {
                    return unwrap_jsonrpc_envelope(item, bearer_token);
                }
            }
        } else if is_jsonrpc_response_for_id(&msg, &expected) {
            return unwrap_jsonrpc_envelope(&msg, bearer_token);
        }
    }
    Err(StreamableHttpRpcError::Infrastructure(
        AppError::bad_request(format!(
            "MCP server response did not contain JSON-RPC response for id {expected_id}"
        )),
    ))
}

fn is_deterministic_pre_execution_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

fn unwrap_jsonrpc_envelope(
    envelope: &Value,
    bearer_token: Option<&str>,
) -> Result<Value, StreamableHttpRpcError> {
    if let Some(error) = envelope.get("error") {
        let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32000);
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .map(|text| sanitize_and_redact_error(text, bearer_token, 300))
            .filter(|text| !text.is_empty())
            .unwrap_or_else(|| "MCP JSON-RPC error".to_string());
        if let Some(structured) = classify_foundry_jsonrpc_error(code, &message, error.get("data"))
        {
            if structured.is_rate_limited() {
                return Err(StreamableHttpRpcError::RateLimited(structured));
            }
            return Err(StreamableHttpRpcError::DeterministicClient(structured));
        }
        return Err(StreamableHttpRpcError::Other(AppError::bad_request(
            format!("MCP server returned JSON-RPC error ({code}): {message}"),
        )));
    }
    envelope.get("result").cloned().ok_or_else(|| {
        StreamableHttpRpcError::Infrastructure(AppError::bad_request(
            "MCP JSON-RPC response missing result field",
        ))
    })
}

enum StreamableHttpRpcError {
    SessionExpiredHttp(AppError),
    RateLimited(FoundryStructuredError),
    DeterministicClient(FoundryStructuredError),
    Infrastructure(AppError),
    Other(AppError),
}

impl StreamableHttpRpcError {
    fn into_app_error(self) -> AppError {
        self.into_app_error_for_tool(None)
    }

    fn into_app_error_for_tool(self, tool_name: Option<&str>) -> AppError {
        match self {
            Self::SessionExpiredHttp(err) | Self::Infrastructure(err) | Self::Other(err) => err,
            Self::RateLimited(structured) | Self::DeterministicClient(structured) => {
                structured.into_app_error(tool_name)
            }
        }
    }
}

impl From<AppError> for StreamableHttpRpcError {
    fn from(error: AppError) -> Self {
        Self::Other(error)
    }
}

impl From<tokio::time::error::Elapsed> for StreamableHttpRpcError {
    fn from(error: tokio::time::error::Elapsed) -> Self {
        Self::Infrastructure(AppError::from(error))
    }
}

impl From<reqwest::Error> for StreamableHttpRpcError {
    fn from(error: reqwest::Error) -> Self {
        Self::Infrastructure(AppError::from(error))
    }
}

fn is_mcp_session_expired_400_detail(detail: &str) -> bool {
    let lower = detail.trim().to_ascii_lowercase();
    lower.is_empty() || lower.contains("session") || lower.contains("mcp-session-id")
}

fn redact_assertion<'a>(
    body: std::borrow::Cow<'a, str>,
    assertion: Option<&HeaderValue>,
) -> std::borrow::Cow<'a, str> {
    if let Some(raw) = assertion.and_then(|h| h.to_str().ok())
        && body.contains(raw)
    {
        return body.replace(raw, "[redacted]").into();
    }
    body
}

async fn post_streamable_http_jsonrpc(
    client: &reqwest::Client,
    endpoint: &Url,
    identity: &McpIdentity<'_>,
    mcp_session_id: Option<&str>,
    protocol_version: Option<&str>,
    trace: &StreamableHttpMcpTraceContext,
    payload: &Value,
    expected_id: Option<u64>,
    deadline: tokio::time::Instant,
) -> Result<(Option<Value>, Option<String>), AppError> {
    post_streamable_http_jsonrpc_classified(
        client,
        endpoint,
        identity,
        mcp_session_id,
        protocol_version,
        trace,
        payload,
        expected_id,
        deadline,
    )
    .await
    .map_err(StreamableHttpRpcError::into_app_error)
}

async fn post_streamable_http_jsonrpc_classified(
    client: &reqwest::Client,
    endpoint: &Url,
    identity: &McpIdentity<'_>,
    mcp_session_id: Option<&str>,
    protocol_version: Option<&str>,
    trace: &StreamableHttpMcpTraceContext,
    payload: &Value,
    expected_id: Option<u64>,
    deadline: tokio::time::Instant,
) -> Result<(Option<Value>, Option<String>), StreamableHttpRpcError> {
    let headers = build_streamable_http_headers(identity, mcp_session_id, protocol_version, trace)?;
    let assertion = headers.get(ON_BEHALF_OF).cloned();
    let remaining = remaining_deadline(deadline).map_err(StreamableHttpRpcError::Infrastructure)?;
    let response = tokio::time::timeout(
        remaining,
        client
            .post(endpoint.clone())
            .headers(headers)
            .json(payload)
            .send(),
    )
    .await??;

    let status = response.status();
    let response_headers = response.headers().clone();
    let returned_session_id = response_headers
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string);
    let content_type = response_headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();

    if status.is_redirection() {
        let err = AppError::forbidden(format!(
            "MCP server attempted disallowed HTTP redirect ({status})"
        ));
        return Err(StreamableHttpRpcError::Other(
            if is_deterministic_pre_execution_redirect(status) {
                err.with_known_execution_outcome()
            } else {
                err
            },
        ));
    }
    if !status.is_success() {
        let remaining_for_body = deadline.saturating_duration_since(tokio::time::Instant::now());
        let bytes = if remaining_for_body.is_zero() {
            Vec::new()
        } else {
            tokio::time::timeout(
                remaining_for_body,
                read_bounded_response_bytes(response, 16 * 1024),
            )
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default()
        };
        let raw_body = redact_assertion(String::from_utf8_lossy(&bytes), assertion.as_ref());
        if assertion.is_some()
            && let Some(error) = crate::mcp_identity::foundry_refusal(status, &raw_body)
        {
            return Err(StreamableHttpRpcError::Other(error));
        }
        let detail = sanitize_and_redact_error(&raw_body, identity.bearer(), 200);
        match classify_foundry_http_error(status, &response_headers, &raw_body, &detail) {
            FoundryHttpErrorClassification::Deterministic(structured) => {
                let is_session_expired_http = mcp_session_id.is_some()
                    && (status == StatusCode::NOT_FOUND
                        || (status == StatusCode::BAD_REQUEST
                            && is_mcp_session_expired_400_detail(&detail)));
                if is_session_expired_http {
                    return Err(StreamableHttpRpcError::SessionExpiredHttp(
                        structured.into_app_error(None),
                    ));
                }
                if structured.is_rate_limited() {
                    return Err(StreamableHttpRpcError::RateLimited(structured));
                }
                return Err(StreamableHttpRpcError::DeterministicClient(structured));
            }
            FoundryHttpErrorClassification::Ambiguous {
                status,
                message,
                is_infrastructure_failure,
            } => {
                let app_err = AppError::bad_request(if message.is_empty() {
                    format!("MCP server returned HTTP status {status}")
                } else {
                    format!("MCP server returned HTTP status {status}: {message}")
                })
                .with_structured_details(json!({"http_status":status.as_u16()}));
                return Err(if is_infrastructure_failure {
                    StreamableHttpRpcError::Infrastructure(app_err)
                } else {
                    StreamableHttpRpcError::Other(app_err)
                });
            }
        }
    }

    let Some(expected_id) = expected_id else {
        return Ok((None, returned_session_id));
    };

    if status == StatusCode::ACCEPTED || status == StatusCode::NO_CONTENT {
        return Err(StreamableHttpRpcError::Infrastructure(
            AppError::bad_request(format!(
                "MCP server returned HTTP {status} without a JSON-RPC response body for id {expected_id}"
            )),
        ));
    }

    let remaining = remaining_deadline(deadline).map_err(StreamableHttpRpcError::Infrastructure)?;
    let bytes = tokio::time::timeout(
        remaining,
        read_bounded_response_bytes(response, STREAMABLE_HTTP_MAX_RESPONSE_BYTES),
    )
    .await
    .map_err(StreamableHttpRpcError::from)?
    .map_err(StreamableHttpRpcError::Infrastructure)?;
    let body_text = String::from_utf8(bytes).map_err(|_| {
        StreamableHttpRpcError::Infrastructure(AppError::bad_request(
            "MCP server returned non-UTF-8 response body",
        ))
    })?;
    let body_text = redact_assertion(body_text.into(), assertion.as_ref());
    let messages = if content_type.starts_with("text/event-stream") {
        parse_sse_jsonrpc_messages(&body_text).map_err(StreamableHttpRpcError::Infrastructure)?
    } else {
        let parsed: Value = serde_json::from_str(body_text.trim()).map_err(|error| {
            StreamableHttpRpcError::Infrastructure(AppError::bad_request(format!(
                "MCP server returned invalid JSON: {error}"
            )))
        })?;
        vec![parsed]
    };

    let result = extract_matching_jsonrpc_response(messages, expected_id, identity.bearer())?;
    Ok((Some(result), returned_session_id))
}

async fn teardown_streamable_http_mcp_session(
    client: &reqwest::Client,
    endpoint: &Url,
    identity: &McpIdentity<'_>,
    mcp_session_id: Option<&str>,
    protocol_version: &str,
    trace: &StreamableHttpMcpTraceContext,
) {
    let Some(sid) = mcp_session_id else {
        return;
    };
    let Ok(headers) =
        build_streamable_http_headers(identity, Some(sid), Some(protocol_version), trace)
    else {
        return;
    };
    let _ = tokio::time::timeout(
        Duration::from_millis(STREAMABLE_HTTP_TEARDOWN_TIMEOUT_MS),
        client.delete(endpoint.clone()).headers(headers).send(),
    )
    .await;
}

async fn initialize_streamable_http_mcp_session_classified(
    client: &reqwest::Client,
    endpoint: &Url,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
    deadline: tokio::time::Instant,
) -> Result<(Option<String>, String), StreamableHttpRpcError> {
    let init_request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": STREAMABLE_HTTP_MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {
                "name": "mdn-agents-api",
                "version": env!("CARGO_PKG_VERSION")
            }
        }
    });
    let (init_result, session_id) = post_streamable_http_jsonrpc_classified(
        client,
        endpoint,
        identity,
        None,
        None,
        trace,
        &init_request,
        Some(1),
        deadline,
    )
    .await?;

    let negotiated_version = init_result
        .as_ref()
        .and_then(|value| value.get("protocolVersion"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(STREAMABLE_HTTP_MCP_PROTOCOL_VERSION)
        .to_string();

    let initialized_notification = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    });
    match post_streamable_http_jsonrpc_classified(
        client,
        endpoint,
        identity,
        session_id.as_deref(),
        Some(&negotiated_version),
        trace,
        &initialized_notification,
        None,
        deadline,
    )
    .await
    {
        Ok(_) => {}
        Err(err) => {
            let app_err = err.into_app_error();
            if app_err.status == StatusCode::UNAUTHORIZED || app_err.status == StatusCode::FORBIDDEN
            {
                teardown_streamable_http_mcp_session(
                    client,
                    endpoint,
                    identity,
                    session_id.as_deref(),
                    &negotiated_version,
                    trace,
                )
                .await;
                return Err(StreamableHttpRpcError::Other(
                    app_err.with_known_execution_outcome(),
                ));
            }
            // Some stateless MCP servers reject notifications/initialized with 400/405.
        }
    }

    Ok((session_id, negotiated_version))
}

async fn initialize_streamable_http_mcp_session(
    client: &reqwest::Client,
    endpoint: &Url,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
    deadline: tokio::time::Instant,
) -> Result<(Option<String>, String), AppError> {
    initialize_streamable_http_mcp_session_classified(client, endpoint, identity, trace, deadline)
        .await
        .map_err(|err| err.into_app_error().with_known_execution_outcome())
}

pub(crate) async fn streamable_http_mcp_health_check(
    cfg: &StreamableHttpMcpServerConfig,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
) -> Result<(), AppError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(cfg.timeout_seconds);
    if let Some(health_url) = cfg.health_url.as_deref() {
        let (url, client) = build_pinned_streamable_http_client(
            health_url,
            "config.health_url",
            cfg.timeout_seconds,
        )
        .await?;
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        if identity.bearer().is_some() {
            let auth_headers = build_streamable_http_headers(identity, None, None, trace)?;
            for name in ["authorization", ON_BEHALF_OF] {
                if let Some(value) = auth_headers.get(name) {
                    headers.insert(name, value.clone());
                }
            }
        }
        let response = tokio::time::timeout(
            remaining_deadline(deadline)?,
            client.get(url).headers(headers).send(),
        )
        .await??;
        let status = response.status();
        if status.is_redirection() {
            return Err(AppError::forbidden(format!(
                "MCP health_url attempted disallowed HTTP redirect ({status})"
            )));
        }
        if !status.is_success() {
            return Err(AppError::bad_request(format!(
                "MCP health_url returned status {status}"
            )));
        }
        return Ok(());
    }

    let (endpoint, client) =
        build_pinned_streamable_http_client(&cfg.endpoint, "config.endpoint", cfg.timeout_seconds)
            .await?;
    let (session_id, protocol_version) =
        initialize_streamable_http_mcp_session(&client, &endpoint, identity, trace, deadline)
            .await?;
    teardown_streamable_http_mcp_session(
        &client,
        &endpoint,
        identity,
        session_id.as_deref(),
        &protocol_version,
        trace,
    )
    .await;
    Ok(())
}

pub(crate) async fn discover_streamable_http_mcp_tools(
    cfg: &StreamableHttpMcpServerConfig,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
) -> Result<Vec<McpToolDescriptor>, AppError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(cfg.timeout_seconds);
    let (endpoint, client) =
        build_pinned_streamable_http_client(&cfg.endpoint, "config.endpoint", cfg.timeout_seconds)
            .await?;
    let (session_id, protocol_version) =
        initialize_streamable_http_mcp_session(&client, &endpoint, identity, trace, deadline)
            .await?;

    let discovery_result = async {
        let mut discovered = Vec::new();
        let mut seen_tool_names = HashSet::new();
        let mut inspected_count = 0usize;
        let mut cursor: Option<String> = None;
        let mut seen_cursors = HashSet::new();

        for page in 0..STREAMABLE_HTTP_MAX_DISCOVERY_PAGES {
            let req_id = (page as u64) + 2;
            let params = match cursor.as_deref() {
                Some(token) => json!({ "cursor": token }),
                None => json!({}),
            };
            let payload = json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "tools/list",
                "params": params
            });
            let (result, _) = post_streamable_http_jsonrpc(
                &client,
                &endpoint,
                identity,
                session_id.as_deref(),
                Some(&protocol_version),
                trace,
                &payload,
                Some(req_id),
                deadline,
            )
            .await?;
            let result = result
                .ok_or_else(|| AppError::bad_request("MCP tools/list returned empty result"))?;
            let tools = result
                .get("tools")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    AppError::bad_request("MCP tools/list result missing tools array")
                })?;

            for item in tools {
                inspected_count += 1;
                if inspected_count > STREAMABLE_HTTP_MAX_INSPECTED_TOOLS {
                    return Err(AppError::bad_request(format!(
                        "MCP server exposed more than {STREAMABLE_HTTP_MAX_INSPECTED_TOOLS} tools during discovery"
                    )));
                }
                let Some(name) = item
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    continue;
                };
                let description = item
                    .get("description")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let annotations = item.get("annotations").cloned();
                if cfg.discovery_mode == McpDiscoveryMode::ReadOnly {
                    let is_read_only = annotations
                        .as_ref()
                        .and_then(|value| value.get("readOnlyHint"))
                        .and_then(Value::as_bool)
                        == Some(true);
                    if !is_read_only {
                        continue;
                    }
                }
                if !seen_tool_names.insert(name.to_string()) {
                    continue;
                }
                discovered.push(McpToolDescriptor {
                    name: name.to_string(),
                    description,
                    annotations,
                });
                if discovered.len() > STREAMABLE_HTTP_MAX_DISCOVERED_TOOLS {
                    return Err(AppError::bad_request(format!(
                        "MCP server discovered more than {STREAMABLE_HTTP_MAX_DISCOVERED_TOOLS} allowlist tools"
                    )));
                }
            }

            let next_cursor = result
                .get("nextCursor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToString::to_string);
            match next_cursor {
                Some(next) => {
                    if next.len() > STREAMABLE_HTTP_MAX_CURSOR_BYTES {
                        return Err(AppError::bad_request(format!(
                            "MCP tools/list nextCursor exceeds maximum length of {STREAMABLE_HTTP_MAX_CURSOR_BYTES} bytes"
                        )));
                    }
                    if !seen_cursors.insert(next.clone()) {
                        return Err(AppError::bad_request(
                            "MCP tools/list pagination returned duplicate cursor",
                        ));
                    }
                    if page + 1 == STREAMABLE_HTTP_MAX_DISCOVERY_PAGES {
                        return Err(AppError::bad_request(format!(
                            "MCP tools/list pagination exceeded {STREAMABLE_HTTP_MAX_DISCOVERY_PAGES} pages"
                        )));
                    }
                    cursor = Some(next);
                }
                None => break,
            }
        }

        Ok(discovered)
    }
    .await;

    teardown_streamable_http_mcp_session(
        &client,
        &endpoint,
        identity,
        session_id.as_deref(),
        &protocol_version,
        trace,
    )
    .await;

    discovery_result
}

fn get_or_create_warm_session_slot(
    pool_key: &StreamableHttpSessionPoolKey,
) -> (WarmSessionSlot, u64) {
    let mut pool = streamable_http_session_pool()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    warm_slot(&mut pool, pool_key)
}

fn warm_slot(
    pool: &mut StreamableHttpSessionPoolState,
    pool_key: &StreamableHttpSessionPoolKey,
) -> (WarmSessionSlot, u64) {
    pool.slots.retain(|_, (slot, last_touched)| {
        if last_touched.elapsed() < STREAMABLE_HTTP_WARM_SESSION_MAX_AGE {
            return true;
        }
        slot.try_lock().map(|guard| guard.is_some()).unwrap_or(true)
            && last_touched.elapsed() < STREAMABLE_HTTP_WARM_SESSION_MAX_AGE
    });
    if let Some((slot, last_touched)) = pool.slots.get_mut(pool_key) {
        *last_touched = StdInstant::now();
        return (slot.clone(), pool.next_generation);
    }
    if pool.slots.len() >= STREAMABLE_HTTP_MAX_WARM_SESSIONS
        && let Some(oldest_key) = pool
            .slots
            .iter()
            .min_by_key(|(_, (_, touched))| *touched)
            .map(|(k, _)| k.clone())
    {
        pool.slots.remove(&oldest_key);
    }
    let slot = Arc::new(tokio::sync::Mutex::new(None));
    pool.slots
        .insert(pool_key.clone(), (slot.clone(), StdInstant::now()));
    (slot, pool.next_generation)
}

fn next_warm_session_generation() -> u64 {
    let mut pool = streamable_http_session_pool()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let generation = pool.next_generation;
    pool.next_generation = pool.next_generation.saturating_add(1);
    generation
}

async fn acquire_warm_streamable_http_session_classified(
    pool_key: &StreamableHttpSessionPoolKey,
    client: &reqwest::Client,
    endpoint: &Url,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
    deadline: tokio::time::Instant,
    evict_generation: Option<u64>,
) -> Result<(Arc<WarmStreamableHttpMcpSession>, bool), StreamableHttpRpcError> {
    let (slot, _) = get_or_create_warm_session_slot(pool_key);
    let mut guard = slot.lock().await;
    if let Some(evict_gen) = evict_generation
        && guard
            .as_ref()
            .is_some_and(|existing| existing.generation == evict_gen)
    {
        *guard = None;
    }
    if let Some(existing) = guard.as_ref() {
        if existing.is_fresh() {
            existing.touch();
            return Ok((existing.clone(), true));
        }
        *guard = None;
    }
    let (mcp_session_id, protocol_version) = initialize_streamable_http_mcp_session_classified(
        client, endpoint, identity, trace, deadline,
    )
    .await?;
    let generation = next_warm_session_generation();
    let warm = Arc::new(WarmStreamableHttpMcpSession::new(
        generation,
        endpoint.clone(),
        client.clone(),
        mcp_session_id,
        protocol_version,
    ));
    warm.touch();
    *guard = Some(warm.clone());
    Ok((warm, false))
}

async fn evict_warm_streamable_http_session(
    pool_key: &StreamableHttpSessionPoolKey,
    generation: u64,
) {
    let maybe_slot = {
        let pool = streamable_http_session_pool()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        pool.slots.get(pool_key).map(|(slot, _)| slot.clone())
    };
    if let Some(slot) = maybe_slot {
        let mut guard = slot.lock().await;
        if guard
            .as_ref()
            .is_some_and(|existing| existing.generation == generation)
        {
            *guard = None;
        }
    }
}

async fn evict_warm_streamable_http_sessions_for_endpoint(endpoint: &str) {
    let slots: Vec<WarmSessionSlot> = {
        let pool = streamable_http_session_pool()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        pool.slots
            .iter()
            .filter(|(key, _)| key.endpoint == endpoint)
            .map(|(_, (slot, _))| slot.clone())
            .collect()
    };
    for slot in slots {
        let mut guard = slot.lock().await;
        *guard = None;
    }
}

pub(crate) async fn prepare_streamable_http_mcp_call(
    cfg: StreamableHttpMcpServerConfig,
    tool_name: &str,
    args: &Value,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
) -> Result<PreparedStreamableHttpMcpCall, AppError> {
    prepare_mcp_call(
        cfg,
        tool_name,
        args,
        identity,
        trace,
        Some(global_warm_mcp_circuit_breaker()),
    )
    .await
}

/// An internal clearance check must neither trip nor reset the business endpoint's circuit.
pub(crate) async fn call_mcp_clearance_check(
    cfg: StreamableHttpMcpServerConfig,
    tool_name: &str,
    args: &Value,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
) -> Result<McpCallResponse, AppError> {
    let prepared = prepare_mcp_call(cfg, tool_name, args, identity, trace, None).await?;
    execute_prepared_streamable_http_mcp_call(prepared, identity, trace).await
}

async fn prepare_mcp_call(
    cfg: StreamableHttpMcpServerConfig,
    tool_name: &str,
    args: &Value,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
    breaker: Option<&Arc<WarmMcpCircuitBreakerRegistry>>,
) -> Result<PreparedStreamableHttpMcpCall, AppError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(cfg.timeout_seconds);
    let mut effective_args = apply_streamable_http_scope_pinning(&cfg, tool_name, args)?;
    let applied_limit = apply_graph_traversal_default_limits(tool_name, &mut effective_args)?;
    let _ = build_streamable_http_headers(identity, None, None, trace)?;
    let (endpoint, client, pinned_addrs) = build_pinned_streamable_http_client_with_addrs(
        &cfg.endpoint,
        "config.endpoint",
        cfg.timeout_seconds,
    )
    .await?;
    let permit = breaker
        .map(|registry| {
            registry.try_acquire(endpoint.as_str(), cfg.effective_circuit_breaker_config())
        })
        .transpose()
        .map_err(|open_err| open_err.into_app_error())?;

    let pool_key =
        StreamableHttpSessionPoolKey::new(&endpoint, identity, pinned_addrs, cfg.timeout_seconds);
    let (session, was_reused) = match acquire_warm_streamable_http_session_classified(
        &pool_key, &client, &endpoint, identity, trace, deadline, None,
    )
    .await
    {
        Ok(acquired) => acquired,
        Err(StreamableHttpRpcError::Infrastructure(err)) => {
            if permit.is_some_and(CircuitBreakerPermit::record_infrastructure_failure) {
                evict_warm_streamable_http_sessions_for_endpoint(endpoint.as_str()).await;
            }
            return Err(err.with_known_execution_outcome());
        }
        Err(
            StreamableHttpRpcError::RateLimited(structured)
            | StreamableHttpRpcError::DeterministicClient(structured),
        ) => {
            if let Some(permit) = permit {
                permit.record_non_tripping_outcome();
            }
            return Err(structured.into_app_error(Some(tool_name)));
        }
        Err(other) => {
            if let Some(permit) = permit {
                permit.record_non_tripping_outcome();
            }
            return Err(other.into_app_error().with_known_execution_outcome());
        }
    };
    Ok(PreparedStreamableHttpMcpCall {
        cfg,
        pool_key,
        session,
        was_reused,
        tool: tool_name.to_string(),
        effective_args,
        applied_limit,
        circuit_permit: permit,
        deadline,
    })
}

pub(crate) async fn teardown_prepared_streamable_http_mcp_call(
    mut prepared: PreparedStreamableHttpMcpCall,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
) {
    if let Some(permit) = prepared.circuit_permit.take() {
        permit.release_without_effect();
    }
    evict_warm_streamable_http_session(&prepared.pool_key, prepared.session.generation).await;
    // Only send remote HTTP DELETE when no concurrent in-flight caller still holds an Arc to this session.
    if let Ok(sole_session) = Arc::try_unwrap(prepared.session) {
        teardown_streamable_http_mcp_session(
            &sole_session.client,
            &sole_session.endpoint,
            identity,
            sole_session.mcp_session_id.as_deref(),
            &sole_session.protocol_version,
            trace,
        )
        .await;
    }
}

pub(crate) struct StreamableHttpMcpSession {
    cfg: StreamableHttpMcpServerConfig,
    endpoint: reqwest::Url,
    client: reqwest::Client,
    mcp_session_id: Option<String>,
    protocol_version: String,
    pending_open_permit: Option<CircuitBreakerPermit>,
    deadline: tokio::time::Instant,
    next_request_id: u64,
}

impl StreamableHttpMcpSession {
    pub(crate) async fn open(
        cfg: StreamableHttpMcpServerConfig,
        identity: &McpIdentity<'_>,
        trace: &StreamableHttpMcpTraceContext,
    ) -> Result<Self, AppError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(cfg.timeout_seconds);
        let _ = build_streamable_http_headers(identity, None, None, trace)?;
        let (endpoint, client) = build_pinned_streamable_http_client(
            &cfg.endpoint,
            "config.endpoint",
            cfg.timeout_seconds,
        )
        .await?;
        let breaker_cfg = cfg.effective_circuit_breaker_config();
        let permit = global_warm_mcp_circuit_breaker()
            .try_acquire(endpoint.as_str(), breaker_cfg)
            .map_err(|open_err| open_err.into_app_error())?;
        let (mcp_session_id, protocol_version) =
            match initialize_streamable_http_mcp_session_classified(
                &client, &endpoint, identity, trace, deadline,
            )
            .await
            {
                Ok(session) => {
                    // Do NOT call `permit.record_success()` on initialize alone:
                    // keep the permit pending until an actual `tools/call` succeeds so repeated
                    // `initialize=200` + `tools/call=5xx` cycles across fresh sessions accumulate
                    // failures and trip the Warm MCP circuit breaker cleanly.
                    session
                }
                Err(StreamableHttpRpcError::Infrastructure(err)) => {
                    if permit.record_infrastructure_failure() {
                        evict_warm_streamable_http_sessions_for_endpoint(endpoint.as_str()).await;
                    }
                    return Err(err.with_known_execution_outcome());
                }
                Err(StreamableHttpRpcError::RateLimited(structured)) => {
                    permit.record_non_tripping_outcome();
                    return Err(structured.into_app_error(None));
                }
                Err(StreamableHttpRpcError::DeterministicClient(structured)) => {
                    permit.record_non_tripping_outcome();
                    return Err(structured.into_app_error(None));
                }
                Err(other) => {
                    permit.record_non_tripping_outcome();
                    return Err(other.into_app_error().with_known_execution_outcome());
                }
            };
        Ok(Self {
            cfg,
            endpoint,
            client,
            mcp_session_id,
            protocol_version,
            pending_open_permit: Some(permit),
            deadline,
            next_request_id: 2,
        })
    }

    pub(crate) async fn call_tool(
        &mut self,
        tool_name: &str,
        args: &Value,
        identity: &McpIdentity<'_>,
        trace: &StreamableHttpMcpTraceContext,
    ) -> Result<McpCallResponse, AppError> {
        let mut effective_args = apply_streamable_http_scope_pinning(&self.cfg, tool_name, args)?;
        let applied_limit = apply_graph_traversal_default_limits(tool_name, &mut effective_args)?;
        let breaker_cfg = self.cfg.effective_circuit_breaker_config();
        let mut rate_limit_attempt: u32 = 0;

        loop {
            let permit = match self.pending_open_permit.take() {
                Some(pending) => pending,
                None => global_warm_mcp_circuit_breaker()
                    .try_acquire(self.endpoint.as_str(), breaker_cfg)
                    .map_err(|open_err| open_err.into_app_error())?,
            };
            let request_id = self.next_request_id;
            self.next_request_id = self.next_request_id.saturating_add(1);
            let call_payload = json!({
                "jsonrpc": "2.0",
                "id": request_id,
                "method": "tools/call",
                "params": {
                    "name": tool_name,
                    "arguments": &effective_args
                }
            });
            match post_streamable_http_jsonrpc_classified(
                &self.client,
                &self.endpoint,
                identity,
                self.mcp_session_id.as_deref(),
                Some(&self.protocol_version),
                trace,
                &call_payload,
                Some(request_id),
                self.deadline,
            )
            .await
            {
                Ok((Some(result), _)) => {
                    match extract_mcp_tool_call_result(
                        tool_name,
                        result,
                        identity.bearer(),
                        applied_limit,
                    ) {
                        Ok(response) => {
                            permit.record_success();
                            return Ok(response);
                        }
                        Err(tool_err) => {
                            permit.record_non_tripping_outcome();
                            return Err(tool_err);
                        }
                    }
                }
                Ok((None, _)) => {
                    if permit.record_infrastructure_failure() {
                        evict_warm_streamable_http_sessions_for_endpoint(self.endpoint.as_str())
                            .await;
                    }
                    return Err(AppError::bad_request(
                        "MCP tools/call returned empty result",
                    ));
                }
                Err(StreamableHttpRpcError::RateLimited(structured)) => {
                    permit.record_non_tripping_outcome();
                    if structured.retryable {
                        let retry_ms = structured
                            .retry_after_ms
                            .unwrap_or(DEFAULT_RATE_LIMIT_RETRY_AFTER_MS);
                        let remaining = self
                            .deadline
                            .saturating_duration_since(tokio::time::Instant::now());
                        if let Some(wait) =
                            compute_inline_rate_limit_sleep(retry_ms, remaining, rate_limit_attempt)
                        {
                            rate_limit_attempt = rate_limit_attempt.saturating_add(1);
                            tokio::time::sleep(wait).await;
                            continue;
                        }
                    }
                    return Err(structured.into_app_error(Some(tool_name)));
                }
                Err(StreamableHttpRpcError::DeterministicClient(structured)) => {
                    permit.record_non_tripping_outcome();
                    if structured.is_object_set_limit_exceeded()
                        && is_graph_traversal_tool(tool_name)
                    {
                        return Ok(McpCallResponse {
                            result: build_degraded_object_set_limit_result(
                                tool_name,
                                applied_limit,
                                &structured,
                            ),
                            ..Default::default()
                        });
                    }
                    return Err(structured.into_app_error(Some(tool_name)));
                }
                Err(StreamableHttpRpcError::Infrastructure(err)) => {
                    if permit.record_infrastructure_failure() {
                        evict_warm_streamable_http_sessions_for_endpoint(self.endpoint.as_str())
                            .await;
                    }
                    return Err(err);
                }
                Err(other) => {
                    permit.record_non_tripping_outcome();
                    return Err(other.into_app_error_for_tool(Some(tool_name)));
                }
            }
        }
    }

    pub(crate) async fn teardown(
        mut self,
        identity: &McpIdentity<'_>,
        trace: &StreamableHttpMcpTraceContext,
    ) {
        if let Some(permit) = self.pending_open_permit.take() {
            permit.release_without_effect();
        }
        teardown_streamable_http_mcp_session(
            &self.client,
            &self.endpoint,
            identity,
            self.mcp_session_id.as_deref(),
            &self.protocol_version,
            trace,
        )
        .await;
    }
}

pub(crate) async fn call_streamable_http_mcp_tool(
    cfg: StreamableHttpMcpServerConfig,
    tool_name: &str,
    args: &Value,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
) -> Result<McpCallResponse, AppError> {
    let prepared = prepare_streamable_http_mcp_call(cfg, tool_name, args, identity, trace).await?;
    execute_prepared_streamable_http_mcp_call(prepared, identity, trace).await
}

pub(crate) async fn execute_prepared_streamable_http_mcp_call(
    mut prepared: PreparedStreamableHttpMcpCall,
    identity: &McpIdentity<'_>,
    trace: &StreamableHttpMcpTraceContext,
) -> Result<McpCallResponse, AppError> {
    let mut session = prepared.session.clone();
    let mut was_reused = prepared.was_reused;
    let mut pool_key = prepared.pool_key.clone();
    let mut permit = prepared.circuit_permit.take();
    let mut rate_limit_attempt: u32 = 0;

    let result = loop {
        let request_id = session.next_request_id.fetch_add(1, Ordering::Relaxed);
        let call_payload = json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "tools/call",
            "params": {
                "name": &prepared.tool,
                "arguments": &prepared.effective_args
            }
        });
        let attempt = post_streamable_http_jsonrpc_classified(
            &session.client,
            &session.endpoint,
            identity,
            session.mcp_session_id.as_deref(),
            Some(&session.protocol_version),
            trace,
            &call_payload,
            Some(request_id),
            prepared.deadline,
        )
        .await;

        match attempt {
            Ok((Some(res), _)) => {
                session.touch();
                break res;
            }
            Ok((None, _)) => {
                if let Some(p) = permit.take()
                    && p.record_infrastructure_failure()
                {
                    evict_warm_streamable_http_sessions_for_endpoint(session.endpoint.as_str())
                        .await;
                }
                return Err(AppError::bad_request(
                    "MCP tools/call returned empty result",
                ));
            }
            Err(StreamableHttpRpcError::SessionExpiredHttp(_)) if was_reused => {
                was_reused = false;
                let (endpoint, client, pinned_addrs) =
                    build_pinned_streamable_http_client_with_addrs(
                        &prepared.cfg.endpoint,
                        "config.endpoint",
                        prepared.cfg.timeout_seconds,
                    )
                    .await?;
                let refreshed_key = StreamableHttpSessionPoolKey::new(
                    &endpoint,
                    identity,
                    pinned_addrs,
                    prepared.cfg.timeout_seconds,
                );
                if refreshed_key != pool_key {
                    evict_warm_streamable_http_session(&pool_key, session.generation).await;
                }
                let (reopened, _) = match acquire_warm_streamable_http_session_classified(
                    &refreshed_key,
                    &client,
                    &endpoint,
                    identity,
                    trace,
                    prepared.deadline,
                    Some(session.generation),
                )
                .await
                {
                    Ok(reopened) => reopened,
                    Err(StreamableHttpRpcError::Infrastructure(err)) => {
                        if let Some(p) = permit.take()
                            && p.record_infrastructure_failure()
                        {
                            evict_warm_streamable_http_sessions_for_endpoint(endpoint.as_str())
                                .await;
                        }
                        return Err(err.with_known_execution_outcome());
                    }
                    Err(StreamableHttpRpcError::RateLimited(structured)) => {
                        if let Some(p) = permit.take() {
                            p.record_non_tripping_outcome();
                        }
                        return Err(structured.into_app_error(Some(&prepared.tool)));
                    }
                    Err(StreamableHttpRpcError::DeterministicClient(structured)) => {
                        if let Some(p) = permit.take() {
                            p.record_non_tripping_outcome();
                        }
                        return Err(structured.into_app_error(Some(&prepared.tool)));
                    }
                    Err(other) => {
                        if let Some(p) = permit.take() {
                            p.record_non_tripping_outcome();
                        }
                        return Err(other.into_app_error().with_known_execution_outcome());
                    }
                };
                session = reopened;
                pool_key = refreshed_key;
                continue;
            }
            Err(StreamableHttpRpcError::RateLimited(structured)) => {
                if structured.retryable {
                    let retry_ms = structured
                        .retry_after_ms
                        .unwrap_or(DEFAULT_RATE_LIMIT_RETRY_AFTER_MS);
                    let remaining = prepared
                        .deadline
                        .saturating_duration_since(tokio::time::Instant::now());
                    if let Some(wait) =
                        compute_inline_rate_limit_sleep(retry_ms, remaining, rate_limit_attempt)
                    {
                        rate_limit_attempt = rate_limit_attempt.saturating_add(1);
                        tokio::time::sleep(wait).await;
                        continue;
                    }
                }
                if let Some(p) = permit.take() {
                    p.record_non_tripping_outcome();
                }
                return Err(structured.into_app_error(Some(&prepared.tool)));
            }
            Err(StreamableHttpRpcError::DeterministicClient(structured)) => {
                if let Some(p) = permit.take() {
                    p.record_non_tripping_outcome();
                }
                if structured.is_object_set_limit_exceeded()
                    && is_graph_traversal_tool(&prepared.tool)
                {
                    return Ok(McpCallResponse {
                        result: build_degraded_object_set_limit_result(
                            &prepared.tool,
                            prepared.applied_limit,
                            &structured,
                        ),
                        ..Default::default()
                    });
                }
                return Err(structured.into_app_error(Some(&prepared.tool)));
            }
            Err(StreamableHttpRpcError::Infrastructure(err)) => {
                if let Some(p) = permit.take()
                    && p.record_infrastructure_failure()
                {
                    evict_warm_streamable_http_sessions_for_endpoint(session.endpoint.as_str())
                        .await;
                }
                return Err(err);
            }
            Err(other) => {
                if let Some(p) = permit.take() {
                    p.record_non_tripping_outcome();
                }
                return Err(other.into_app_error_for_tool(Some(&prepared.tool)));
            }
        }
    };

    match extract_mcp_tool_call_result(
        &prepared.tool,
        result,
        identity.bearer(),
        prepared.applied_limit,
    ) {
        Ok(response) => {
            if let Some(p) = permit.take() {
                p.record_success();
            }
            Ok(response)
        }
        Err(tool_err) => {
            if let Some(p) = permit.take() {
                p.record_non_tripping_outcome();
            }
            Err(tool_err)
        }
    }
}

fn redact_exact_bearer_in_json_value(value: Value, bearer_token: Option<&str>) -> Value {
    let Some(token) = bearer_token
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return value;
    };
    fn scrub(value: Value, token: &str) -> Value {
        match value {
            Value::String(text) => {
                if text.contains(token) {
                    Value::String(text.replace(token, "<redacted>"))
                } else {
                    Value::String(text)
                }
            }
            Value::Array(items) => {
                Value::Array(items.into_iter().map(|item| scrub(item, token)).collect())
            }
            Value::Object(map) => Value::Object(
                map.into_iter()
                    .map(|(k, v)| {
                        let key = if k.contains(token) {
                            k.replace(token, "<redacted>")
                        } else {
                            k
                        };
                        (key, scrub(v, token))
                    })
                    .collect(),
            ),
            other => other,
        }
    }
    scrub(value, token)
}

fn extract_mcp_tool_call_result(
    tool_name: &str,
    result: Value,
    bearer_token: Option<&str>,
    applied_limit: Option<u64>,
) -> Result<McpCallResponse, AppError> {
    let classification = Classification::from_label(&result["_meta"][CLASSIFICATION_META_KEY]);
    if result.get("isError").and_then(Value::as_bool) == Some(true) {
        let detail = result
            .get("content")
            .and_then(Value::as_array)
            .and_then(|items| {
                items
                    .iter()
                    .filter_map(|item| item.get("text").and_then(Value::as_str))
                    .next()
            })
            .or_else(|| {
                result
                    .get("structuredContent")
                    .and_then(|value| value.get("error"))
                    .and_then(Value::as_str)
            })
            .map(|text| sanitize_and_redact_error(text, bearer_token, 300))
            .filter(|text| !text.is_empty())
            .unwrap_or_else(|| "remote MCP tool reported error".to_string());
        if let Some(structured) = classify_foundry_mcp_is_error(&result, &detail) {
            if structured.is_object_set_limit_exceeded() && is_graph_traversal_tool(tool_name) {
                return Ok(McpCallResponse {
                    result: build_degraded_object_set_limit_result(
                        tool_name,
                        applied_limit,
                        &structured,
                    ),
                    classification,
                    ..Default::default()
                });
            }
            return Err(structured
                .into_app_error(Some(tool_name))
                .with_classification(classification));
        }
        return Err(
            AppError::bad_request(format!("MCP tool {tool_name} failed: {detail}"))
                .with_known_execution_outcome()
                .with_classification(classification),
        );
    }

    let extracted = if let Some(structured) = result.get("structuredContent")
        && !structured.is_null()
    {
        structured.clone()
    } else if let Some(content) = result.get("content").and_then(Value::as_array)
        && content.len() == 1
        && content[0].get("type").and_then(Value::as_str) == Some("text")
        && let Some(text) = content[0].get("text").and_then(Value::as_str)
        && let Ok(parsed) = serde_json::from_str::<Value>(text)
    {
        parsed
    } else {
        result
    };

    let redacted = redact_exact_bearer_in_json_value(extracted, bearer_token);
    Ok(McpCallResponse {
        result: enrich_truncated_graph_result(tool_name, applied_limit, redacted),
        classification,
        ..Default::default()
    })
}

#[allow(dead_code)]
impl McpGatewayConfig {
    pub(crate) fn from_env() -> Result<Self, AppError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    fn from_lookup<F>(lookup: F) -> Result<Self, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let endpoint = lookup("MDN_AGENTS_MCP_GATEWAY_URL")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AppError::bad_request("MDN_AGENTS_MCP_GATEWAY_URL is required"))?;
        let timeout_seconds = lookup("MDN_AGENTS_MCP_TIMEOUT_SECONDS")
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(10);
        let allowed_servers = lookup("MDN_AGENTS_MCP_ALLOWED_SERVERS")
            .map(|value| parse_csv(&value))
            .filter(|servers| !servers.is_empty())
            .ok_or_else(|| {
                AppError::bad_request(
                    "MDN_AGENTS_MCP_ALLOWED_SERVERS must list at least one server",
                )
            })?;

        Ok(Self {
            endpoint,
            timeout_seconds,
            allowed_servers,
        })
    }

    pub(crate) fn allows_server(&self, server: &str) -> bool {
        self.allowed_servers.iter().any(|allowed| allowed == server)
    }

    fn normalized_endpoint(&self) -> String {
        self.endpoint.trim_end_matches('/').to_string()
    }
}

#[async_trait]
#[allow(dead_code)]
pub(crate) trait McpGatewayClient: Send + Sync {
    async fn health_check(&self, config: &McpGatewayConfig) -> Result<(), AppError>;

    async fn call(
        &self,
        config: &McpGatewayConfig,
        request: McpCallRequest,
    ) -> Result<McpCallResponse, AppError>;

    async fn discover_tools(
        &self,
        config: &McpGatewayConfig,
        server: &str,
    ) -> Result<Vec<McpToolDescriptor>, AppError>;
}

#[allow(dead_code)]
pub(crate) struct ReservedMcpGatewayClient;

#[async_trait]
impl McpGatewayClient for ReservedMcpGatewayClient {
    async fn health_check(&self, _config: &McpGatewayConfig) -> Result<(), AppError> {
        Err(AppError::bad_request(
            "MCP gateway health check is reserved but not implemented",
        ))
    }

    async fn call(
        &self,
        config: &McpGatewayConfig,
        request: McpCallRequest,
    ) -> Result<McpCallResponse, AppError> {
        if !config.allows_server(&request.server) {
            return Err(AppError::forbidden(format!(
                "MCP server {} is not allowed",
                request.server
            )));
        }

        Err(AppError::bad_request(
            "MCP gateway call is reserved but not implemented",
        ))
    }

    async fn discover_tools(
        &self,
        config: &McpGatewayConfig,
        server: &str,
    ) -> Result<Vec<McpToolDescriptor>, AppError> {
        if !config.allows_server(server) {
            return Err(AppError::forbidden(format!(
                "MCP server {server} is not allowed"
            )));
        }

        Err(AppError::bad_request(
            "MCP gateway tool discovery is reserved but not implemented",
        ))
    }
}

#[allow(dead_code)]
pub(crate) struct HttpMcpGatewayClient {
    client: reqwest::Client,
}

#[allow(dead_code)]
impl HttpMcpGatewayClient {
    pub(crate) fn new() -> Result<Self, AppError> {
        Ok(Self {
            client: reqwest::Client::builder().build()?,
        })
    }

    fn health_url(config: &McpGatewayConfig) -> String {
        format!("{}/healthz", config.normalized_endpoint())
    }

    fn call_url(config: &McpGatewayConfig) -> String {
        format!("{}/v1/call", config.normalized_endpoint())
    }

    fn tools_url(config: &McpGatewayConfig, server: &str) -> String {
        format!("{}/v1/servers/{server}/tools", config.normalized_endpoint())
    }
}

#[async_trait]
impl McpGatewayClient for HttpMcpGatewayClient {
    async fn health_check(&self, config: &McpGatewayConfig) -> Result<(), AppError> {
        let response = tokio::time::timeout(
            Duration::from_secs(config.timeout_seconds),
            self.client.get(Self::health_url(config)).send(),
        )
        .await??;
        if response.status().is_success() {
            return Ok(());
        }
        Err(AppError::bad_request(format!(
            "MCP gateway health check failed with status {}",
            response.status()
        )))
    }

    async fn call(
        &self,
        config: &McpGatewayConfig,
        mut request: McpCallRequest,
    ) -> Result<McpCallResponse, AppError> {
        if !config.allows_server(&request.server) {
            return Err(AppError::forbidden(format!(
                "MCP server {} is not allowed",
                request.server
            ))
            .with_known_execution_outcome());
        }
        let applied_limit = apply_graph_traversal_default_limits(&request.tool, &mut request.args)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(config.timeout_seconds);
        let response = tokio::time::timeout(
            remaining_deadline(deadline)?,
            self.client
                .post(Self::call_url(config))
                .json(&request)
                .send(),
        )
        .await??;
        let status = response.status();
        let headers = response.headers().clone();
        if !status.is_success() {
            let remaining_for_body =
                deadline.saturating_duration_since(tokio::time::Instant::now());
            let bytes = if remaining_for_body.is_zero() {
                Vec::new()
            } else {
                tokio::time::timeout(
                    remaining_for_body,
                    read_bounded_response_bytes(response, 16 * 1024),
                )
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default()
            };
            let raw_body = String::from_utf8_lossy(&bytes);
            let detail = sanitize_and_redact_error(&raw_body, None, 200);
            return match classify_foundry_http_error(status, &headers, &raw_body, &detail) {
                FoundryHttpErrorClassification::Deterministic(structured) => {
                    if structured.is_object_set_limit_exceeded()
                        && is_graph_traversal_tool(&request.tool)
                    {
                        Ok(McpCallResponse {
                            result: build_degraded_object_set_limit_result(
                                &request.tool,
                                applied_limit,
                                &structured,
                            ),
                            ..Default::default()
                        })
                    } else {
                        Err(structured.into_app_error(Some(&request.tool)))
                    }
                }
                FoundryHttpErrorClassification::Ambiguous {
                    status, message, ..
                } => Err(AppError::bad_request(if message.is_empty() {
                    format!("MCP gateway call failed with status {status}")
                } else {
                    format!("MCP gateway call failed with status {status}: {message}")
                })),
            };
        }
        let mut value = tokio::time::timeout(
            remaining_deadline(deadline)?,
            response.json::<McpCallResponse>(),
        )
        .await??;
        value.result = enrich_truncated_graph_result(&request.tool, applied_limit, value.result);
        Ok(value)
    }

    async fn discover_tools(
        &self,
        config: &McpGatewayConfig,
        server: &str,
    ) -> Result<Vec<McpToolDescriptor>, AppError> {
        if !config.allows_server(server) {
            return Err(AppError::forbidden(format!(
                "MCP server {server} is not allowed"
            )));
        }
        let response = tokio::time::timeout(
            Duration::from_secs(config.timeout_seconds),
            self.client.get(Self::tools_url(config, server)).send(),
        )
        .await??;
        let status = response.status();
        if !status.is_success() {
            return Err(AppError::bad_request(format!(
                "MCP gateway tool discovery failed with status {status}"
            )));
        }
        Ok(response.json::<Vec<McpToolDescriptor>>().await?)
    }
}

fn parse_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use axum::{Json, Router, routing::get, routing::post};
    use serde_json::json;

    use super::{
        HttpMcpGatewayClient, McpCallRequest, McpCallResponse, McpGatewayClient, McpGatewayConfig,
        McpToolDescriptor, ReservedMcpGatewayClient, parse_csv,
    };

    #[test]
    fn person_specific_sessions_share_the_existing_pool_bound() {
        let mut pool = super::StreamableHttpSessionPoolState {
            next_generation: 1,
            slots: Default::default(),
        };
        let url = super::Url::parse("https://example.invalid/mcp").unwrap();
        let identity = super::McpIdentity::Service(Some("fixture"));
        let mut key = super::StreamableHttpSessionPoolKey::new(&url, &identity, vec![], 15);
        for n in 0..2 * super::STREAMABLE_HTTP_MAX_WARM_SESSIONS {
            key.person = Some(n.to_string());
            super::warm_slot(&mut pool, &key);
        }
        assert_eq!(pool.slots.len(), super::STREAMABLE_HTTP_MAX_WARM_SESSIONS);
        assert!(pool.slots.contains_key(&key));
    }

    #[test]
    fn service_headers_are_unchanged_without_delegation() {
        let identity = super::McpIdentity::Service(Some("fixture"));
        let headers = super::build_streamable_http_headers(
            &identity,
            Some("sid"),
            Some("version"),
            &Default::default(),
        )
        .unwrap();
        assert_eq!(headers.len(), 5);
        assert_eq!(headers["authorization"], "Bearer fixture");
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["accept"], "application/json, text/event-stream");
        assert_eq!(headers["mcp-session-id"], "sid");
        assert_eq!(headers["mcp-protocol-version"], "version");
    }

    async fn mock_mcp_health() -> Json<serde_json::Value> {
        Json(json!({"status": "ok"}))
    }

    async fn mock_mcp_call(Json(request): Json<McpCallRequest>) -> Json<McpCallResponse> {
        Json(McpCallResponse {
            result: json!({
                "server": request.server,
                "tool": request.tool,
                "args": request.args,
                "status": "called"
            }),
            ..Default::default()
        })
    }

    async fn mock_mcp_tools() -> Json<Vec<McpToolDescriptor>> {
        Json(vec![
            McpToolDescriptor {
                name: "query".to_string(),
                description: Some("Query warehouse".to_string()),
                annotations: None,
            },
            McpToolDescriptor {
                name: "describe".to_string(),
                description: Some("Describe warehouse".to_string()),
                annotations: None,
            },
        ])
    }

    #[test]
    fn parses_mcp_gateway_config_with_required_allowlist() {
        let config = McpGatewayConfig::from_lookup(|key| match key {
            "MDN_AGENTS_MCP_GATEWAY_URL" => Some("http://127.0.0.1:9900".to_string()),
            "MDN_AGENTS_MCP_TIMEOUT_SECONDS" => Some("15".to_string()),
            "MDN_AGENTS_MCP_ALLOWED_SERVERS" => Some("warehouse, docs ".to_string()),
            _ => None,
        })
        .expect("mcp config");

        assert_eq!(config.endpoint, "http://127.0.0.1:9900");
        assert_eq!(config.timeout_seconds, 15);
        assert!(config.allows_server("warehouse"));
        assert!(config.allows_server("docs"));
        assert!(!config.allows_server("browser"));
    }

    #[test]
    fn mcp_gateway_config_requires_endpoint_and_servers() {
        assert!(McpGatewayConfig::from_lookup(|_| None).is_err());
        assert!(
            McpGatewayConfig::from_lookup(|key| match key {
                "MDN_AGENTS_MCP_GATEWAY_URL" => Some("http://127.0.0.1:9900".to_string()),
                _ => None,
            })
            .is_err()
        );
    }

    #[test]
    fn parses_csv_without_empty_items() {
        assert_eq!(parse_csv(" warehouse, ,docs "), vec!["warehouse", "docs"]);
    }

    #[tokio::test]
    async fn reserved_mcp_gateway_client_fails_closed() {
        let config = McpGatewayConfig::from_lookup(|key| match key {
            "MDN_AGENTS_MCP_GATEWAY_URL" => Some("http://127.0.0.1:9900".to_string()),
            "MDN_AGENTS_MCP_ALLOWED_SERVERS" => Some("warehouse".to_string()),
            _ => None,
        })
        .expect("mcp config");
        let client = ReservedMcpGatewayClient;

        assert!(client.health_check(&config).await.is_err());
        assert!(
            client
                .call(
                    &config,
                    McpCallRequest {
                        server: "browser".to_string(),
                        tool: "open".to_string(),
                        args: json!({}),
                        ..Default::default()
                    },
                )
                .await
                .is_err()
        );
        assert!(
            client
                .call(
                    &config,
                    McpCallRequest {
                        server: "warehouse".to_string(),
                        tool: "query".to_string(),
                        args: json!({}),
                        ..Default::default()
                    },
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn http_mcp_gateway_client_calls_allowed_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let addr = listener.local_addr().expect("local addr");
        let app = Router::new()
            .route("/healthz", get(mock_mcp_health))
            .route("/v1/call", post(mock_mcp_call))
            .route("/v1/servers/warehouse/tools", get(mock_mcp_tools));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("mock mcp");
        });
        let config = McpGatewayConfig::from_lookup(|key| match key {
            "MDN_AGENTS_MCP_GATEWAY_URL" => Some(format!("http://{addr}/")),
            "MDN_AGENTS_MCP_TIMEOUT_SECONDS" => Some("2".to_string()),
            "MDN_AGENTS_MCP_ALLOWED_SERVERS" => Some("warehouse".to_string()),
            _ => None,
        })
        .expect("mcp config");
        let client = HttpMcpGatewayClient::new().expect("client");

        client.health_check(&config).await.expect("health");
        let response = client
            .call(
                &config,
                McpCallRequest {
                    server: "warehouse".to_string(),
                    tool: "query".to_string(),
                    args: json!({"sql": "select 1"}),
                    ..Default::default()
                },
            )
            .await
            .expect("mcp call");

        assert_eq!(response.result["status"], "called");
        assert_eq!(response.result["server"], "warehouse");
        assert_eq!(response.result["args"]["sql"], "select 1");
        let tools = client
            .discover_tools(&config, "warehouse")
            .await
            .expect("discover tools");
        assert_eq!(
            tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            vec!["query", "describe"]
        );
        server.abort();
    }

    #[tokio::test]
    async fn http_mcp_gateway_client_rejects_disallowed_server_before_http() {
        let config = McpGatewayConfig::from_lookup(|key| match key {
            "MDN_AGENTS_MCP_GATEWAY_URL" => Some("http://127.0.0.1:1".to_string()),
            "MDN_AGENTS_MCP_ALLOWED_SERVERS" => Some("warehouse".to_string()),
            _ => None,
        })
        .expect("mcp config");
        let client = HttpMcpGatewayClient::new().expect("client");

        assert!(
            client
                .call(
                    &config,
                    McpCallRequest {
                        server: "browser".to_string(),
                        tool: "open".to_string(),
                        args: json!({}),
                        ..Default::default()
                    },
                )
                .await
                .is_err()
        );
    }

    #[test]
    fn organization_pinned_builtin_reads_require_both_pins_and_never_enable_writes() {
        let mut cfg = super::StreamableHttpMcpServerConfig {
            endpoint: "http://127.0.0.1:4781/mcp".to_string(),
            health_url: None,
            auth_secret_ref: None,
            on_behalf_of: None,
            timeout_seconds: 15,
            discovery_mode: super::McpDiscoveryMode::All,
            pinned_ontology: None,
            pinned_organization_id: Some("acme".to_string()),
            circuit_breaker: None,
        };
        for tool in ["query_ontology", "evaluate_ontology"] {
            assert!(super::apply_streamable_http_scope_pinning(&cfg, tool, &json!({})).is_err());
        }
        cfg.pinned_ontology = Some("Accounts".to_string());
        for tool in [
            "apply_ontology_action",
            "execute_ontology",
            "query_ontology_sql",
            "unknown",
        ] {
            assert!(
                super::apply_streamable_http_scope_pinning(&cfg, tool, &json!({})).is_err(),
                "{tool}"
            );
        }
    }

    #[test]
    fn query_ontology_sql_supports_wire_level_pinned_ontology_enforcement() {
        let cfg = super::StreamableHttpMcpServerConfig {
            endpoint: "http://127.0.0.1:4781/mcp".to_string(),
            health_url: None,
            auth_secret_ref: None,
            on_behalf_of: None,
            timeout_seconds: 15,
            discovery_mode: super::McpDiscoveryMode::All,
            pinned_ontology: Some("MondayV3".to_string()),
            pinned_organization_id: None,
            circuit_breaker: None,
        };
        let injected = super::apply_streamable_http_scope_pinning(
            &cfg,
            "query_ontology_sql",
            &json!({ "query": "SELECT count(*) FROM \"TradingMandate\"" }),
        )
        .expect("query_ontology_sql must inherit pinned_ontology");
        assert_eq!(injected["ontology"], "MondayV3");

        let matching = super::apply_streamable_http_scope_pinning(
            &cfg,
            "query_ontology_sql",
            &json!({ "ontology": "MondayV3", "query": "SELECT 1" }),
        )
        .expect("matching ontology must be allowed");
        assert_eq!(matching["ontology"], "MondayV3");

        assert!(
            super::apply_streamable_http_scope_pinning(
                &cfg,
                "query_ontology_sql",
                &json!({ "ontology": "OtherOntology", "query": "SELECT 1" }),
            )
            .is_err(),
            "mismatched ontology must be rejected"
        );
    }
}
