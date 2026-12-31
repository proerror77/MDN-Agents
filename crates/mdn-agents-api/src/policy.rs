use std::collections::HashMap;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlparser::ast::{Query, SetExpr, Statement};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::{AgentVersion, AppError, built_in_tool_names};

pub(crate) const DEFAULT_POLICY_VERSION: u32 = 1;
pub(crate) const DEFAULT_POLICY_MAX_TURNS: i32 = 20;
pub(crate) const DEFAULT_POLICY_MAX_TOOL_CALLS: i32 = 30;
pub(crate) const DEFAULT_POLICY_MAX_RUNTIME_SECONDS: i32 = 600;
pub(crate) const DEFAULT_POLICY_MAX_ROWS_RETURNED: i64 = 500;
pub(crate) const DEFAULT_POLICY_MAX_SHELL_RUNTIME_SECONDS: i32 = 120;
pub(crate) const DEFAULT_POLICY_MAX_CODEX_RUNTIME_SECONDS: i32 = 300;
pub(crate) const DEFAULT_POLICY_MAX_OUTPUT_TOKENS: u32 = 4096;
pub(crate) const HARD_CEILING_MAX_OUTPUT_TOKENS: u32 = 16_384;
pub(crate) const MIN_POLICY_MAX_CONTEXT_BYTES: usize = 4096;
pub(crate) const DEFAULT_POLICY_MAX_CONTEXT_BYTES: usize = 256 * 1024;
pub(crate) const DEFAULT_POLICY_MAX_COST_USD_MICROS: i64 = 5_000_000;
pub(crate) const DEFAULT_POLICY_MAX_TOTAL_TOKENS: i64 = 200_000;
pub(crate) const DEFAULT_POLICY_REPEATED_ERROR_THRESHOLD: usize = 3;
pub(crate) const DEFAULT_POLICY_MAX_RETRY_ATTEMPTS: usize = 5;
pub(crate) const DEFAULT_POLICY_MAX_FAN_OUT_PARALLEL: usize = 16;
pub(crate) const DEFAULT_POLICY_MAX_DELEGATION_DEPTH: usize = 3;
pub(crate) const DEFAULT_SQL_TIMEOUT_SECONDS: i32 = 10;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OagMode {
    #[default]
    Off,
    Audit,
    Strict,
}

impl OagMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Audit => "audit",
            Self::Strict => "strict",
        }
    }

    fn is_off(&self) -> bool {
        *self == Self::Off
    }

    pub(crate) fn parse_env(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "off" | "disabled" | "false" | "0" => Some(Self::Off),
            "audit" | "warn" => Some(Self::Audit),
            "strict" | "enforced" | "true" | "1" => Some(Self::Strict),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExecutionLane {
    #[default]
    Oag,
    CodingSandbox,
}

impl ExecutionLane {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Oag => "oag",
            Self::CodingSandbox => "coding_sandbox",
        }
    }
}

pub(crate) fn default_oag_allowed_builtin_tools() -> Vec<String> {
    vec![
        "mcp.call".to_string(),
        "semantic_object.fetch".to_string(),
        "semantic_object.search".to_string(),
        "semantic_link.expand".to_string(),
        "artifact.create".to_string(),
        "approval.request".to_string(),
        "complete_task".to_string(),
    ]
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct OagPolicy {
    pub(crate) mode: OagMode,
    #[serde(default = "default_oag_allowed_builtin_tools")]
    pub(crate) allowed_builtin_tools: Vec<String>,
    #[serde(default = "default_true")]
    pub(crate) require_foundry_pinned_mcp: bool,
    #[serde(default)]
    pub(crate) require_foundry_agent_core_profile: bool,
    #[serde(default)]
    pub(crate) allow_policy_read_override: bool,
    #[serde(default = "default_true")]
    pub(crate) fail_closed_write_classification: bool,
    #[serde(default = "default_true")]
    pub(crate) allow_coding_sandbox_lane: bool,
    #[serde(default = "default_true")]
    pub(crate) require_task_grant_in_oag: bool,
    /// Checks Foundry results against the clearance of the model before they enter a session.
    /// `effective_oag_policy` never raises it. An older server refuses this field, so clients
    /// that read the policy get it only if it is on.
    #[serde(skip_serializing_if = "OagMode::is_off")]
    pub(crate) model_clearance: OagMode,
}

impl Default for OagPolicy {
    fn default() -> Self {
        Self {
            mode: OagMode::Off,
            allowed_builtin_tools: default_oag_allowed_builtin_tools(),
            require_foundry_pinned_mcp: true,
            require_foundry_agent_core_profile: false,
            allow_policy_read_override: false,
            fail_closed_write_classification: true,
            allow_coding_sandbox_lane: true,
            require_task_grant_in_oag: true,
            model_clearance: OagMode::Off,
        }
    }
}

impl OagPolicy {
    #[cfg(test)]
    pub(crate) fn strict() -> Self {
        Self {
            mode: OagMode::Strict,
            ..Self::default()
        }
    }

    pub(crate) fn allows_builtin_tool(&self, tool_name: &str) -> bool {
        let trimmed = tool_name.trim();
        self.allowed_builtin_tools
            .iter()
            .any(|allowed| allowed.trim() == trimmed)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct PolicyConfig {
    #[serde(default = "default_policy_version")]
    pub(crate) version: u32,
    #[serde(default)]
    pub(crate) defaults: PolicyDefaults,
    #[serde(default)]
    blocked_tools: Vec<String>,
    #[serde(default)]
    approval_required: Vec<ApprovalRequiredRule>,
    #[serde(default)]
    allowed_tools: HashMap<String, Vec<String>>,
    #[serde(default)]
    pub(crate) sql_policy: SqlPolicy,
    #[serde(default)]
    pub(crate) sandbox_policy: SandboxPolicy,
    #[serde(default)]
    pub(crate) oag_policy: OagPolicy,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct PolicyDefaults {
    pub(crate) max_turns: i32,
    pub(crate) max_tool_calls: i32,
    pub(crate) max_runtime_seconds: i32,
    pub(crate) max_rows_returned: i64,
    pub(crate) max_shell_runtime_seconds: i32,
    pub(crate) max_codex_runtime_seconds: i32,
    pub(crate) max_output_tokens: u32,
    pub(crate) max_context_bytes: usize,
    pub(crate) max_cost_usd_micros: i64,
    pub(crate) max_total_tokens: i64,
    pub(crate) repeated_error_threshold: usize,
    pub(crate) max_retry_attempts: usize,
    pub(crate) max_fan_out_parallel: usize,
    pub(crate) max_delegation_depth: usize,
}

impl Default for PolicyDefaults {
    fn default() -> Self {
        Self {
            max_turns: DEFAULT_POLICY_MAX_TURNS,
            max_tool_calls: DEFAULT_POLICY_MAX_TOOL_CALLS,
            max_runtime_seconds: DEFAULT_POLICY_MAX_RUNTIME_SECONDS,
            max_rows_returned: DEFAULT_POLICY_MAX_ROWS_RETURNED,
            max_shell_runtime_seconds: DEFAULT_POLICY_MAX_SHELL_RUNTIME_SECONDS,
            max_codex_runtime_seconds: DEFAULT_POLICY_MAX_CODEX_RUNTIME_SECONDS,
            max_output_tokens: DEFAULT_POLICY_MAX_OUTPUT_TOKENS,
            max_context_bytes: DEFAULT_POLICY_MAX_CONTEXT_BYTES,
            max_cost_usd_micros: DEFAULT_POLICY_MAX_COST_USD_MICROS,
            max_total_tokens: DEFAULT_POLICY_MAX_TOTAL_TOKENS,
            repeated_error_threshold: DEFAULT_POLICY_REPEATED_ERROR_THRESHOLD,
            max_retry_attempts: DEFAULT_POLICY_MAX_RETRY_ATTEMPTS,
            max_fan_out_parallel: DEFAULT_POLICY_MAX_FAN_OUT_PARALLEL,
            max_delegation_depth: DEFAULT_POLICY_MAX_DELEGATION_DEPTH,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ApprovalRequiredRule {
    tool: String,
    risk: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct SqlPolicy {
    #[serde(default = "default_sql_mode")]
    pub(crate) default_mode: String,
    #[serde(default = "default_sql_max_rows")]
    pub(crate) max_rows: i64,
    #[serde(default = "default_sql_timeout_seconds")]
    pub(crate) timeout_seconds: i32,
    #[serde(default)]
    pub(crate) allowed_schemas: Vec<String>,
    #[serde(default)]
    pub(crate) blocked_keywords: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct SandboxPolicy {
    #[serde(default = "default_sandbox_mode")]
    pub(crate) default_mode: String,
    #[serde(default = "default_sandbox_network")]
    pub(crate) network: String,
    #[serde(default)]
    pub(crate) allow_host_mounts: bool,
    #[serde(default)]
    pub(crate) allow_secret_mounts: bool,
}

impl Default for SandboxPolicy {
    fn default() -> Self {
        Self {
            default_mode: default_sandbox_mode(),
            network: default_sandbox_network(),
            allow_host_mounts: false,
            allow_secret_mounts: false,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ToolPolicyDecision {
    pub(crate) decision: &'static str,
    pub(crate) risk_level: String,
    pub(crate) reason: String,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct PolicyTighteningSummary {
    pub(crate) applied_approval_tools: Vec<String>,
    pub(crate) applied_blocked_tools: Vec<String>,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            version: default_policy_version(),
            defaults: PolicyDefaults::default(),
            blocked_tools: vec![
                "secret.read".to_string(),
                "production_db.write".to_string(),
                "system.network.unrestricted".to_string(),
                "shell.exec.unrestricted".to_string(),
            ],
            approval_required: vec![
                ApprovalRequiredRule {
                    tool: "shell.exec".to_string(),
                    risk: "high".to_string(),
                },
                ApprovalRequiredRule {
                    tool: "codex.exec".to_string(),
                    risk: "high".to_string(),
                },
                ApprovalRequiredRule {
                    tool: "agent_cli.exec".to_string(),
                    risk: "high".to_string(),
                },
                ApprovalRequiredRule {
                    tool: "file.write".to_string(),
                    risk: "medium".to_string(),
                },
                ApprovalRequiredRule {
                    tool: "http.request".to_string(),
                    risk: "high".to_string(),
                },
            ],
            allowed_tools: HashMap::from([(
                "generic-orchestrator-agent".to_string(),
                vec![
                    "file.read".to_string(),
                    "file.write".to_string(),
                    "sql.get_schema".to_string(),
                    "sql.query".to_string(),
                    "shell.exec".to_string(),
                    "codex.exec".to_string(),
                    "agent_cli.exec".to_string(),
                    "approval.request".to_string(),
                    "artifact.create".to_string(),
                    "mcp.call".to_string(),
                    "native.connector.call".to_string(),
                    "semantic_object.fetch".to_string(),
                    "semantic_object.search".to_string(),
                    "semantic_link.expand".to_string(),
                ],
            )]),
            sql_policy: SqlPolicy {
                default_mode: default_sql_mode(),
                max_rows: default_sql_max_rows(),
                timeout_seconds: default_sql_timeout_seconds(),
                allowed_schemas: vec!["generic_demo".to_string()],
                blocked_keywords: vec![
                    "INSERT".to_string(),
                    "UPDATE".to_string(),
                    "DELETE".to_string(),
                    "DROP".to_string(),
                    "ALTER".to_string(),
                    "CREATE".to_string(),
                    "TRUNCATE".to_string(),
                    "GRANT".to_string(),
                    "REVOKE".to_string(),
                    "COPY".to_string(),
                    "CALL".to_string(),
                    "DO".to_string(),
                ],
            },
            sandbox_policy: SandboxPolicy::default(),
            oag_policy: OagPolicy::default(),
        }
    }
}

impl Default for SqlPolicy {
    fn default() -> Self {
        Self {
            default_mode: default_sql_mode(),
            max_rows: default_sql_max_rows(),
            timeout_seconds: default_sql_timeout_seconds(),
            allowed_schemas: vec!["generic_demo".to_string()],
            blocked_keywords: PolicyConfig::default().sql_policy.blocked_keywords,
        }
    }
}

impl PolicyConfig {
    pub(crate) fn effective_oag_policy(&self) -> OagPolicy {
        let mut effective = self.oag_policy.clone();
        if let Ok(raw) = std::env::var("MDN_AGENTS_OAG_MODE")
            && let Some(parsed) = OagMode::parse_env(&raw)
        {
            effective.mode = parsed;
        }
        // Fail closed in production deployments even if a legacy persisted policy revision
        // omitted `oag_policy`.
        if effective.mode == OagMode::Off
            && crate::store_entities::agent_release_enforcement_required()
        {
            effective.mode = OagMode::Strict;
        }
        effective
    }

    pub(crate) fn evaluate_tool(&self, name: &str) -> ToolPolicyDecision {
        self.evaluate_tool_with_args(name, &Value::Null)
    }

    fn tenant_block(&self, name: &str, risk_level: &str) -> Option<ToolPolicyDecision> {
        self.blocked_tools
            .iter()
            .any(|tool| tool == name)
            .then(|| ToolPolicyDecision {
                decision: "denied",
                risk_level: risk_level.to_string(),
                reason: format!("{name} is blocked by config/policy.stage1.yaml"),
            })
    }

    fn tenant_approval_rule(&self, name: &str) -> Option<ToolPolicyDecision> {
        self.approval_required
            .iter()
            .find(|rule| rule.tool == name)
            .map(|rule| ToolPolicyDecision {
                decision: "requires_approval",
                risk_level: rule.risk.clone(),
                reason: format!("{name} requires approval by config/policy.stage1.yaml"),
            })
    }

    pub(crate) fn evaluate_tool_with_args(&self, name: &str, _args: &Value) -> ToolPolicyDecision {
        if let Some(decision) = self
            .tenant_block(name, tool_risk_level(name))
            .or_else(|| self.tenant_approval_rule(name))
        {
            return decision;
        }

        if self
            .allowed_tools
            .values()
            .any(|tools| tools.iter().any(|tool| tool == name))
        {
            return ToolPolicyDecision {
                decision: "allowed",
                risk_level: tool_risk_level(name).to_string(),
                reason: format!("{name} is allowed by config/policy.stage1.yaml"),
            };
        }

        ToolPolicyDecision {
            decision: "denied",
            risk_level: "unknown".to_string(),
            reason: format!("{name} is not allowed by config/policy.stage1.yaml"),
        }
    }

    pub(crate) fn evaluate_tool_for_agent_version(
        &self,
        name: &str,
        agent_version: &AgentVersion,
    ) -> ToolPolicyDecision {
        self.evaluate_tool_for_agent_version_with_args(name, &Value::Null, agent_version)
    }

    /// The decision for one tool call. `mcp.call` runs an MCP tool, so the rules for that MCP tool
    /// apply too. The more specific rule decides, except that a denied `mcp.call` stays denied.
    pub(crate) fn evaluate_tool_for_agent_version_with_args(
        &self,
        name: &str,
        args: &Value,
        agent_version: &AgentVersion,
    ) -> ToolPolicyDecision {
        let decision = self.evaluate_named_tool_for_agent_version(name, args, agent_version);
        if name != "mcp.call" || decision.decision == "denied" {
            return decision;
        }
        args.get("tool")
            .and_then(Value::as_str)
            .and_then(|mcp_tool| self.mcp_tool_rule(mcp_tool, agent_version))
            .unwrap_or(decision)
    }

    fn evaluate_named_tool_for_agent_version(
        &self,
        name: &str,
        args: &Value,
        agent_version: &AgentVersion,
    ) -> ToolPolicyDecision {
        if let Some(blocked) = self.tenant_block(name, tool_risk_level(name)) {
            return blocked;
        }

        if !agent_version_tool_enabled(agent_version, name) {
            return ToolPolicyDecision {
                decision: "denied",
                risk_level: tool_risk_level(name).to_string(),
                reason: format!(
                    "{name} is not enabled for agent version {}",
                    agent_version.version
                ),
            };
        }

        evaluate_agent_version_policy(name, agent_version)
            .unwrap_or_else(|| self.evaluate_tool_with_args(name, args))
    }

    /// The rule for an MCP tool, if the tenant or the agent version has one.
    fn mcp_tool_rule(
        &self,
        mcp_tool: &str,
        agent_version: &AgentVersion,
    ) -> Option<ToolPolicyDecision> {
        let risk_level = tool_risk_level("mcp.call");
        // A list of built-in names does not say which MCP tools the agent can call.
        let allowlist_names_mcp_tools = agent_version
            .approval_policy
            .get("allowed_tools")
            .and_then(Value::as_array)
            .is_some_and(|names| {
                let built_in = built_in_tool_names();
                names
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|name| !built_in.contains(name))
            });
        self.tenant_block(mcp_tool, risk_level)
            .or_else(|| {
                agent_version_rule(
                    mcp_tool,
                    risk_level,
                    allowlist_names_mcp_tools,
                    agent_version,
                )
            })
            .or_else(|| self.tenant_approval_rule(mcp_tool))
    }

    /// Returns a strictly tighter copy of `self`:
    /// - `forbidden_tools` are added to `blocked_tools` and stripped from `approval_required` and
    ///   `allowed_tools`.
    /// - `approval_tools` are added to `approval_required` only when currently allowed (present in
    ///   `allowed_tools` and neither blocked nor already approval-gated), so default-denied or
    ///   blocked tools are never weakened into `requires_approval`.
    pub(crate) fn tighten_for_evolve(
        &self,
        approval_tools: &[String],
        forbidden_tools: &[String],
    ) -> (Self, PolicyTighteningSummary) {
        let mut next = self.clone();
        let mut summary = PolicyTighteningSummary::default();

        for raw in forbidden_tools {
            let tool = raw.trim();
            if tool.is_empty() {
                continue;
            }
            let was_blocked = next.blocked_tools.iter().any(|existing| existing == tool);
            let removed_from_approval = next.approval_required.iter().any(|rule| rule.tool == tool);
            let removed_from_allowed = next
                .allowed_tools
                .values()
                .any(|tools| tools.iter().any(|existing| existing == tool));
            if !was_blocked {
                next.blocked_tools.push(tool.to_string());
            }
            next.approval_required.retain(|rule| rule.tool != tool);
            for tools in next.allowed_tools.values_mut() {
                tools.retain(|existing| existing != tool);
            }
            next.oag_policy
                .allowed_builtin_tools
                .retain(|existing| existing != tool);
            if !was_blocked || removed_from_approval || removed_from_allowed {
                summary.applied_blocked_tools.push(tool.to_string());
            }
        }

        for raw in approval_tools {
            let tool = raw.trim();
            if tool.is_empty() {
                continue;
            }
            if next.blocked_tools.iter().any(|existing| existing == tool) {
                continue;
            }
            if next.approval_required.iter().any(|rule| rule.tool == tool) {
                continue;
            }
            let currently_allowed = next
                .allowed_tools
                .values()
                .any(|tools| tools.iter().any(|existing| existing == tool));
            if !currently_allowed {
                continue;
            }
            let risk = match tool_risk_level(tool) {
                "medium" => "medium",
                _ => "high",
            };
            next.approval_required.push(ApprovalRequiredRule {
                tool: tool.to_string(),
                risk: risk.to_string(),
            });
            summary.applied_approval_tools.push(tool.to_string());
        }

        (next, summary)
    }
    pub(crate) fn validate(&self) -> Result<(), String> {
        let d = &self.defaults;
        if d.max_turns <= 0 {
            return Err("policy defaults.max_turns must be positive".to_string());
        }
        if d.max_tool_calls <= 0 {
            return Err("policy defaults.max_tool_calls must be positive".to_string());
        }
        if d.max_runtime_seconds <= 0 {
            return Err("policy defaults.max_runtime_seconds must be positive".to_string());
        }
        if d.max_rows_returned <= 0 {
            return Err("policy defaults.max_rows_returned must be positive".to_string());
        }
        if d.max_shell_runtime_seconds <= 0 {
            return Err("policy defaults.max_shell_runtime_seconds must be positive".to_string());
        }
        if d.max_codex_runtime_seconds <= 0 {
            return Err("policy defaults.max_codex_runtime_seconds must be positive".to_string());
        }
        if d.max_output_tokens == 0 || d.max_output_tokens > HARD_CEILING_MAX_OUTPUT_TOKENS {
            return Err(format!(
                "policy defaults.max_output_tokens must be between 1 and {HARD_CEILING_MAX_OUTPUT_TOKENS}"
            ));
        }
        if d.max_context_bytes < MIN_POLICY_MAX_CONTEXT_BYTES {
            return Err(format!(
                "policy defaults.max_context_bytes must be at least {MIN_POLICY_MAX_CONTEXT_BYTES}"
            ));
        }
        if d.max_cost_usd_micros <= 0 {
            return Err("policy defaults.max_cost_usd_micros must be positive".to_string());
        }
        if d.max_total_tokens <= 0 {
            return Err("policy defaults.max_total_tokens must be positive".to_string());
        }
        if d.repeated_error_threshold == 0 {
            return Err("policy defaults.repeated_error_threshold must be positive".to_string());
        }
        if d.max_retry_attempts == 0 || d.max_retry_attempts > DEFAULT_POLICY_MAX_RETRY_ATTEMPTS {
            return Err(format!(
                "policy defaults.max_retry_attempts must be between 1 and {DEFAULT_POLICY_MAX_RETRY_ATTEMPTS}"
            ));
        }
        if d.max_fan_out_parallel == 0
            || d.max_fan_out_parallel > DEFAULT_POLICY_MAX_FAN_OUT_PARALLEL
        {
            return Err(format!(
                "policy defaults.max_fan_out_parallel must be between 1 and {DEFAULT_POLICY_MAX_FAN_OUT_PARALLEL}"
            ));
        }
        if d.max_delegation_depth == 0
            || d.max_delegation_depth > DEFAULT_POLICY_MAX_DELEGATION_DEPTH
        {
            return Err(format!(
                "policy defaults.max_delegation_depth must be between 1 and {DEFAULT_POLICY_MAX_DELEGATION_DEPTH}"
            ));
        }
        if self.sql_policy.max_rows <= 0 {
            return Err("policy sql_policy.max_rows must be positive".to_string());
        }
        if self.sql_policy.timeout_seconds <= 0 {
            return Err("policy sql_policy.timeout_seconds must be positive".to_string());
        }
        for tool in &self.oag_policy.allowed_builtin_tools {
            let trimmed = tool.trim();
            if trimmed.is_empty() {
                return Err(
                    "policy oag_policy.allowed_builtin_tools cannot contain empty entries"
                        .to_string(),
                );
            }
            if self.blocked_tools.iter().any(|blocked| blocked == trimmed) {
                return Err(format!(
                    "policy oag_policy.allowed_builtin_tools cannot include blocked tool '{trimmed}'"
                ));
            }
        }
        Ok(())
    }
}

pub(crate) async fn load_policy_config(path: &str) -> Result<PolicyConfig> {
    let content = tokio::fs::read_to_string(path)
        .await
        .with_context(|| format!("failed to read policy config {path}"))?;
    let parsed: PolicyConfig = serde_yaml::from_str(&content)
        .with_context(|| format!("failed to parse policy config {path}"))?;
    parsed
        .validate()
        .map_err(|reason| anyhow::anyhow!("invalid policy config {path}: {reason}"))?;
    Ok(parsed)
}

pub(crate) fn ensure_read_only_sql_with_policy(
    sql: &str,
    policy: &SqlPolicy,
) -> Result<(), AppError> {
    let dialect = PostgreSqlDialect {};
    let statements = Parser::parse_sql(&dialect, sql)
        .map_err(|_| AppError::bad_request("sql.query requires parseable read-only SQL"))?;
    if statements.len() != 1 {
        return Err(AppError::bad_request("only one SQL statement is allowed"));
    }
    ensure_statement_is_read_only(&statements[0])?;

    let blocked_keywords = policy
        .blocked_keywords
        .iter()
        .map(|keyword| keyword.to_ascii_uppercase())
        .collect::<Vec<_>>();
    let mut tokenizer = Tokenizer::new(&dialect, sql);
    let tokens = tokenizer
        .tokenize()
        .map_err(|_| AppError::bad_request("sql.query requires parseable read-only SQL"))?;
    if tokens.iter().any(|token| match token {
        Token::Word(word) if word.quote_style.is_none() => blocked_keywords
            .iter()
            .any(|keyword| word.value.eq_ignore_ascii_case(keyword)),
        _ => false,
    }) {
        return Err(AppError::bad_request(
            "sql.query only accepts read-only SQL",
        ));
    }
    Ok(())
}

fn ensure_statement_is_read_only(statement: &Statement) -> Result<(), AppError> {
    match statement {
        Statement::Query(query) => ensure_query_is_read_only(query),
        Statement::Explain {
            analyze, statement, ..
        } => {
            if *analyze {
                return Err(AppError::bad_request(
                    "sql.query does not allow EXPLAIN ANALYZE",
                ));
            }
            ensure_statement_is_read_only(statement)
        }
        _ => Err(AppError::bad_request(
            "sql.query only accepts read-only SELECT, WITH, VALUES, TABLE, or non-ANALYZE EXPLAIN",
        )),
    }
}

fn ensure_query_is_read_only(query: &Query) -> Result<(), AppError> {
    if !query.locks.is_empty() {
        return Err(AppError::bad_request(
            "sql.query does not allow row-locking clauses",
        ));
    }
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            ensure_query_is_read_only(&cte.query)?;
        }
    }
    ensure_set_expr_is_read_only(&query.body)
}

fn ensure_set_expr_is_read_only(set_expr: &SetExpr) -> Result<(), AppError> {
    match set_expr {
        SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Table(_) => Ok(()),
        SetExpr::Query(query) => ensure_query_is_read_only(query),
        SetExpr::SetOperation { left, right, .. } => {
            ensure_set_expr_is_read_only(left)?;
            ensure_set_expr_is_read_only(right)
        }
        SetExpr::Insert(_) | SetExpr::Update(_) => Err(AppError::bad_request(
            "sql.query only accepts read-only query expressions",
        )),
    }
}

#[cfg(test)]
pub(crate) fn ensure_read_only_sql(sql: &str) -> Result<(), AppError> {
    ensure_read_only_sql_with_policy(sql, &PolicyConfig::default().sql_policy)
}

/// `critical` needs at least the controls of `high`.
pub(crate) fn is_high_risk(risk_level: &str) -> bool {
    matches!(risk_level, "high" | "critical")
}

fn tool_risk_level(name: &str) -> &'static str {
    match name {
        "file.read"
        | "sql.get_schema"
        | "approval.request"
        | "artifact.create"
        | "semantic_object.fetch"
        | "semantic_object.search"
        | "semantic_link.expand" => "low",
        "file.write" | "sql.query" => "medium",
        "shell.exec"
        | "codex.exec"
        | "agent_cli.exec"
        | "http.request"
        | "mcp.call"
        | "native.connector.call" => "high",
        _ => "unknown",
    }
}

pub(crate) fn agent_version_tool_enabled(agent_version: &AgentVersion, name: &str) -> bool {
    agent_version.tool_names.iter().any(|tool| tool == name)
        || agent_version.tools.iter().any(|tool| tool == name)
}

pub(crate) fn evaluate_agent_version_policy(
    name: &str,
    agent_version: &AgentVersion,
) -> Option<ToolPolicyDecision> {
    agent_version_rule(name, tool_risk_level(name), true, agent_version)
}

fn agent_version_rule(
    name: &str,
    default_risk_level: &str,
    allowlist_applies: bool,
    agent_version: &AgentVersion,
) -> Option<ToolPolicyDecision> {
    let policy = &agent_version.approval_policy;
    if json_string_array_contains(policy.get("blocked_tools"), name) {
        return Some(ToolPolicyDecision {
            decision: "denied",
            risk_level: default_risk_level.to_string(),
            reason: format!(
                "{name} is blocked by agent version {} policy",
                agent_version.version
            ),
        });
    }

    if allowlist_applies
        && let Some(allowed_tools) = policy.get("allowed_tools")
        && !json_string_array_contains(Some(allowed_tools), name)
    {
        return Some(ToolPolicyDecision {
            decision: "denied",
            risk_level: default_risk_level.to_string(),
            reason: format!(
                "{name} is not allowed by agent version {} policy",
                agent_version.version
            ),
        });
    }

    if let Some(risk) =
        approval_required_risk(policy.get("approval_required"), name, default_risk_level)
    {
        return Some(ToolPolicyDecision {
            decision: "requires_approval",
            risk_level: risk,
            reason: format!(
                "{name} requires approval by agent version {} policy",
                agent_version.version
            ),
        });
    }

    None
}

fn json_string_array_contains(value: Option<&Value>, needle: &str) -> bool {
    value
        .and_then(Value::as_array)
        .is_some_and(|items| items.iter().any(|item| item.as_str() == Some(needle)))
}

fn approval_required_risk(
    value: Option<&Value>,
    name: &str,
    default_risk_level: &str,
) -> Option<String> {
    value.and_then(Value::as_array).and_then(|items| {
        items.iter().find_map(|item| {
            if item.as_str() == Some(name) {
                return Some(default_risk_level.to_string());
            }
            let tool = item.get("tool").and_then(Value::as_str)?;
            if tool == name {
                Some(
                    item.get("risk")
                        .and_then(Value::as_str)
                        .unwrap_or(default_risk_level)
                        .to_string(),
                )
            } else {
                None
            }
        })
    })
}

fn default_policy_version() -> u32 {
    DEFAULT_POLICY_VERSION
}

fn default_sql_mode() -> String {
    "read_only".to_string()
}

fn default_sql_max_rows() -> i64 {
    500
}

fn default_sql_timeout_seconds() -> i32 {
    DEFAULT_SQL_TIMEOUT_SECONDS
}

fn default_sandbox_mode() -> String {
    "workspace_write".to_string()
}

fn default_sandbox_network() -> String {
    "disabled".to_string()
}
