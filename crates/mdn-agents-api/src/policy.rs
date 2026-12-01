use std::collections::HashMap;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlparser::ast::{Query, SetExpr, Statement};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::{AgentVersion, AppError};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct PolicyConfig {
    #[serde(default)]
    blocked_tools: Vec<String>,
    #[serde(default)]
    approval_required: Vec<ApprovalRequiredRule>,
    #[serde(default)]
    allowed_tools: HashMap<String, Vec<String>>,
    #[serde(default)]
    pub(crate) sql_policy: SqlPolicy,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct ApprovalRequiredRule {
    tool: String,
    risk: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct SqlPolicy {
    #[serde(default = "default_sql_max_rows")]
    pub(crate) max_rows: i64,
    #[serde(default)]
    pub(crate) blocked_keywords: Vec<String>,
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
                max_rows: default_sql_max_rows(),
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
        }
    }
}

impl Default for SqlPolicy {
    fn default() -> Self {
        Self {
            max_rows: default_sql_max_rows(),
            blocked_keywords: PolicyConfig::default().sql_policy.blocked_keywords,
        }
    }
}

impl PolicyConfig {
    pub(crate) fn evaluate_tool(&self, name: &str) -> ToolPolicyDecision {
        self.evaluate_tool_with_args(name, &Value::Null)
    }

    pub(crate) fn evaluate_tool_with_args(&self, name: &str, _args: &Value) -> ToolPolicyDecision {
        if self.blocked_tools.iter().any(|tool| tool == name) {
            return ToolPolicyDecision {
                decision: "denied",
                risk_level: tool_risk_level(name).to_string(),
                reason: format!("{name} is blocked by config/policy.stage1.yaml"),
            };
        }

        if let Some(rule) = self.approval_required.iter().find(|rule| rule.tool == name) {
            return ToolPolicyDecision {
                decision: "requires_approval",
                risk_level: rule.risk.clone(),
                reason: format!("{name} requires approval by config/policy.stage1.yaml"),
            };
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

    pub(crate) fn evaluate_tool_for_agent_version_with_args(
        &self,
        name: &str,
        args: &Value,
        agent_version: &AgentVersion,
    ) -> ToolPolicyDecision {
        if self.blocked_tools.iter().any(|tool| tool == name) {
            return ToolPolicyDecision {
                decision: "denied",
                risk_level: tool_risk_level(name).to_string(),
                reason: format!("{name} is blocked by config/policy.stage1.yaml"),
            };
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

        if let Some(decision) = evaluate_agent_version_policy(name, agent_version) {
            if decision.decision == "denied" {
                return decision;
            }
            return decision;
        }

        self.evaluate_tool_with_args(name, args)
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
}

pub(crate) async fn load_policy_config(path: &str) -> Result<PolicyConfig> {
    let content = tokio::fs::read_to_string(path)
        .await
        .with_context(|| format!("failed to read policy config {path}"))?;
    serde_yaml::from_str(&content).with_context(|| format!("failed to parse policy config {path}"))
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

fn evaluate_agent_version_policy(
    name: &str,
    agent_version: &AgentVersion,
) -> Option<ToolPolicyDecision> {
    let policy = &agent_version.approval_policy;
    if json_string_array_contains(policy.get("blocked_tools"), name) {
        return Some(ToolPolicyDecision {
            decision: "denied",
            risk_level: tool_risk_level(name).to_string(),
            reason: format!(
                "{name} is blocked by agent version {} policy",
                agent_version.version
            ),
        });
    }

    if let Some(allowed_tools) = policy.get("allowed_tools")
        && !json_string_array_contains(Some(allowed_tools), name)
    {
        return Some(ToolPolicyDecision {
            decision: "denied",
            risk_level: tool_risk_level(name).to_string(),
            reason: format!(
                "{name} is not allowed by agent version {} policy",
                agent_version.version
            ),
        });
    }

    if let Some(risk) = approval_required_risk(policy.get("approval_required"), name) {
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

fn approval_required_risk(value: Option<&Value>, name: &str) -> Option<String> {
    value.and_then(Value::as_array).and_then(|items| {
        items.iter().find_map(|item| {
            if item.as_str() == Some(name) {
                return Some(tool_risk_level(name).to_string());
            }
            let tool = item.get("tool").and_then(Value::as_str)?;
            if tool == name {
                Some(
                    item.get("risk")
                        .and_then(Value::as_str)
                        .unwrap_or_else(|| tool_risk_level(name))
                        .to_string(),
                )
            } else {
                None
            }
        })
    })
}

fn default_sql_max_rows() -> i64 {
    500
}
