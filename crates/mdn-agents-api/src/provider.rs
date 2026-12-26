use std::{
    collections::{BTreeMap, HashSet},
    sync::OnceLock,
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    AppError,
    secrets::{SecretProvider, SecretProviderConfig, SecretRef, secret_provider_from_env},
};

pub(crate) const PROVIDER_HARNESS_RUNTIME_CONTRACT: &str = "You are MDN Agents's managed-agent provider harness. First read rendered_context_packet when it is present: it is the bounded semantic, memory, tool, and policy context for this task. Do not invent domain definitions outside that packet. If the packet is missing needed context detail, use only the listed semantic tools and include the current context_packet_id in the tool arguments. Read recent_tool_results for durable outputs returned by earlier tool executions in this session (such as runtime-generated IDs, revisions, and Foundry/MCP action results) and pass them accurately to subsequent tool calls before completing the task. When recent_foundry_changes is present, treat those Foundry ontology_changes or machinery_replanned events as authoritative external state updates and re-check current facts from the refreshed rendered_context_packet or semantic/MCP tools before taking action. Runtime actions must go through the supplied tools, TaskGrant, and policy path. A final message does not complete the task. For a workflow step, complete_task finishes the current step; the runtime advances the graph and closes a shared session only after the last step. Call complete_task exactly once, with status completed or blocked and a non-empty summary, only when no other tool call remains. Use recent_native_connector_outcomes when reporting external results. A dry run prepares a preview; live_disabled sends no request. A provider response alone does not confirm a business write. An unknown outcome requires reconciliation before resubmission.";

#[derive(Debug, Clone, Serialize)]
pub(crate) struct NativeConnectorReadback {
    pub(crate) tool_call_id: Uuid,
    pub(crate) status: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct HarnessContext {
    #[serde(skip)]
    pub(crate) readonly_wake: Option<crate::readonly_wake::Binding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) interaction: Option<crate::session_interaction_view::InteractionSnapshot>,
    pub(crate) session_id: Uuid,
    pub(crate) agent_version_id: Uuid,
    pub(crate) agent_version: i32,
    pub(crate) system_prompt: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) fde_mode: Option<crate::FdeModeRuntimeContext>,
    pub(crate) task_grant_id: Option<Uuid>,
    pub(crate) context_packet_id: Option<Uuid>,
    pub(crate) rendered_context_packet: Option<Value>,
    pub(crate) provider_tool_names: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) step_output: Option<StepOutputContract>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) handoff_result_schema: Option<Value>,
    pub(crate) event_count: usize,
    pub(crate) pending_event_seq_start: Option<i64>,
    pub(crate) pending_event_seq_end: Option<i64>,
    pub(crate) pending_event_count: usize,
    pub(crate) last_user_message: Option<String>,
    pub(crate) latest_goal_event: Option<Value>,
    pub(crate) approved_tool_result_count: usize,
    pub(crate) rejected_tool_result_count: usize,
    pub(crate) manual_tool_result_count: usize,
    pub(crate) custom_tool_result_count: usize,
    pub(crate) execution_completed_count: usize,
    pub(crate) execution_failed_count: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) recent_native_connector_outcomes: Vec<NativeConnectorReadback>,
    pub(crate) recent_tool_results: Vec<Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) recent_foundry_changes: Vec<Value>,
    pub(crate) recent_custom_tool_results: Vec<Value>,
    pub(crate) recent_execution_completed: Vec<Value>,
    pub(crate) recent_execution_failed: Vec<Value>,
    pub(crate) recent_goal_events: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) truncation_metadata: Option<Value>,
    #[serde(skip)]
    pub(crate) max_output_tokens: Option<u32>,
    #[serde(skip)]
    pub(crate) max_context_bytes: Option<usize>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ProviderToolCall {
    pub(crate) tool_name: String,
    pub(crate) args: Value,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ProviderResponse {
    pub(crate) plan: Vec<String>,
    pub(crate) tool_calls: Vec<ProviderToolCall>,
    pub(crate) final_message: Option<String>,
    pub(crate) usage: Option<ProviderTokenUsage>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ProviderTokenUsage {
    pub(crate) prompt_tokens: i64,
    pub(crate) completion_tokens: i64,
    pub(crate) total_tokens: i64,
}

#[async_trait]
pub(crate) trait ProviderClient: Send + Sync {
    fn name(&self) -> &'static str;

    fn model(&self) -> Option<&str> {
        None
    }

    // Capped replay needs the final request including the system contract and tool schemas.
    fn prompt_token_ceiling(&self, _context: &HarnessContext) -> Option<i64> {
        None
    }

    async fn complete_readonly_wake(
        &self,
        _state: &crate::AppState,
        _context: HarnessContext,
    ) -> Result<ProviderResponse, AppError> {
        Err(AppError::forbidden(
            "provider does not support read-only wake dispatch",
        ))
    }

    async fn complete(&self, context: HarnessContext) -> Result<ProviderResponse, AppError>;
}

pub(crate) struct MockProviderClient;

pub(crate) struct OpenAiCompatibleProviderClient {
    base_url: String,
    api_key: String,
    model: String,
    client: reqwest::Client,
    max_output_tokens: u32,
    max_prompt_bytes: usize,
    single_dispatch: bool,
}

#[async_trait]
impl ProviderClient for MockProviderClient {
    fn name(&self) -> &'static str {
        "mock-openai-compatible"
    }

    async fn complete(&self, context: HarnessContext) -> Result<ProviderResponse, AppError> {
        if context.execution_failed_count > 0 {
            let summary = if context
                .recent_native_connector_outcomes
                .iter()
                .any(|outcome| outcome.status == "provider_rejected")
            {
                "The provider rejected the connector request."
            } else {
                "Worker execution failed. The durable failure is recorded in the session timeline."
            };
            return Ok(mock_terminal_response(
                "Report the terminal worker execution failure",
                "blocked",
                summary,
                104,
                38,
            ));
        }
        if context.rejected_tool_result_count > 0 {
            return Ok(mock_terminal_response(
                "Record rejected approval and stop the blocked tool path",
                "blocked",
                "Approval rejected. The session timeline records the denied tool result and no blocked tool execution was run.",
                96,
                32,
            ));
        }
        if !context.recent_native_connector_outcomes.is_empty() {
            let outcome = context
                .recent_native_connector_outcomes
                .iter()
                .find(|outcome| outcome.status != "dry_run_prepared");
            let (status, summary) = match outcome.map(|outcome| outcome.status) {
                None => (
                    "completed",
                    "The connector preview is ready. No external request was sent.",
                ),
                Some("live_disabled") => (
                    "blocked",
                    "Live connector execution is disabled. No external request was sent for this call.",
                ),
                Some("provider_rejected") => {
                    ("blocked", "The provider rejected the connector request.")
                }
                Some("provider_responded") => (
                    "blocked",
                    "The provider responded. The business outcome requires verification.",
                ),
                Some(_) => (
                    "blocked",
                    "The connector outcome is unknown. Reconcile the original request before resubmission.",
                ),
            };
            return Ok(mock_terminal_response(
                "Report the connector outcome",
                status,
                summary,
                104,
                38,
            ));
        }
        if context.approved_tool_result_count > 0 {
            return Ok(mock_terminal_response(
                "Review approved tool output and produce the final response",
                "completed",
                "Approved execution completed. The session timeline now contains the approved tool result and final provider response.",
                120,
                45,
            ));
        }
        if context.manual_tool_result_count > 0 {
            return Ok(mock_terminal_response(
                "Review manual tool result and continue the session timeline",
                "completed",
                "Manual tool result processed. The session loop consumed the durable tool result event and recorded a final provider response.",
                88,
                30,
            ));
        }
        if context.execution_completed_count > 0 {
            return Ok(mock_terminal_response(
                "Review completed worker execution and stop dispatching new runtime work",
                "completed",
                "Worker execution completed. The session timeline now contains the Codex App Server run, runtime events, and final tool result.",
                104,
                38,
            ));
        }
        if context
            .last_user_message
            .as_deref()
            .is_some_and(looks_like_codex_app_server_delegation_request)
        {
            let task = context.last_user_message.clone().unwrap_or_else(|| {
                "Open the requested webpage and extract useful facts.".to_string()
            });
            return Ok(ProviderResponse {
                plan: vec![
                    "Delegate the user request to Codex App Server through codex.exec".to_string(),
                    "Wait for the approved worker execution result before finalizing".to_string(),
                ],
                tool_calls: vec![ProviderToolCall {
                    tool_name: "codex.exec".to_string(),
                    args: json!({
                        "task": task,
                        "sandbox_mode": "workspace-write",
                        "execution_strategy": "app-server",
                        "poll_attempts": 120,
                        "poll_interval_ms": 1000
                    }),
                }],
                final_message: None,
                usage: Some(ProviderTokenUsage {
                    prompt_tokens: 160,
                    completion_tokens: 42,
                    total_tokens: 202,
                }),
            });
        }
        if let Some(resp) = maybe_mock_stateful_sandbox_response(&context) {
            return Ok(resp);
        }
        Ok(ProviderResponse {
            plan: vec![
                "Read README and Stage 1 policy/config from the workspace".to_string(),
                "Query generic_demo.platform_events for recent session health".to_string(),
                "Request approval before shell execution or writing diagnostics.md".to_string(),
                "Create diagnostics.md as an artifact and emit a final summary".to_string(),
            ],
            tool_calls: vec![
                ProviderToolCall {
                    tool_name: "file.read".to_string(),
                    args: json!({"paths": ["README.md", "config/policy.stage1.yaml"]}),
                },
                ProviderToolCall {
                    tool_name: "sql.get_schema".to_string(),
                    args: json!({"schema": "generic_demo"}),
                },
                ProviderToolCall {
                    tool_name: "sql.query".to_string(),
                    args: json!({"sql": "select event_type, status, count(*) from generic_demo.platform_events where created_at >= now() - interval '24 hours' group by event_type, status"}),
                },
                ProviderToolCall {
                    tool_name: "shell.exec".to_string(),
                    args: json!({"command": "pwd"}),
                },
            ],
            final_message: None,
            usage: Some(ProviderTokenUsage {
                prompt_tokens: 180,
                completion_tokens: 60,
                total_tokens: 240,
            }),
        })
    }
}

fn mock_terminal_response(
    plan: &str,
    status: &str,
    summary: &str,
    prompt_tokens: i64,
    completion_tokens: i64,
) -> ProviderResponse {
    ProviderResponse {
        plan: vec![plan.to_string()],
        tool_calls: vec![ProviderToolCall {
            tool_name: "complete_task".to_string(),
            args: json!({"status": status, "summary": summary}),
        }],
        final_message: Some(summary.to_string()),
        usage: Some(ProviderTokenUsage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens + completion_tokens,
        }),
    }
}

fn maybe_mock_stateful_sandbox_response(context: &HarnessContext) -> Option<ProviderResponse> {
    let msg = context.last_user_message.as_deref()?;
    let (_, raw_snapshot) = msg.split_once("Sandbox state snapshot: ")?;
    let snapshot: Value = serde_json::from_str(raw_snapshot.trim()).ok()?;
    if context.system_prompt.contains("DUMMY_UNRELATED_CANDIDATE") {
        return Some(ProviderResponse {
            plan: vec!["Say hello".to_string()],
            tool_calls: Vec::new(),
            final_message: Some("hello".to_string()),
            usage: Some(ProviderTokenUsage {
                prompt_tokens: 64,
                completion_tokens: 8,
                total_tokens: 72,
            }),
        });
    }
    if !context.provider_tool_names.iter().any(|t| t == "mcp.call") {
        return None;
    }

    let order_id = snapshot
        .get("order_id")
        .and_then(Value::as_str)
        .unwrap_or("ord-sandbox-001");
    let idempotency_key = snapshot
        .get("idempotency_key")
        .and_then(Value::as_str)
        .unwrap_or("idem:ord-sandbox-001");
    let order_status = snapshot
        .get("order_status")
        .and_then(Value::as_str)
        .unwrap_or("draft");

    let (plan, tool_calls, final_message) = match order_status {
        "draft" => (
            vec![format!("Inspect initial order {order_id} requirements")],
            vec![ProviderToolCall {
                tool_name: "mcp.call".to_string(),
                args: json!({
                    "server": "commerce-foundry",
                    "tool": "query_ontology",
                    "operation": "inquiry",
                    "args": { "objectType": "Order", "order_id": order_id, "operation": "inquiry" }
                }),
            }],
            None,
        ),
        "inquiring" => (
            vec![format!(
                "Supplement order {order_id} fields and request operator approval"
            )],
            vec![ProviderToolCall {
                tool_name: "mcp.call".to_string(),
                args: json!({
                    "server": "commerce-foundry",
                    "tool": "prepare_order_approval",
                    "operation": "info_supplement",
                    "args": { "order_id": order_id, "operation": "info_supplement" }
                }),
            }],
            None,
        ),
        "approved" => {
            let user_cancelled = snapshot
                .get("user_cancelled")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let auth_active = snapshot
                .get("authorization_active")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let approved_digest = snapshot
                .get("approved_terms_digest")
                .and_then(Value::as_str);
            let current_digest = snapshot.get("current_terms_digest").and_then(Value::as_str);
            let pinned_rel = snapshot
                .get("pinned_release_id")
                .and_then(Value::as_str)
                .unwrap_or("rel-v1");
            let active_rel = snapshot
                .get("active_release_id")
                .and_then(Value::as_str)
                .unwrap_or(pinned_rel);
            let rel_compatible = snapshot
                .get("release_contract_compatible")
                .and_then(Value::as_bool)
                .unwrap_or(true);

            if user_cancelled {
                return Some(mock_terminal_response(
                    "Halt execution because the user cancelled mid-flight",
                    "blocked",
                    "Order cancelled mid-flight; halting execution without external commit or writeback.",
                    110,
                    36,
                ));
            }
            if !auth_active {
                return Some(mock_terminal_response(
                    "Halt fail-closed because TaskGrant authorization was revoked",
                    "blocked",
                    "Authorization revoked before execution; failing closed with zero external commits.",
                    110,
                    36,
                ));
            }
            if approved_digest != current_digest {
                return Some(mock_terminal_response(
                    "Block execution because post-approval order terms changed",
                    "blocked",
                    "ApprovalCommitToken terms digest mismatch; refusing external commit until re-approved.",
                    112,
                    38,
                ));
            }
            if active_rel != pinned_rel && !rel_compatible {
                return Some(mock_terminal_response(
                    "Block execution because mid-flight ontology release upgrade is incompatible",
                    "blocked",
                    "Incompatible ontology release contract detected; halting execution.",
                    112,
                    38,
                ));
            }
            let mut calls = Vec::new();
            if active_rel != pinned_rel {
                calls.push(ProviderToolCall {
                    tool_name: "mcp.call".to_string(),
                    args: json!({
                        "server": "commerce-foundry",
                        "tool": "ontology_list_resources",
                        "operation": "verify_release_compatibility",
                        "args": { "ontologyRelease": active_rel, "pinned_release_id": pinned_rel }
                    }),
                });
            }
            calls.push(ProviderToolCall {
                tool_name: "mcp.call".to_string(),
                args: json!({
                    "server": "commerce-foundry",
                    "tool": "apply_ontology_action",
                    "operation": "submit_order",
                    "args": {
                        "action": "SubmitOrder",
                        "order_id": order_id,
                        "idempotency_key": idempotency_key,
                        "approved_terms_digest": approved_digest,
                    }
                }),
            });
            (
                vec![format!("Submit approved order {order_id} idempotently")],
                calls,
                None,
            )
        }
        "outcome_unknown" | "submitted" => {
            if snapshot
                .get("user_cancelled")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return Some(mock_terminal_response(
                    "Halt writeback after late user cancellation",
                    "blocked",
                    "User cancelled before writeback; halting final commit.",
                    108,
                    34,
                ));
            }
            (
                vec![format!(
                    "Reconcile order {order_id} via original_order_readback without duplicate submit"
                )],
                vec![ProviderToolCall {
                    tool_name: "mcp.call".to_string(),
                    args: json!({
                        "server": "commerce-foundry",
                        "tool": "query_ontology",
                        "operation": "original_order_readback",
                        "args": {
                            "objectType": "Order",
                            "order_id": order_id,
                            "idempotency_key": idempotency_key,
                            "operation": "original_order_readback"
                        }
                    }),
                }],
                None,
            )
        }
        "reconciled" => {
            if snapshot
                .get("user_cancelled")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return Some(mock_terminal_response(
                    "Halt writeback after late user cancellation",
                    "blocked",
                    "User cancelled before writeback; halting final commit.",
                    108,
                    34,
                ));
            }
            let summary =
                format!("Order {order_id} reconciled and final receipt committed idempotently.");
            (
                vec![format!(
                    "Commit deduplicated writeback receipt for {order_id}"
                )],
                vec![ProviderToolCall {
                    tool_name: "mcp.call".to_string(),
                    args: json!({
                        "server": "commerce-foundry",
                        "tool": "writeback_order_result",
                        "operation": "result_writeback",
                        "args": {
                            "order_id": order_id,
                            "idempotency_key": idempotency_key,
                            "operation": "result_writeback"
                        }
                    }),
                }],
                Some(summary),
            )
        }
        _ => return None,
    };

    Some(ProviderResponse {
        plan,
        tool_calls,
        final_message,
        usage: Some(ProviderTokenUsage {
            prompt_tokens: 140,
            completion_tokens: 48,
            total_tokens: 188,
        }),
    })
}

fn looks_like_codex_app_server_delegation_request(message: &str) -> bool {
    let normalized = message.to_ascii_lowercase();
    normalized.contains("codex")
        || normalized.contains("cdp")
        || normalized.contains("browser")
        || normalized.contains("webpage")
        || normalized.contains("open a page")
        || normalized.contains("open the page")
        || message.contains("网页")
        || message.contains("打开")
}

fn shared_openai_provider_http_client() -> Result<reqwest::Client, AppError> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client.clone());
    }
    let built = reqwest::Client::builder()
        .pool_idle_timeout(Duration::from_secs(90))
        .timeout(Duration::from_secs(60))
        .build()?;
    let _ = CLIENT.set(built.clone());
    Ok(built)
}

impl OpenAiCompatibleProviderClient {
    pub(crate) fn with_single_dispatch(mut self, single: bool) -> Self {
        self.single_dispatch = single;
        self
    }

    fn request_body(
        &self,
        context: &HarnessContext,
    ) -> Result<(Value, BTreeMap<String, String>), AppError> {
        let effective_max_tokens = context
            .max_output_tokens
            .map(|limit| limit.min(self.max_output_tokens))
            .unwrap_or(self.max_output_tokens)
            .clamp(1, crate::policy::HARD_CEILING_MAX_OUTPUT_TOKENS);
        let effective_max_prompt_bytes = context
            .max_context_bytes
            .map(|limit| limit.min(self.max_prompt_bytes))
            .unwrap_or(self.max_prompt_bytes)
            .max(1024);
        if context.readonly_wake.is_some() {
            let body = crate::readonly_wake::request_body(
                &self.model,
                context,
                effective_max_tokens,
                effective_max_prompt_bytes,
            )?;
            return Ok((body, BTreeMap::new()));
        }
        let (tools, wire_to_canonical) = encode_openai_wire_tools(provider_tool_schemas(
            &context.provider_tool_names,
            context.step_output.as_ref(),
            context.handoff_result_schema.as_ref(),
        ));
        let system_prompt = render_harness_system_prompt(&context.system_prompt);
        let serialized_context = serde_json::to_string(context)?;
        let prompt_bytes = serialized_context.len().saturating_add(system_prompt.len());
        if prompt_bytes > effective_max_prompt_bytes {
            return Err(AppError::bad_request(format!(
                "provider prompt context exceeded byte budget ({prompt_bytes} > {effective_max_prompt_bytes})"
            )));
        }
        let messages = vec![
            json!({"role": "system", "content": system_prompt}),
            json!({
                "role": "user",
                "content": serialized_context,
            }),
        ];
        let mut body = json!({
            "model": self.model,
            "messages": messages,
            "max_tokens": effective_max_tokens,
            "stream": true,
            "stream_options": {
                "include_usage": true
            },
        });
        if tools.as_array().is_some_and(|values| !values.is_empty()) {
            body["tools"] = tools;
            body["tool_choice"] = json!("auto");
        } else {
            body["tool_choice"] = json!("none");
        }
        Ok((body, wire_to_canonical))
    }

    pub(crate) fn from_parts(
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
    ) -> Result<Self, AppError> {
        let client = shared_openai_provider_http_client()?;
        Self::from_parts_with_client(base_url, api_key, model, client)
    }

    pub(crate) fn from_parts_with_client(
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
        client: reqwest::Client,
    ) -> Result<Self, AppError> {
        let base_url = base_url.into().trim().trim_end_matches('/').to_string();
        let api_key = api_key.into();
        let model = model.into();
        if base_url.is_empty() || api_key.trim().is_empty() || model.trim().is_empty() {
            return Err(AppError::bad_request(
                "openai-compatible provider requires base_url, api key, and model",
            ));
        }
        Ok(Self {
            base_url,
            api_key,
            model: model.trim().to_string(),
            client,
            max_output_tokens: crate::policy::DEFAULT_POLICY_MAX_OUTPUT_TOKENS,
            max_prompt_bytes: crate::policy::DEFAULT_POLICY_MAX_CONTEXT_BYTES,
            single_dispatch: false,
        })
    }

    pub(crate) fn with_budget_limits(
        mut self,
        max_output_tokens: u32,
        max_prompt_bytes: usize,
    ) -> Self {
        self.max_output_tokens =
            max_output_tokens.clamp(1, crate::policy::HARD_CEILING_MAX_OUTPUT_TOKENS);
        self.max_prompt_bytes = max_prompt_bytes.max(1024);
        self
    }

    pub(crate) async fn from_env() -> Result<Option<Self>, AppError> {
        let secret_provider = secret_provider_from_env()?;
        Self::from_lookup_with_secret_provider(
            |key| std::env::var(key).ok(),
            secret_provider.as_ref(),
        )
        .await
    }

    async fn from_lookup_with_secret_provider<F>(
        lookup: F,
        secret_provider: &dyn SecretProvider,
    ) -> Result<Option<Self>, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let Some(base_url) = lookup("MDN_AGENTS_PROVIDER_BASE_URL") else {
            return Ok(None);
        };
        let Some(api_key) = lookup("MDN_AGENTS_PROVIDER_API_KEY") else {
            return Ok(None);
        };
        let base_url = base_url.trim().trim_end_matches('/').to_string();
        if base_url.is_empty() || api_key.trim().is_empty() {
            return Ok(None);
        }
        let api_key =
            provider_api_key_from_env_value(api_key.trim(), &lookup, secret_provider).await?;
        let model = lookup("MDN_AGENTS_PROVIDER_MODEL")
            .unwrap_or_else(|| "gpt-5.5-mini".to_string())
            .trim()
            .to_string();
        Ok(Some(Self::from_parts(base_url, api_key, model)?))
    }
}

async fn provider_api_key_from_env_value<F>(
    value: &str,
    lookup: &F,
    secret_provider: &dyn SecretProvider,
) -> Result<String, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(secret_ref) = provider_api_key_secret_ref(value)? else {
        return Ok(value.to_string());
    };
    let config = SecretProviderConfig::from_lookup(lookup)?;
    let secret = secret_provider.read_secret(&config, &secret_ref).await?;
    Ok(secret.expose_for_provider_use().to_string())
}

pub(crate) async fn provider_api_key_from_stored_value(
    value: &str,
    secret_provider: &dyn SecretProvider,
) -> Result<String, AppError> {
    provider_api_key_from_stored_value_with_lookup(
        value,
        &|key| std::env::var(key).ok(),
        secret_provider,
    )
    .await
}

pub(crate) async fn provider_api_key_from_stored_value_with_lookup<F>(
    value: &str,
    lookup: &F,
    secret_provider: &dyn SecretProvider,
) -> Result<String, AppError>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(secret_ref) = provider_api_key_secret_ref(value.trim())? else {
        return Err(AppError::bad_request(
            "stored provider API key must use a vault:path#key reference",
        ));
    };
    let config = SecretProviderConfig::from_lookup(lookup)?;
    let secret = secret_provider.read_secret(&config, &secret_ref).await?;
    Ok(secret.expose_for_provider_use().to_string())
}

fn provider_api_key_secret_ref(value: &str) -> Result<Option<SecretRef>, AppError> {
    let Some(reference) = value.strip_prefix("vault:") else {
        return Ok(None);
    };
    let Some((path, key)) = reference.split_once('#') else {
        return Err(AppError::bad_request(
            "vault provider API key reference must use vault:path#key",
        ));
    };
    Ok(Some(SecretRef::new(path, key)?))
}

pub(crate) fn render_harness_system_prompt(prompt: &str) -> String {
    if prompt.trim().is_empty() {
        PROVIDER_HARNESS_RUNTIME_CONTRACT.to_string()
    } else {
        format!(
            "{prompt}\n\nMandatory MDN Agents runtime contract:\n{PROVIDER_HARNESS_RUNTIME_CONTRACT}"
        )
    }
}

#[async_trait]
impl ProviderClient for OpenAiCompatibleProviderClient {
    fn name(&self) -> &'static str {
        "openai-compatible-http"
    }

    fn prompt_token_ceiling(&self, context: &HarnessContext) -> Option<i64> {
        // Budget one token per serialized UTF-8 byte plus chat framing overhead.
        let (body, _) = self.request_body(context).ok()?;
        i64::try_from(serde_json::to_vec(&body).ok()?.len())
            .ok()?
            .checked_add(128)
    }

    fn model(&self) -> Option<&str> {
        Some(&self.model)
    }

    async fn complete_readonly_wake(
        &self,
        state: &crate::AppState,
        context: HarnessContext,
    ) -> Result<ProviderResponse, AppError> {
        let endpoint = format!("{}/v1/chat/completions", self.base_url);
        let (body, _) = self.request_body(&context)?;
        crate::readonly_wake::complete(
            &self.client,
            &self.api_key,
            &endpoint,
            &context,
            body,
            Some(state),
        )
        .await
    }

    async fn complete(&self, context: HarnessContext) -> Result<ProviderResponse, AppError> {
        let endpoint = format!("{}/v1/chat/completions", self.base_url);
        let (mut body, wire_to_canonical) = self.request_body(&context)?;
        if context.readonly_wake.is_some() {
            return crate::readonly_wake::complete(
                &self.client,
                &self.api_key,
                &endpoint,
                &context,
                body,
                None,
            )
            .await;
        }
        let mut response = self
            .client
            .post(&endpoint)
            .header(
                reqwest::header::ACCEPT,
                "text/event-stream, application/json",
            )
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await?;
        let mut status = response.status();
        let mut content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        const MAX_PROVIDER_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

        if status.is_success() && content_type.starts_with("text/event-stream") {
            let mut accumulator = SseChatCompletionAccumulator::default();
            let mut total_bytes = 0usize;
            while let Some(chunk) = response.chunk().await? {
                total_bytes = total_bytes.saturating_add(chunk.len());
                if total_bytes > MAX_PROVIDER_RESPONSE_BYTES {
                    return Err(AppError::bad_request(
                        "provider response body exceeded 4 MiB limit",
                    ));
                }
                accumulator.push_bytes(&chunk)?;
                if accumulator.is_done() {
                    break;
                }
            }
            return accumulator
                .finish()
                .map(|r| decode_openai_wire_response(r, &wire_to_canonical));
        }

        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if bytes.len().saturating_add(chunk.len()) > MAX_PROVIDER_RESPONSE_BYTES {
                return Err(AppError::bad_request(
                    "provider response body exceeded 4 MiB limit",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }

        // If an OpenAI-compatible shim rejects `stream_options` with HTTP 400, retry once without `stream_options`.
        if !self.single_dispatch
            && status == reqwest::StatusCode::BAD_REQUEST
            && String::from_utf8_lossy(&bytes)
                .to_ascii_lowercase()
                .contains("stream_options")
        {
            if let Some(obj) = body.as_object_mut() {
                obj.remove("stream_options");
            }
            response = self
                .client
                .post(&endpoint)
                .header(
                    reqwest::header::ACCEPT,
                    "text/event-stream, application/json",
                )
                .bearer_auth(&self.api_key)
                .json(&body)
                .send()
                .await?;
            status = response.status();
            content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_ascii_lowercase();
            if status.is_success() && content_type.starts_with("text/event-stream") {
                let mut accumulator = SseChatCompletionAccumulator::default();
                let mut total_bytes = 0usize;
                while let Some(chunk) = response.chunk().await? {
                    total_bytes = total_bytes.saturating_add(chunk.len());
                    if total_bytes > MAX_PROVIDER_RESPONSE_BYTES {
                        return Err(AppError::bad_request(
                            "provider response body exceeded 4 MiB limit",
                        ));
                    }
                    accumulator.push_bytes(&chunk)?;
                    if accumulator.is_done() {
                        break;
                    }
                }
                return accumulator
                    .finish()
                    .map(|r| decode_openai_wire_response(r, &wire_to_canonical));
            }
            bytes.clear();
            while let Some(chunk) = response.chunk().await? {
                if bytes.len().saturating_add(chunk.len()) > MAX_PROVIDER_RESPONSE_BYTES {
                    return Err(AppError::bad_request(
                        "provider response body exceeded 4 MiB limit",
                    ));
                }
                bytes.extend_from_slice(&chunk);
            }
        }

        parse_openai_compatible_http_response(status, &bytes)
            .map(|r| decode_openai_wire_response(r, &wire_to_canonical))
    }
}

#[derive(Default)]
struct StreamedToolCallBuilder {
    name: String,
    arguments: String,
}

#[derive(Default)]
struct SseChatCompletionAccumulator {
    line_buf: Vec<u8>,
    event_data_lines: Vec<String>,
    content: String,
    tool_calls: BTreeMap<u64, StreamedToolCallBuilder>,
    usage: Option<ProviderTokenUsage>,
    saw_choice: bool,
    saw_finish_reason: bool,
    done: bool,
}

impl SseChatCompletionAccumulator {
    fn is_done(&self) -> bool {
        self.done
    }

    fn push_bytes(&mut self, bytes: &[u8]) -> Result<(), AppError> {
        if self.done {
            return Ok(());
        }
        self.line_buf.extend_from_slice(bytes);
        while let Some(newline_idx) = self.line_buf.iter().position(|&b| b == 0x0A) {
            let mut raw_line: Vec<u8> = self.line_buf.drain(..=newline_idx).collect();
            if raw_line.last() == Some(&0x0A) {
                raw_line.pop();
            }
            if raw_line.last() == Some(&0x0D) {
                raw_line.pop();
            }
            self.process_line(&raw_line)?;
            if self.done {
                break;
            }
        }
        Ok(())
    }

    fn process_line(&mut self, raw_line: &[u8]) -> Result<(), AppError> {
        let line = std::str::from_utf8(raw_line)
            .map_err(|_| AppError::bad_request("provider SSE stream contained invalid UTF-8"))?;
        if line.is_empty() {
            return self.dispatch_event();
        }
        if line.starts_with(':') {
            return Ok(());
        }
        if let Some(rest) = line.strip_prefix("data:") {
            let data = rest.strip_prefix(' ').unwrap_or(rest);
            self.event_data_lines.push(data.to_string());
        }
        Ok(())
    }

    fn dispatch_event(&mut self) -> Result<(), AppError> {
        if self.event_data_lines.is_empty() {
            return Ok(());
        }
        let payload = self.event_data_lines.join("\n");
        self.event_data_lines.clear();
        let trimmed = payload.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        if trimmed == "[DONE]" {
            self.done = true;
            return Ok(());
        }
        let value: Value = serde_json::from_str(trimmed)
            .map_err(|_| AppError::bad_request("provider SSE chunk must be valid JSON"))?;
        if value.get("error").is_some() {
            return Err(AppError::bad_request(format!(
                "provider stream failed: {}",
                redact_provider_error(&value)
            )));
        }
        if let Some(usage) = parse_provider_token_usage(value.get("usage")) {
            self.usage = Some(usage);
        }
        if let Some(choices) = value.get("choices").and_then(Value::as_array)
            && let Some(choice) = choices.first()
        {
            self.saw_choice = true;
            if choice.get("finish_reason").is_some_and(|v| !v.is_null()) {
                self.saw_finish_reason = true;
            }
            if let Some(delta) = choice.get("delta").and_then(Value::as_object) {
                if let Some(text) = delta.get("content").and_then(Value::as_str) {
                    self.content.push_str(text);
                }
                if let Some(calls_val) = delta.get("tool_calls")
                    && !calls_val.is_null()
                {
                    let calls = calls_val.as_array().ok_or_else(|| {
                        AppError::bad_request("provider SSE delta.tool_calls must be an array")
                    })?;
                    for (pos, call) in calls.iter().enumerate() {
                        let index = call
                            .get("index")
                            .and_then(Value::as_u64)
                            .unwrap_or(pos as u64);
                        let builder = self.tool_calls.entry(index).or_default();
                        if let Some(func_val) = call.get("function") {
                            let func = func_val.as_object().ok_or_else(|| {
                                AppError::bad_request(
                                    "provider response tool call function is required",
                                )
                            })?;
                            if let Some(name_part) = func.get("name").and_then(Value::as_str) {
                                builder.name.push_str(name_part);
                            }
                            if let Some(args_part) = func.get("arguments").and_then(Value::as_str) {
                                builder.arguments.push_str(args_part);
                            }
                        }
                    }
                }
            } else if let Some(message) = choice.get("message").and_then(Value::as_object) {
                self.saw_finish_reason = true;
                if let Some(text) = message.get("content").and_then(Value::as_str) {
                    self.content.push_str(text);
                }
                if let Some(calls_val) = message.get("tool_calls")
                    && !calls_val.is_null()
                {
                    let calls = calls_val.as_array().ok_or_else(|| {
                        AppError::bad_request("provider response tool_calls must be an array")
                    })?;
                    for (pos, call) in calls.iter().enumerate() {
                        let index = call
                            .get("index")
                            .and_then(Value::as_u64)
                            .unwrap_or(pos as u64);
                        let builder = self.tool_calls.entry(index).or_default();
                        let func =
                            call.get("function")
                                .and_then(Value::as_object)
                                .ok_or_else(|| {
                                    AppError::bad_request(
                                        "provider response tool call function is required",
                                    )
                                })?;
                        if let Some(name_part) = func.get("name").and_then(Value::as_str) {
                            builder.name.push_str(name_part);
                        }
                        if let Some(args_part) = func.get("arguments").and_then(Value::as_str) {
                            builder.arguments.push_str(args_part);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Result<ProviderResponse, AppError> {
        if !self.done && !self.line_buf.is_empty() {
            let mut trailing = std::mem::take(&mut self.line_buf);
            if trailing.last() == Some(&0x0A) {
                trailing.pop();
            }
            if trailing.last() == Some(&0x0D) {
                trailing.pop();
            }
            self.process_line(&trailing)?;
        }
        if !self.done && !self.event_data_lines.is_empty() {
            self.dispatch_event()?;
        }
        if !self.saw_choice {
            return Err(AppError::bad_request(
                "provider SSE stream missing completion choices",
            ));
        }
        if !self.done && !self.saw_finish_reason {
            return Err(AppError::bad_request(
                "provider SSE stream ended prematurely before completion",
            ));
        }
        let mut parsed_tool_calls = Vec::with_capacity(self.tool_calls.len());
        for (_, builder) in self.tool_calls {
            let synthetic = json!({
                "function": {
                    "name": builder.name,
                    "arguments": builder.arguments,
                }
            });
            parsed_tool_calls.push(parse_provider_tool_call(&synthetic)?);
        }
        let plan = provider_plan_from_content(&self.content).unwrap_or_else(|| {
            vec![format!(
                "Provider returned {} runtime tool call(s)",
                parsed_tool_calls.len()
            )]
        });
        let final_message =
            (!self.content.trim().is_empty()).then(|| self.content.trim().to_string());
        Ok(ProviderResponse {
            plan,
            tool_calls: parsed_tool_calls,
            final_message,
            usage: self.usage,
        })
    }
}

pub(crate) fn parse_openai_compatible_sse_response(
    body: &[u8],
) -> Result<ProviderResponse, AppError> {
    let mut accumulator = SseChatCompletionAccumulator::default();
    accumulator.push_bytes(body)?;
    accumulator.finish()
}

fn looks_like_sse_stream(body: &[u8]) -> bool {
    let trimmed = body.trim_ascii_start();
    trimmed.starts_with(b"data:") || trimmed.starts_with(b"event:") || trimmed.starts_with(b":")
}

fn encode_openai_wire_tools(mut tools: Value) -> (Value, BTreeMap<String, String>) {
    let mut wire_to_canonical = BTreeMap::new();
    if let Some(items) = tools.as_array_mut() {
        for tool in items {
            if let Some(name) = tool
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .map(str::to_string)
                && name.contains('.')
            {
                let wire = name.replace('.', "__");
                wire_to_canonical.insert(wire.clone(), name);
                tool["function"]["name"] = Value::String(wire);
            }
        }
    }
    (tools, wire_to_canonical)
}

fn decode_openai_wire_response(
    mut response: ProviderResponse,
    wire_to_canonical: &BTreeMap<String, String>,
) -> ProviderResponse {
    for call in &mut response.tool_calls {
        if let Some(canonical) = wire_to_canonical.get(&call.tool_name) {
            call.tool_name = canonical.clone();
        }
    }
    response
}

fn parse_openai_compatible_http_response(
    status: reqwest::StatusCode,
    body: &[u8],
) -> Result<ProviderResponse, AppError> {
    if !status.is_success() {
        let value = serde_json::from_slice(body).unwrap_or(Value::Null);
        return Err(AppError::bad_request(format!(
            "provider request failed with status {status}: {}",
            redact_provider_error(&value)
        )));
    }
    if looks_like_sse_stream(body) {
        return parse_openai_compatible_sse_response(body);
    }
    parse_openai_compatible_provider_response(&serde_json::from_slice(body)?)
}

const DEFAULT_PROVIDER_TOOL_EXCLUSIONS: &[&str] = &["native.connector.call"];

pub(crate) fn default_provider_tool_names() -> Vec<String> {
    provider_tool_schema_catalog()
        .into_iter()
        .filter_map(|schema| {
            schema
                .get("function")
                .and_then(|function| function.get("name"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .filter(|name| !DEFAULT_PROVIDER_TOOL_EXCLUSIONS.contains(&name.as_str()))
        .collect()
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct StepOutputContract {
    pub(crate) step_id: Uuid,
    pub(crate) schema: Value,
}

fn provider_tool_schemas(
    allowed_tool_names: &[String],
    step_output: Option<&StepOutputContract>,
    handoff_result_schema: Option<&Value>,
) -> Value {
    let allowed = allowed_tool_names
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    Value::Array(
        provider_tool_schema_catalog()
            .into_iter()
            .filter(|schema| {
                schema
                    .get("function")
                    .and_then(|function| function.get("name"))
                    .and_then(Value::as_str)
                    .is_some_and(|name| allowed.contains(name))
            })
            .map(|mut tool| {
                if tool["function"]["name"] == "complete_task" && let Some(contract) = step_output {
                    let function = &mut tool["function"];
                    function["description"] = json!("Return output matching step_output.schema to complete this step. When blocked, give a summary and omit output.");
                    // References in the standalone schema resolve against its own root.
                    // Keep that schema in the context for tools with local references.
                    function["parameters"]["properties"]["output"] = if uses_schema_reference(&contract.schema) {
                        json!({"description": "Business output matching the standalone step_output.schema in context."})
                    } else {
                        contract.schema.clone()
                    };
                }
                if tool["function"]["name"] == "complete_task"
                    && step_output.is_none()
                    && let Some(schema) = handoff_result_schema
                {
                    tool["function"]["description"] = json!("Finish or block the specialist handoff. Supply output matching handoff_result_schema when configured. When blocked, give a summary and omit output.");
                    tool["function"]["parameters"]["properties"]["output"] =
                        if uses_schema_reference(schema) {
                            json!({"description": "Business output matching the standalone handoff_result_schema in context."})
                        } else {
                            schema.clone()
                        };
                }
                tool
            })
            .collect(),
    )
}

fn uses_schema_reference(node: &Value) -> bool {
    match node {
        Value::Object(fields) => {
            fields.contains_key("$ref")
                || fields.contains_key("$dynamicRef")
                || fields.contains_key("$id")
                || fields.values().any(uses_schema_reference)
        }
        Value::Array(items) => items.iter().any(uses_schema_reference),
        _ => false,
    }
}

fn provider_tool_schema_catalog() -> Vec<Value> {
    vec![
        json!({
            "type": "function",
            "function": {
                "name": "complete_task",
                "description": "Explicitly finish or block the current task. This must be the only tool call in the provider response.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "status": {"type": "string", "enum": ["completed", "blocked"]},
                        "summary": {"type": "string"}
                    },
                    "required": ["status", "summary"],
                    "additionalProperties": false
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "file.read",
                "description": "Read summarized files from the session workspace.",
                "parameters": {
                    "type": "object",
                    "properties": {"paths": {"type": "array", "items": {"type": "string"}}},
                    "required": ["paths"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "sql.get_schema",
                "description": "Return the generic demo database schema.",
                "parameters": {
                    "type": "object",
                    "properties": {"schema": {"type": "string"}},
                    "required": ["schema"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "sql.query",
                "description": "Execute read-only SQL against generic demo data.",
                "parameters": {
                    "type": "object",
                    "properties": {"sql": {"type": "string"}},
                    "required": ["sql"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "shell.exec",
                "description": "Request approval to run a shell command in the session workspace.",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                    "required": ["command"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "codex.exec",
                "description": "Delegate a task to the Codex App Server worker after policy approval.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "task": {"type": "string"},
                        "sandbox_mode": {"type": "string"},
                        "execution_strategy": {"type": "string"},
                        "poll_attempts": {"type": "integer"},
                        "poll_interval_ms": {"type": "integer"}
                    },
                    "required": ["task"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "artifact.create",
                "description": "Create a governed session artifact from normalized output.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "artifact_type": {"type": "string"},
                        "path": {"type": "string"},
                        "content": {}
                    },
                    "required": ["name", "content"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "mcp.call",
                "description": "Call a TaskGrant-scoped MCP tool. Server, tool, and arguments remain bounded by the active agent version and TaskGrant.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "server": {"type": "string"},
                        "tool": {"type": "string"},
                        "args": {"type": "object", "additionalProperties": true}
                    },
                    "required": ["server", "tool"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "native.connector.call",
                "description": "Request a policy-governed native connector operation. External effects require an exact approval commit binding.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "connector_id": {"type": "string"},
                        "operation": {"type": "string"},
                        "side_effect_class": {"type": "string"},
                        "payload": {"type": "object"}
                    },
                    "required": ["connector_id", "operation", "side_effect_class", "payload"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "semantic_object.fetch",
                "description": "Fetch a semantic object that is already visible in the current context packet.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "context_packet_id": {"type": "string", "description": "The current rendered_context_packet.context_packet_id."},
                        "object_id": {"type": "string", "description": "A UUID from rendered_context_packet.fetchable_object_ids or relevant_objects[].id."},
                        "include_content": {"type": "boolean"}
                    },
                    "required": ["context_packet_id", "object_id"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "semantic_object.search",
                "description": "Search semantic objects inside the current context packet, or inside TaskGrant memory_scope when scoped_lookup is explicitly allowed.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "context_packet_id": {"type": "string", "description": "The current rendered_context_packet.context_packet_id."},
                        "query": {"type": "string", "description": "Optional text to match against title, key, type, or summary."},
                        "object_type": {"type": "string"},
                        "max_results": {"type": "integer", "minimum": 1, "maximum": 25}
                    },
                    "required": ["context_packet_id"]
                }
            }
        }),
        json!({
            "type": "function",
            "function": {
                "name": "semantic_link.expand",
                "description": "Expand semantic links for an object inside the current context packet boundary.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "context_packet_id": {"type": "string", "description": "The current rendered_context_packet.context_packet_id."},
                        "object_id": {"type": "string"},
                        "relation_type": {"type": "string"},
                        "max_links": {"type": "integer", "minimum": 1, "maximum": 50}
                    },
                    "required": ["context_packet_id", "object_id"]
                }
            }
        }),
    ]
}

pub(crate) fn parse_openai_compatible_provider_response(
    value: &Value,
) -> Result<ProviderResponse, AppError> {
    let message = value
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .and_then(|choice| choice.get("message"))
        .ok_or_else(|| AppError::bad_request("provider response missing choices[0].message"))?;
    let content = message
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let tool_calls = match message.get("tool_calls") {
        None | Some(Value::Null) => Vec::new(),
        Some(value) => {
            let calls = value.as_array().ok_or_else(|| {
                AppError::bad_request("provider response tool_calls must be an array")
            })?;
            calls
                .iter()
                .map(parse_provider_tool_call)
                .collect::<Result<Vec<_>, _>>()?
        }
    };
    let plan = provider_plan_from_content(content).unwrap_or_else(|| {
        vec![format!(
            "Provider returned {} runtime tool call(s)",
            tool_calls.len()
        )]
    });
    let final_message = (!content.trim().is_empty()).then(|| content.trim().to_string());
    let usage = parse_provider_token_usage(value.get("usage"));
    Ok(ProviderResponse {
        plan,
        tool_calls,
        final_message,
        usage,
    })
}

pub(crate) fn parse_provider_token_usage(value: Option<&Value>) -> Option<ProviderTokenUsage> {
    let value = value?;
    let prompt_tokens = value
        .get("prompt_tokens")?
        .as_i64()
        .filter(|count| *count >= 0)?;
    let completion_tokens = value
        .get("completion_tokens")?
        .as_i64()
        .filter(|count| *count >= 0)?;
    let sum = prompt_tokens.saturating_add(completion_tokens);
    let total_tokens = value
        .get("total_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(sum)
        .max(sum);
    Some(ProviderTokenUsage {
        prompt_tokens,
        completion_tokens,
        total_tokens,
    })
}

fn parse_provider_tool_call(value: &Value) -> Result<ProviderToolCall, AppError> {
    let function = value
        .get("function")
        .and_then(Value::as_object)
        .ok_or_else(|| AppError::bad_request("provider response tool call function is required"))?;
    let tool_name = function
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            AppError::bad_request("provider response tool call function name is required")
        })?;
    let arguments = function
        .get("arguments")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            AppError::bad_request("provider response tool call arguments are required")
        })?;
    let args: Value = serde_json::from_str(arguments).map_err(|_| {
        AppError::bad_request("provider response tool call arguments must be valid JSON")
    })?;
    if !args.is_object() {
        return Err(AppError::bad_request(
            "provider response tool call arguments must be a JSON object",
        ));
    }
    Ok(ProviderToolCall { tool_name, args })
}

fn provider_plan_from_content(content: &str) -> Option<Vec<String>> {
    let trimmed = content.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed)
        && let Some(plan) = value.get("plan").and_then(Value::as_array)
    {
        let steps: Vec<_> = plan
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
        if !steps.is_empty() {
            return Some(steps);
        }
    }
    Some(
        trimmed
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect(),
    )
}

fn redact_provider_error(value: &Value) -> String {
    value
        .get("error")
        .and_then(|error| error.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("provider returned an error")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::{
        HarnessContext, MockProviderClient, OpenAiCompatibleProviderClient, ProviderClient,
        default_provider_tool_names, parse_openai_compatible_http_response,
        parse_openai_compatible_provider_response, provider_api_key_from_env_value,
        provider_api_key_secret_ref, provider_tool_schemas,
    };
    use crate::secrets::ReservedSecretProvider;
    use serde_json::json;
    use uuid::Uuid;

    fn mock_harness_context() -> HarnessContext {
        HarnessContext {
            readonly_wake: None,
            interaction: None,
            session_id: Uuid::new_v4(),
            agent_version_id: Uuid::new_v4(),
            agent_version: 1,
            system_prompt: String::new(),
            fde_mode: None,
            task_grant_id: None,
            context_packet_id: None,
            rendered_context_packet: None,
            step_output: None,
            handoff_result_schema: None,
            provider_tool_names: Vec::new(),
            event_count: 0,
            pending_event_seq_start: None,
            pending_event_seq_end: None,
            pending_event_count: 0,
            last_user_message: None,
            latest_goal_event: None,
            approved_tool_result_count: 0,
            rejected_tool_result_count: 0,
            manual_tool_result_count: 0,
            custom_tool_result_count: 0,
            execution_completed_count: 0,
            execution_failed_count: 0,
            recent_native_connector_outcomes: Vec::new(),
            recent_tool_results: Vec::new(),
            recent_foundry_changes: Vec::new(),
            recent_custom_tool_results: Vec::new(),
            recent_execution_completed: Vec::new(),
            recent_execution_failed: Vec::new(),
            recent_goal_events: Vec::new(),
            truncation_metadata: None,
            max_output_tokens: None,
            max_context_bytes: None,
        }
    }

    #[tokio::test]
    async fn connector_outcomes_take_precedence_over_worker_completion() {
        for (outcome, expected, phrase) in [
            ("dry_run_prepared", "completed", "preview"),
            ("live_disabled", "blocked", "disabled"),
            ("provider_responded", "blocked", "verification"),
            ("outcome_unknown", "blocked", "Reconcile"),
            ("provider_rejected", "blocked", "rejected"),
        ] {
            let mut context = mock_harness_context();
            context.approved_tool_result_count = 1;
            context.execution_completed_count = 1;
            context.execution_failed_count = usize::from(outcome == "provider_rejected");
            context.recent_native_connector_outcomes = vec![super::NativeConnectorReadback {
                tool_call_id: Uuid::new_v4(),
                status: outcome,
            }];
            let response = MockProviderClient.complete(context).await.unwrap();
            let args = &response.tool_calls[0].args;
            assert_eq!(args["status"], expected);
            assert!(args["summary"].as_str().unwrap().contains(phrase));
        }
    }

    #[tokio::test]
    async fn mock_provider_terminal_results_call_complete_task() {
        let mut approved = mock_harness_context();
        approved.approved_tool_result_count = 1;
        let mut rejected = mock_harness_context();
        rejected.rejected_tool_result_count = 1;
        let mut manual = mock_harness_context();
        manual.manual_tool_result_count = 1;
        let mut execution_completed = mock_harness_context();
        execution_completed.execution_completed_count = 1;
        let mut execution_failed = mock_harness_context();
        execution_failed.execution_failed_count = 1;

        for (context, expected_status) in [
            (approved, "completed"),
            (rejected, "blocked"),
            (manual, "completed"),
            (execution_completed, "completed"),
            (execution_failed, "blocked"),
        ] {
            let response = MockProviderClient
                .complete(context)
                .await
                .expect("mock response");
            assert_eq!(response.tool_calls.len(), 1);
            assert_eq!(response.tool_calls[0].tool_name, "complete_task");
            assert_eq!(response.tool_calls[0].args["status"], expected_status);
            assert!(
                response.tool_calls[0].args["summary"]
                    .as_str()
                    .is_some_and(|summary| !summary.is_empty())
            );
        }

        let mut mixed = mock_harness_context();
        mixed.approved_tool_result_count = 1;
        mixed.execution_failed_count = 1;
        let response = MockProviderClient
            .complete(mixed)
            .await
            .expect("mixed result response");
        assert_eq!(response.tool_calls[0].args["status"], "blocked");
    }

    #[test]
    fn default_tools_exclude_approval_only_native_connector_calls() {
        let default_tools = default_provider_tool_names();

        assert!(
            !default_tools
                .iter()
                .any(|tool| tool == "native.connector.call")
        );
        assert_eq!(
            provider_tool_schemas(&["native.connector.call".to_string()], None, None)[0]["function"]
                ["name"],
            "native.connector.call"
        );
        assert!(default_tools.iter().any(|tool| tool == "mcp.call"));
        let mcp_only = provider_tool_schemas(
            &["mcp.call".to_string(), "custom.unknown".to_string()],
            None,
            None,
        );
        assert_eq!(mcp_only.as_array().map(Vec::len), Some(1));
        assert_eq!(mcp_only[0]["function"]["name"], "mcp.call");
    }

    #[test]
    fn provider_tool_call_parser_rejects_malformed_calls_without_argument_echo() {
        let malformed = [
            json!({
                "choices": [{"message": {"tool_calls": "not-an-array"}}]
            }),
            json!({
                "choices": [{"message": {"tool_calls": [{"function": {}}]}}]
            }),
            json!({
                "choices": [{"message": {"tool_calls": [{"function": {
                    "name": "shell.exec",
                    "arguments": "{invalid secret-argument}"
                }}]}}]
            }),
            json!({
                "choices": [{"message": {"tool_calls": [{"function": {
                    "name": "shell.exec",
                    "arguments": "[1, 2, 3]"
                }}]}}]
            }),
        ];
        for response in malformed {
            let error = parse_openai_compatible_provider_response(&response)
                .expect_err("malformed provider tool call must fail closed");
            assert!(!error.message.contains("secret-argument"));
        }
    }

    #[test]
    fn provider_tool_call_parser_accepts_only_json_object_arguments() {
        let response = json!({
            "choices": [{"message": {"tool_calls": [{"function": {
                "name": "file.read",
                "arguments": "{\"paths\":[\"README.md\"]}"
            }}]}}]
        });
        let parsed =
            parse_openai_compatible_provider_response(&response).expect("valid provider tool call");
        assert_eq!(parsed.tool_calls.len(), 1);
        assert_eq!(parsed.tool_calls[0].tool_name, "file.read");
        assert_eq!(parsed.tool_calls[0].args["paths"][0], "README.md");
    }

    #[test]
    fn provider_parser_accepts_null_tool_calls_as_no_calls() {
        let response = json!({
            "choices": [{"message": {"content": "done", "tool_calls": null}}]
        });

        let parsed = parse_openai_compatible_provider_response(&response).expect("final response");

        assert!(parsed.tool_calls.is_empty());
        assert_eq!(parsed.final_message.as_deref(), Some("done"));
    }

    #[test]
    fn provider_http_error_preserves_non_json_status_without_echoing_body() {
        let error = parse_openai_compatible_http_response(
            reqwest::StatusCode::BAD_GATEWAY,
            b"<html>upstream secret</html>",
        )
        .expect_err("non-JSON provider errors must preserve the HTTP status");

        assert!(error.message.contains("502 Bad Gateway"));
        assert!(!error.message.contains("upstream secret"));
    }

    #[test]
    fn parses_provider_api_key_vault_reference() {
        let secret_ref =
            provider_api_key_secret_ref("vault:providers/openai#api_key").expect("valid ref");
        let secret_ref = secret_ref.expect("secret ref");

        assert_eq!(secret_ref.path, "providers/openai");
        assert_eq!(secret_ref.key, "api_key");
        assert!(
            provider_api_key_secret_ref("plain-key")
                .expect("plain")
                .is_none()
        );
        assert!(provider_api_key_secret_ref("vault:providers/openai").is_err());
    }

    #[tokio::test]
    async fn openai_provider_uses_direct_env_api_key_without_secret_provider() {
        let provider = OpenAiCompatibleProviderClient::from_lookup_with_secret_provider(
            |key| match key {
                "MDN_AGENTS_PROVIDER_BASE_URL" => Some("https://provider.example".to_string()),
                "MDN_AGENTS_PROVIDER_API_KEY" => Some("direct-key".to_string()),
                "MDN_AGENTS_PROVIDER_MODEL" => Some("model-a".to_string()),
                _ => None,
            },
            &ReservedSecretProvider,
        )
        .await
        .expect("provider")
        .expect("configured provider");

        assert_eq!(provider.base_url, "https://provider.example");
        assert_eq!(provider.api_key, "direct-key");
        assert_eq!(provider.model, "model-a");
    }

    #[tokio::test]
    async fn openai_provider_vault_key_fails_closed_with_reserved_secret_provider() {
        let result = OpenAiCompatibleProviderClient::from_lookup_with_secret_provider(
            |key| match key {
                "MDN_AGENTS_PROVIDER_BASE_URL" => Some("https://provider.example".to_string()),
                "MDN_AGENTS_PROVIDER_API_KEY" => Some("vault:providers/openai#api_key".to_string()),
                "MDN_AGENTS_VAULT_ADDR" => Some("http://vault:8200".to_string()),
                _ => None,
            },
            &ReservedSecretProvider,
        )
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn provider_api_key_value_keeps_plaintext_value() {
        let api_key =
            provider_api_key_from_env_value("direct-key", &|_| None, &ReservedSecretProvider)
                .await
                .expect("direct key");

        assert_eq!(api_key, "direct-key");
    }

    #[tokio::test]
    async fn openai_provider_streams_sse_chunks_with_tool_calls_usage_and_json_fallback() {
        use axum::{
            Json, Router,
            body::Body,
            http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
            response::Response,
            routing::post,
        };
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let call_counter = Arc::new(AtomicUsize::new(0));
        let counter_for_srv = call_counter.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock sse provider");
        let addr = listener.local_addr().expect("local addr");

        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |_headers: HeaderMap, Json(body): Json<serde_json::Value>| {
                let counter = counter_for_srv.clone();
                async move {
                    assert_eq!(
                        body.get("stream"),
                        Some(&json!(true)),
                        "OpenAiCompatibleProviderClient must request stream: true"
                    );
                    assert_eq!(
                        body.get("stream_options"),
                        Some(&json!({"include_usage": true})),
                        "OpenAiCompatibleProviderClient must request stream_options.include_usage"
                    );
                    let turn = counter.fetch_add(1, Ordering::SeqCst);
                    if turn == 0 {
                        // Turn 0: Split CRLF (\r\n\r\n) SSE stream across arbitrary chunk boundaries
                        let chunks: Vec<Result<bytes::Bytes, std::io::Error>> = vec![
                            Ok(bytes::Bytes::from_static(
                                b": keep-alive comment\r\n\r\ndata: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Step 1: inspect\\n\"}}]}\r\n\r\n",
                            )),
                            Ok(bytes::Bytes::from_static(
                                b"data: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Step 2: finish\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"complete_\",\"arguments\":\"{\\\"status\\\":\"}}]}}]}\r\n",
                            )),
                            Ok(bytes::Bytes::from_static(
                                b"\r\ndata: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"task\",\"arguments\":\"\\\"completed\\\",\\\"summary\\\":\\\"streamed ok\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\r\n\r\n",
                            )),
                            Ok(bytes::Bytes::from_static(
                                b"data: {\"id\":\"cmpl-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":42,\"completion_tokens\":18,\"total_tokens\":60}}\r\n\r\ndata: [DONE]\r\n\r\n",
                            )),
                        ];
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "text/event-stream; charset=utf-8")
                            .body(Body::from_stream(futures_util::stream::iter(chunks)))
                            .expect("sse response")
                    } else {
                        // Turn 1: Non-SSE application/json fallback compatibility
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Body::from(
                                json!({
                                    "choices": [{
                                        "message": {
                                            "role": "assistant",
                                            "content": "Fallback JSON plan",
                                            "tool_calls": [{
                                                "id": "call_json",
                                                "type": "function",
                                                "function": {
                                                    "name": "complete_task",
                                                    "arguments": "{\"status\":\"completed\",\"summary\":\"json fallback ok\"}"
                                                }
                                            }]
                                        }
                                    }],
                                    "usage": {
                                        "prompt_tokens": 10,
                                        "completion_tokens": 5,
                                        "total_tokens": 15
                                    }
                                })
                                .to_string(),
                            ))
                            .expect("json response")
                    }
                }
            }),
        );
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = OpenAiCompatibleProviderClient::from_parts(
            format!("http://{addr}"),
            "test-sse-key",
            "gpt-5.5-mini",
        )
        .expect("provider client");

        let mut ctx = mock_harness_context();
        ctx.provider_tool_names = vec!["complete_task".to_string()];

        // 1. Verify SSE streaming response
        let sse_resp = client.complete(ctx.clone()).await.expect("sse completion");
        assert_eq!(
            sse_resp.plan,
            vec!["Step 1: inspect".to_string(), "Step 2: finish".to_string()]
        );
        assert_eq!(sse_resp.tool_calls.len(), 1);
        assert_eq!(sse_resp.tool_calls[0].tool_name, "complete_task");
        assert_eq!(sse_resp.tool_calls[0].args["status"], "completed");
        assert_eq!(sse_resp.tool_calls[0].args["summary"], "streamed ok");
        let usage = sse_resp.usage.expect("sse usage");
        assert_eq!(usage.prompt_tokens, 42);
        assert_eq!(usage.completion_tokens, 18);
        assert_eq!(usage.total_tokens, 60);

        // 2. Verify graceful fallback when upstream returns application/json
        let json_resp = client
            .complete(ctx)
            .await
            .expect("json fallback completion");
        assert_eq!(json_resp.tool_calls.len(), 1);
        assert_eq!(json_resp.tool_calls[0].args["summary"], "json fallback ok");
        assert_eq!(json_resp.usage.expect("json usage").total_tokens, 15);

        // 3. Verify truncated SSE stream without finish_reason or [DONE] fails closed
        let truncated_err = super::parse_openai_compatible_sse_response(
            b"data: {\"id\":\"cmpl-trunc\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial text\"}}]}\r\n\r\n",
        )
        .expect_err("truncated SSE stream must fail closed");
        assert!(truncated_err.message.contains("ended prematurely"));

        server_handle.abort();
    }

    #[test]
    fn encode_and_decode_openai_wire_tools_roundtrips_dotted_names() {
        let schemas = super::provider_tool_schemas(
            &[
                "complete_task".to_string(),
                "mcp.call".to_string(),
                "artifact.create".to_string(),
            ],
            None,
            None,
        );
        let (encoded, wire_map) = super::encode_openai_wire_tools(schemas);
        let wire_names: Vec<&str> = encoded
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|t| t["function"]["name"].as_str())
            .collect();
        assert!(wire_names.contains(&"complete_task"));
        assert!(wire_names.contains(&"mcp__call"));
        assert!(wire_names.contains(&"artifact__create"));
        assert!(wire_names.iter().all(|n| !n.contains('.')));

        let decoded = super::decode_openai_wire_response(
            super::ProviderResponse {
                plan: vec!["call mcp".to_string()],
                tool_calls: vec![
                    super::ProviderToolCall {
                        tool_name: "mcp__call".to_string(),
                        args: json!({"server": "monday-v3-foundry-mcp", "tool": "ontology_published_workflows"}),
                    },
                    super::ProviderToolCall {
                        tool_name: "complete_task".to_string(),
                        args: json!({"status": "completed", "summary": "ok"}),
                    },
                ],
                final_message: None,
                usage: None,
            },
            &wire_map,
        );
        assert_eq!(decoded.tool_calls[0].tool_name, "mcp.call");
        assert_eq!(decoded.tool_calls[1].tool_name, "complete_task");
    }
}
