use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use uuid::Uuid;

use crate::{AppError, AppState};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PreActionInterceptionMode {
    /// Post-hoc log ingestion only; cannot satisfy workflows requiring pre-action gating.
    None,
    /// Pre-action governance via Forge Scoped MCP/Tool Bridge.
    McpBridge,
    /// Native harness SDK hook synchronously yielding action decisions to Forge.
    NativeHook,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuntimeAdapterLogMode {
    CodexJsonl,
    ClaudeStreamJson,
    PiRpcJsonl,
    GrokStreamingMessagesJson,
    GenericJsonl,
    Stdout,
}

impl RuntimeAdapterLogMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::CodexJsonl => "codex_jsonl",
            Self::ClaudeStreamJson => "claude_stream_json",
            Self::PiRpcJsonl => "pi_rpc_jsonl",
            Self::GrokStreamingMessagesJson => "grok_streaming_messages_json",
            Self::GenericJsonl => "generic_jsonl",
            Self::Stdout => "stdout",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EventIngestionPolicy {
    Normalized,
    RawOnly,
    Disabled,
}

impl EventIngestionPolicy {
    pub(crate) fn parse(value: &str) -> Result<Self, AppError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "normalized" => Ok(Self::Normalized),
            "raw_only" => Ok(Self::RawOnly),
            "disabled" => Ok(Self::Disabled),
            _ => Err(AppError::bad_request(
                "event_ingestion_policy must be normalized, raw_only, or disabled",
            )),
        }
    }

    pub(crate) fn from_runtime_envelope(envelope: &Value) -> Self {
        envelope
            .get("event_ingestion_policy")
            .and_then(Value::as_str)
            .and_then(|value| Self::parse(value).ok())
            .unwrap_or(Self::Normalized)
    }

    pub(crate) fn records_raw_events(self) -> bool {
        matches!(self, Self::Normalized | Self::RawOnly)
    }

    pub(crate) fn records_normalized_turn_metadata(self) -> bool {
        matches!(self, Self::Normalized)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RuntimeCapabilitySet {
    pub(crate) streaming_events: bool,
    pub(crate) pre_action_interception: PreActionInterceptionMode,
    pub(crate) native_resume: bool,
    pub(crate) active_cancel: bool,
    pub(crate) subagent_grant_attenuation: bool,
    pub(crate) structured_output: bool,
    pub(crate) supports_remote_computer: bool,
}

/// Typed requirements deserialized from `WorkflowDefinition.runtime_capability_contract`.
/// Unknown legacy keys (e.g., `max_parallel_agents`, `allowed_tools`) are preserved in the
/// JSON envelope while declared capability requirement fields are strictly typed and enforced.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct RuntimeCapabilityContract {
    pub(crate) timeout_seconds: Option<u64>,
    pub(crate) require_streaming_events: bool,
    pub(crate) require_pre_action_interception: bool,
    pub(crate) require_native_resume: bool,
    pub(crate) require_active_cancel: bool,
    pub(crate) require_subagent_grant_attenuation: bool,
    pub(crate) require_structured_output: bool,
    pub(crate) allow_degraded_resume_rehydrate: bool,
    pub(crate) min_interception_mode: Option<PreActionInterceptionMode>,
}

impl RuntimeCapabilityContract {
    pub(crate) fn from_value(value: &Value) -> Result<Self, AppError> {
        if !value.is_object() {
            return Err(AppError::bad_request(
                "runtime_capability_contract must be a JSON object",
            ));
        }
        serde_json::from_value::<Self>(value.clone()).map_err(|error| {
            AppError::bad_request(format!(
                "invalid runtime_capability_contract field type: {error}"
            ))
        })
    }

    pub(crate) fn validate_against(
        &self,
        adapter_name: &str,
        capabilities: &RuntimeCapabilitySet,
    ) -> Result<(), AppError> {
        let mut missing = Vec::new();
        if self.require_streaming_events && !capabilities.streaming_events {
            missing.push("streaming_events");
        }
        if self.require_pre_action_interception
            && capabilities.pre_action_interception == PreActionInterceptionMode::None
        {
            missing.push("pre_action_interception");
        }
        if let Some(required_mode) = self.min_interception_mode {
            let satisfies = matches!(
                (required_mode, capabilities.pre_action_interception),
                (PreActionInterceptionMode::None, _)
                    | (
                        PreActionInterceptionMode::McpBridge,
                        PreActionInterceptionMode::McpBridge
                            | PreActionInterceptionMode::NativeHook
                    )
                    | (
                        PreActionInterceptionMode::NativeHook,
                        PreActionInterceptionMode::NativeHook
                    )
            );
            if !satisfies {
                missing.push("min_interception_mode");
            }
        }
        if self.require_native_resume && !capabilities.native_resume {
            missing.push("native_resume");
        }
        if self.require_active_cancel && !capabilities.active_cancel {
            missing.push("active_cancel");
        }
        if self.require_subagent_grant_attenuation && !capabilities.subagent_grant_attenuation {
            missing.push("subagent_grant_attenuation");
        }
        if self.require_structured_output && !capabilities.structured_output {
            missing.push("structured_output");
        }
        if !missing.is_empty() {
            return Err(AppError::bad_request(format!(
                "runtime_adapter '{adapter_name}' does not satisfy runtime_capability_contract: missing {}",
                missing.join(", ")
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RuntimeAdapterDescriptor {
    pub(crate) name: &'static str,
    pub(crate) workflow_delegation_allowed: bool,
    pub(crate) cli_executable: bool,
    pub(crate) requires_managed_gate: bool,
    pub(crate) allowed_commands: &'static [&'static str],
    pub(crate) log_mode: RuntimeAdapterLogMode,
    pub(crate) supports_turn_metadata: bool,
    pub(crate) capabilities: RuntimeCapabilitySet,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RuntimeAdapterCatalogEntry {
    pub(crate) name: String,
    pub(crate) workflow_delegation_allowed: bool,
    pub(crate) cli_executable: bool,
    pub(crate) requires_managed_gate: bool,
    pub(crate) allowed_commands: Vec<String>,
    pub(crate) log_mode: String,
    pub(crate) supports_turn_metadata: bool,
    pub(crate) capabilities: RuntimeCapabilitySet,
}

const RUNTIME_ADAPTER_REGISTRY: &[RuntimeAdapterDescriptor] = &[
    RuntimeAdapterDescriptor {
        name: "codex_app_server",
        workflow_delegation_allowed: true,
        cli_executable: false,
        requires_managed_gate: true,
        allowed_commands: &["codex-app-server", "codex_app_server"],
        log_mode: RuntimeAdapterLogMode::Stdout,
        supports_turn_metadata: true,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::None,
            native_resume: true,
            active_cancel: true,
            subagent_grant_attenuation: false,
            structured_output: true,
            supports_remote_computer: false,
        },
    },
    RuntimeAdapterDescriptor {
        name: "codex_cli",
        workflow_delegation_allowed: true,
        cli_executable: true,
        requires_managed_gate: true,
        allowed_commands: &["codex"],
        log_mode: RuntimeAdapterLogMode::CodexJsonl,
        supports_turn_metadata: true,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::McpBridge,
            native_resume: true,
            active_cancel: true,
            subagent_grant_attenuation: true,
            structured_output: true,
            supports_remote_computer: true,
        },
    },
    RuntimeAdapterDescriptor {
        name: "claude_code",
        workflow_delegation_allowed: true,
        cli_executable: true,
        requires_managed_gate: true,
        allowed_commands: &["claude", "claude-code", "claude_code"],
        log_mode: RuntimeAdapterLogMode::ClaudeStreamJson,
        supports_turn_metadata: true,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::McpBridge,
            native_resume: true,
            active_cancel: true,
            subagent_grant_attenuation: true,
            structured_output: true,
            supports_remote_computer: true,
        },
    },
    RuntimeAdapterDescriptor {
        name: "pi",
        workflow_delegation_allowed: true,
        cli_executable: true,
        requires_managed_gate: true,
        allowed_commands: &["pi", "pi-coding-agent"],
        log_mode: RuntimeAdapterLogMode::PiRpcJsonl,
        supports_turn_metadata: true,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::McpBridge,
            native_resume: true,
            active_cancel: true,
            subagent_grant_attenuation: true,
            structured_output: true,
            supports_remote_computer: true,
        },
    },
    RuntimeAdapterDescriptor {
        name: "grok_cli",
        workflow_delegation_allowed: true,
        cli_executable: true,
        requires_managed_gate: true,
        allowed_commands: &["grok", "grok-cli", "grok_cli"],
        log_mode: RuntimeAdapterLogMode::GrokStreamingMessagesJson,
        supports_turn_metadata: true,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::McpBridge,
            native_resume: true,
            active_cancel: true,
            subagent_grant_attenuation: true,
            structured_output: true,
            supports_remote_computer: true,
        },
    },
    RuntimeAdapterDescriptor {
        name: "sdk_program",
        workflow_delegation_allowed: true,
        cli_executable: true,
        requires_managed_gate: true,
        // The worker checks the operator's exact path list at each launch.
        allowed_commands: &[],
        log_mode: RuntimeAdapterLogMode::GenericJsonl,
        supports_turn_metadata: true,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::McpBridge,
            native_resume: true,
            active_cancel: true,
            subagent_grant_attenuation: true,
            structured_output: false,
            supports_remote_computer: false,
        },
    },
    RuntimeAdapterDescriptor {
        name: "gemini",
        workflow_delegation_allowed: true,
        cli_executable: true,
        requires_managed_gate: true,
        allowed_commands: &["gemini", "gemini-cli"],
        log_mode: RuntimeAdapterLogMode::GenericJsonl,
        supports_turn_metadata: false,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::None,
            native_resume: false,
            active_cancel: true,
            subagent_grant_attenuation: false,
            structured_output: false,
            supports_remote_computer: true,
        },
    },
    RuntimeAdapterDescriptor {
        name: "opencode",
        workflow_delegation_allowed: true,
        cli_executable: true,
        requires_managed_gate: true,
        allowed_commands: &["opencode"],
        log_mode: RuntimeAdapterLogMode::GenericJsonl,
        supports_turn_metadata: false,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::None,
            native_resume: false,
            active_cancel: true,
            subagent_grant_attenuation: false,
            structured_output: false,
            supports_remote_computer: true,
        },
    },
    RuntimeAdapterDescriptor {
        name: "aider",
        workflow_delegation_allowed: true,
        cli_executable: true,
        requires_managed_gate: true,
        allowed_commands: &["aider"],
        log_mode: RuntimeAdapterLogMode::GenericJsonl,
        supports_turn_metadata: false,
        capabilities: RuntimeCapabilitySet {
            streaming_events: true,
            pre_action_interception: PreActionInterceptionMode::None,
            native_resume: false,
            active_cancel: true,
            subagent_grant_attenuation: false,
            structured_output: false,
            supports_remote_computer: true,
        },
    },
    RuntimeAdapterDescriptor {
        name: "hosted",
        workflow_delegation_allowed: true,
        cli_executable: false,
        requires_managed_gate: true,
        allowed_commands: &[],
        log_mode: RuntimeAdapterLogMode::Stdout,
        supports_turn_metadata: false,
        capabilities: RuntimeCapabilitySet {
            streaming_events: false,
            pre_action_interception: PreActionInterceptionMode::None,
            native_resume: false,
            active_cancel: false,
            subagent_grant_attenuation: false,
            structured_output: false,
            supports_remote_computer: false,
        },
    },
    RuntimeAdapterDescriptor {
        name: "agent_cli",
        workflow_delegation_allowed: false,
        cli_executable: true,
        requires_managed_gate: false,
        allowed_commands: &[],
        log_mode: RuntimeAdapterLogMode::Stdout,
        supports_turn_metadata: false,
        capabilities: RuntimeCapabilitySet {
            streaming_events: false,
            pre_action_interception: PreActionInterceptionMode::None,
            native_resume: false,
            active_cancel: true,
            subagent_grant_attenuation: false,
            structured_output: false,
            supports_remote_computer: true,
        },
    },
];

pub(crate) struct RuntimeAdapterRegistry;

impl RuntimeAdapterRegistry {
    pub(crate) fn descriptor(name: &str) -> Option<&'static RuntimeAdapterDescriptor> {
        let normalized = name.trim().to_ascii_lowercase();
        RUNTIME_ADAPTER_REGISTRY
            .iter()
            .find(|descriptor| descriptor.name == normalized)
    }

    pub(crate) fn workflow_adapter_descriptor(
        name: &str,
    ) -> Result<&'static RuntimeAdapterDescriptor, AppError> {
        let normalized = name.trim().to_ascii_lowercase();
        RUNTIME_ADAPTER_REGISTRY
            .iter()
            .find(|descriptor| {
                descriptor.workflow_delegation_allowed && descriptor.name == normalized
            })
            .ok_or_else(|| {
                AppError::bad_request(
                    "runtime_adapter must be codex_app_server, codex_cli, claude_code, pi, grok_cli, sdk_program, gemini, opencode, aider, or hosted",
                )
            })
    }

    pub(crate) fn supported_profile_types() -> Vec<&'static str> {
        RUNTIME_ADAPTER_REGISTRY
            .iter()
            .map(|descriptor| descriptor.name)
            .collect()
    }

    pub(crate) fn catalog() -> Vec<RuntimeAdapterCatalogEntry> {
        RUNTIME_ADAPTER_REGISTRY
            .iter()
            .map(|descriptor| RuntimeAdapterCatalogEntry {
                name: descriptor.name.to_string(),
                workflow_delegation_allowed: descriptor.workflow_delegation_allowed,
                cli_executable: descriptor.cli_executable,
                requires_managed_gate: descriptor.requires_managed_gate,
                allowed_commands: descriptor
                    .allowed_commands
                    .iter()
                    .map(|command| (*command).to_string())
                    .collect(),
                log_mode: descriptor.log_mode.as_str().to_string(),
                supports_turn_metadata: descriptor.supports_turn_metadata,
                capabilities: descriptor.capabilities,
            })
            .collect()
    }

    pub(crate) fn is_cli_executable(runtime_type: &str) -> bool {
        Self::descriptor(runtime_type).is_some_and(|descriptor| descriptor.cli_executable)
    }

    pub(crate) fn requires_managed_gate(runtime_type: &str) -> bool {
        Self::descriptor(runtime_type).is_some_and(|descriptor| descriptor.requires_managed_gate)
    }

    pub(crate) fn allowed_commands(runtime_type: &str) -> Vec<&'static str> {
        Self::descriptor(runtime_type)
            .map(|descriptor| descriptor.allowed_commands.to_vec())
            .unwrap_or_default()
    }

    pub(crate) fn log_mode(runtime_type: &str) -> RuntimeAdapterLogMode {
        Self::descriptor(runtime_type)
            .map(|descriptor| descriptor.log_mode)
            .unwrap_or(RuntimeAdapterLogMode::Stdout)
    }

    pub(crate) fn supports_turn_metadata(runtime_type: &str) -> bool {
        Self::descriptor(runtime_type).is_some_and(|descriptor| descriptor.supports_turn_metadata)
    }

    pub(crate) fn inferred_env_profile_runtime_type(profile: &str) -> String {
        Self::descriptor(profile)
            .filter(|descriptor| descriptor.cli_executable)
            .map(|descriptor| descriptor.name.to_string())
            .unwrap_or_else(|| "agent_cli".to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum DelegationStatus {
    Submitted,
    Running,
    WaitingApproval,
    Resumable,
    CancelRequested,
    Cancelled,
    Completed,
    Failed,
    OutcomeUnknown,
}

impl DelegationStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Submitted => "submitted",
            Self::Running => "running",
            Self::WaitingApproval => "waiting_approval",
            Self::Resumable => "resumable",
            Self::CancelRequested => "cancel_requested",
            Self::Cancelled => "cancelled",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::OutcomeUnknown => "outcome_unknown",
        }
    }

    #[allow(dead_code)]
    pub(crate) fn parse(value: &str) -> Result<Self, AppError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "submitted" => Ok(Self::Submitted),
            "running" => Ok(Self::Running),
            "waiting_approval" => Ok(Self::WaitingApproval),
            "resumable" => Ok(Self::Resumable),
            "cancel_requested" => Ok(Self::CancelRequested),
            "cancelled" | "canceled" => Ok(Self::Cancelled),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "outcome_unknown" => Ok(Self::OutcomeUnknown),
            other => Err(AppError::bad_request(format!(
                "unsupported delegation_status: {other}"
            ))),
        }
    }
}

#[derive(Clone)]
pub(crate) struct RuntimeBridgeCredentials {
    pub(crate) token_id: Uuid,
    pub(crate) bearer_token: String,
    pub(crate) bridge_url: String,
    pub(crate) mcp_endpoint_url: String,
    pub(crate) subgrant_endpoint_url: String,
    pub(crate) events_endpoint_url: String,
    pub(crate) expires_at: DateTime<Utc>,
}

impl fmt::Debug for RuntimeBridgeCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeBridgeCredentials")
            .field("token_id", &self.token_id)
            .field("bearer_token", &"[REDACTED]")
            .field("bridge_url", &self.bridge_url)
            .field("mcp_endpoint_url", &self.mcp_endpoint_url)
            .field("subgrant_endpoint_url", &self.subgrant_endpoint_url)
            .field("events_endpoint_url", &self.events_endpoint_url)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct AdapterExecutionContext {
    pub(crate) workflow_run_id: Uuid,
    pub(crate) workflow_step_run_id: Uuid,
    pub(crate) session_id: Uuid,
    pub(crate) task_grant_id: Uuid,
    pub(crate) context_packet_id: Uuid,
    pub(crate) attempt_id: Uuid,
    pub(crate) worker_id: String,
    pub(crate) runtime_mode: Option<String>,
    pub(crate) capability_contract: RuntimeCapabilityContract,
    pub(crate) event_ingestion_policy: EventIngestionPolicy,
    pub(crate) bridge: Option<RuntimeBridgeCredentials>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum InboundRuntimeEvent {
    UserMessage {
        event_seq: i64,
        content: Value,
    },
    ApprovalDecision {
        event_seq: i64,
        approval_id: Uuid,
        tool_call_id: Option<Uuid>,
        decision: String,
    },
    ToolResult {
        event_seq: i64,
        tool_call_id: Uuid,
        tool_name: String,
        succeeded: bool,
        content: Value,
    },
    BusinessEvent {
        event_seq: i64,
        event_type: String,
        payload: Value,
    },
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct AdapterStartRequest {
    pub(crate) profile: String,
    pub(crate) prompt: String,
    pub(crate) extra_args: Vec<String>,
    pub(crate) timeout_seconds: Option<u64>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct AdapterResumeRequest {
    pub(crate) profile: String,
    pub(crate) external_run_ref: Option<String>,
    pub(crate) resume_cursor: Option<String>,
    pub(crate) delta_events: Vec<InboundRuntimeEvent>,
    pub(crate) degraded_rehydrate: bool,
    pub(crate) rehydrate_prompt: Option<String>,
    pub(crate) extra_args: Vec<String>,
    pub(crate) timeout_seconds: Option<u64>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct RuntimeAdapterStreamUpdate {
    pub(crate) external_run_ref: Option<String>,
    pub(crate) cursor: String,
}

#[async_trait]
#[allow(dead_code)]
pub(crate) trait RuntimeEventSink: Send + Sync {
    async fn record_progress(&self, update: RuntimeAdapterStreamUpdate) -> Result<(), AppError>;
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) enum AdapterTurnOutcome {
    Running {
        external_run_ref: Option<String>,
        cursor: Option<String>,
        output_payload: Value,
    },
    WaitingApproval {
        external_run_ref: Option<String>,
        cursor: Option<String>,
        approval_ids: Vec<Uuid>,
        tool_call_ids: Vec<Uuid>,
        resume_after_event_seq: i64,
        reason: String,
    },
    Completed {
        external_run_ref: Option<String>,
        cursor: Option<String>,
        output_payload: Value,
    },
    Cancelled {
        external_run_ref: Option<String>,
        cursor: Option<String>,
        reason: String,
    },
    Failed {
        external_run_ref: Option<String>,
        cursor: Option<String>,
        reason: String,
        output_payload: Option<Value>,
    },
    OutcomeUnknown {
        external_run_ref: Option<String>,
        cursor: Option<String>,
        reason: String,
        output_payload: Option<Value>,
    },
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct AdapterCancelOutcome {
    pub(crate) acknowledged: bool,
    pub(crate) remote_state: String,
}

#[async_trait]
#[allow(dead_code)]
pub(crate) trait RuntimeAdapter: Send + Sync {
    fn name(&self) -> &'static str;
    fn capabilities(&self) -> RuntimeCapabilitySet;

    async fn start(
        &self,
        state: &AppState,
        ctx: &AdapterExecutionContext,
        req: AdapterStartRequest,
        sink: &dyn RuntimeEventSink,
        cancel_rx: watch::Receiver<bool>,
    ) -> Result<AdapterTurnOutcome, AppError>;

    async fn resume(
        &self,
        state: &AppState,
        ctx: &AdapterExecutionContext,
        req: AdapterResumeRequest,
        sink: &dyn RuntimeEventSink,
        cancel_rx: watch::Receiver<bool>,
    ) -> Result<AdapterTurnOutcome, AppError>;

    async fn cancel(
        &self,
        state: &AppState,
        ctx: &AdapterExecutionContext,
        external_run_ref: Option<&str>,
        reason: &str,
    ) -> Result<AdapterCancelOutcome, AppError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn capability_contract_preserves_legacy_keys_and_enforces_requirements() {
        let contract = RuntimeCapabilityContract::from_value(&json!({
            "max_parallel_agents": 16,
            "allowed_tools": ["file.read"],
            "timeout_seconds": 120,
            "require_streaming_events": true,
            "require_native_resume": true,
            "require_active_cancel": true
        }))
        .expect("valid capability contract");
        assert_eq!(contract.timeout_seconds, Some(120));

        let claude = RuntimeAdapterRegistry::workflow_adapter_descriptor("claude_code")
            .expect("claude_code descriptor");
        contract
            .validate_against(claude.name, &claude.capabilities)
            .expect("claude_code satisfies streaming/resume/cancel");

        let gemini = RuntimeAdapterRegistry::workflow_adapter_descriptor("gemini")
            .expect("gemini descriptor");
        let err = contract
            .validate_against(gemini.name, &gemini.capabilities)
            .expect_err("gemini lacks native_resume");
        assert!(err.message.contains("native_resume"));

        let pre_action_contract = RuntimeCapabilityContract::from_value(&json!({
            "require_pre_action_interception": true,
            "require_subagent_grant_attenuation": true,
            "min_interception_mode": "mcp_bridge"
        }))
        .expect("pre-action contract");
        pre_action_contract
            .validate_against(claude.name, &claude.capabilities)
            .expect(
                "claude_code satisfies McpBridge pre-action interception & subgrant attenuation",
            );
        let err = pre_action_contract
            .validate_against(gemini.name, &gemini.capabilities)
            .expect_err("gemini lacks pre-action interception and subgrant attenuation");
        assert!(err.message.contains("pre_action_interception"));

        let native_hook_contract = RuntimeCapabilityContract::from_value(&json!({
            "min_interception_mode": "native_hook"
        }))
        .expect("native_hook contract");
        let err = native_hook_contract
            .validate_against(claude.name, &claude.capabilities)
            .expect_err("claude_code uses mcp_bridge, not native_hook");
        assert!(err.message.contains("min_interception_mode"));

        let pi = RuntimeAdapterRegistry::workflow_adapter_descriptor("pi").expect("pi descriptor");
        assert_eq!(pi.log_mode, RuntimeAdapterLogMode::PiRpcJsonl);
        assert!(pi.supports_turn_metadata);
        contract
            .validate_against(pi.name, &pi.capabilities)
            .expect("pi satisfies streaming/resume/cancel");
        pre_action_contract
            .validate_against(pi.name, &pi.capabilities)
            .expect("pi satisfies McpBridge pre-action interception & subgrant attenuation");
        let err = native_hook_contract
            .validate_against(pi.name, &pi.capabilities)
            .expect_err("pi uses mcp_bridge, not native_hook");
        assert!(err.message.contains("min_interception_mode"));
    }

    #[test]
    fn capability_contract_rejects_malformed_types_fail_closed() {
        let err = RuntimeCapabilityContract::from_value(&json!({
            "require_streaming_events": "yes"
        }))
        .expect_err("string boolean must be rejected");
        assert!(
            err.message
                .contains("invalid runtime_capability_contract field type")
        );
    }

    #[test]
    fn event_ingestion_policy_controls_raw_and_normalized_flags() {
        assert!(EventIngestionPolicy::Normalized.records_raw_events());
        assert!(EventIngestionPolicy::Normalized.records_normalized_turn_metadata());

        assert!(EventIngestionPolicy::RawOnly.records_raw_events());
        assert!(!EventIngestionPolicy::RawOnly.records_normalized_turn_metadata());

        assert!(!EventIngestionPolicy::Disabled.records_raw_events());
        assert!(!EventIngestionPolicy::Disabled.records_normalized_turn_metadata());
    }
}
