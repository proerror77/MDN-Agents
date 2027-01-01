use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, Command};
use tokio::sync::watch;
use uuid::Uuid;

use crate::{
    AppError, AppState,
    execution::{
        AgentCliProfileConfig, AgentCliProfileConfigSource, ProcessGroupGuard, RuntimeAdapterEvent,
        RuntimeAdapterTurnRecording, agent_cli_cancel_grace_period,
        agent_cli_profile_config_for_session, execution_output_limit_bytes,
        normalize_agent_cli_profile, record_runtime_adapter_turn_metadata,
        redact_runtime_adapter_event, runtime_adapter_event_limit, runtime_adapter_event_type,
        runtime_adapter_external_run_ref, strip_platform_secrets_from_command, truncate_output,
    },
    handlers::runtime_bridge::scoped_bridge_tools_for_session_grant,
    process_control::{configure_process_group, signal_process_group_term},
    runtime_adapter::{
        AdapterCancelOutcome, AdapterExecutionContext, AdapterResumeRequest, AdapterStartRequest,
        AdapterTurnOutcome, RuntimeAdapter, RuntimeAdapterLogMode, RuntimeAdapterRegistry,
        RuntimeAdapterStreamUpdate, RuntimeCapabilitySet, RuntimeEventSink,
    },
    workflow_step_execution::{bridge_env_vars_for_context, format_resume_delta_prompt},
};

const PI_RPC_SWITCH_SESSION_CMD_ID: &str = "mf-switch-1";
const PI_RPC_GET_STATE_CMD_ID: &str = "mf-get-state-1";
const PI_RPC_PROMPT_CMD_ID: &str = "mf-prompt-1";
const PI_RPC_ABORT_CMD_ID: &str = "mf-abort-1";

pub(crate) struct PiRpcRuntimeAdapter;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PiRpcPhase {
    AwaitingSwitchSession,
    AwaitingGetState,
    AwaitingPromptCompletion,
    Done,
}

struct PiRpcRunRequest {
    profile: String,
    prompt: String,
    extra_args: Vec<String>,
    timeout_seconds: Option<u64>,
    resume_session_ref: Option<String>,
    resume_cursor: Option<String>,
    is_resume: bool,
    degraded_rehydrate: bool,
    delta_event_count: usize,
    extra_env: Vec<(String, String)>,
}

fn args_specify_mode_flag(args: &[String]) -> bool {
    args.iter()
        .any(|arg| arg == "--mode" || arg.starts_with("--mode="))
}

fn args_specify_flag(args: &[String], long_flag: &str, short_flag: &str) -> bool {
    args.iter().any(|arg| arg == long_flag || arg == short_flag)
}

/// Fail closed if profile or request arguments attempt to re-enable Pi's built-in tools
/// (`read`, `write`, `edit`, `bash`) or load unvetted extensions outside the Forge Governance Bridge.
fn validate_pi_governed_args(args: &[String]) -> Result<(), AppError> {
    for arg in args {
        let lower = arg.trim().to_ascii_lowercase();
        let forbidden_tool_override = lower == "--tools"
            || lower == "-t"
            || lower.starts_with("--tools=")
            || lower == "--allow-builtin-tools";
        let forbidden_extension_override =
            lower == "--extension" || lower == "-e" || lower.starts_with("--extension=");
        if forbidden_tool_override || forbidden_extension_override {
            return Err(AppError::bad_request(format!(
                "pi governed runtime forbids argument '{arg}' overriding --no-tools/--no-extensions governance boundary"
            )));
        }
    }
    Ok(())
}

struct EphemeralPiBridgeExtensionGuard {
    dir: PathBuf,
    extension_path: PathBuf,
}

impl Drop for EphemeralPiBridgeExtensionGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Render and persist a per-attempt Pi extension mounting ONLY the dynamically scoped
/// `AgentVersion ∩ TaskGrant` Forge Governance Bridge tools and installing a fail-closed
/// `tool_call` allowlist guard. Contains ZERO raw bridge tokens or platform secrets;
/// credentials are read from `MDN_AGENTS_BRIDGE_TOKEN` / `MDN_AGENTS_BRIDGE_MCP_URL` at runtime.
fn write_ephemeral_pi_bridge_extension(
    attempt_id: Uuid,
    scoped_tools: &[Value],
) -> Result<EphemeralPiBridgeExtensionGuard, AppError> {
    let dir = std::env::temp_dir().join(format!(
        "mdn-agents-pi-bridge-ext-{attempt_id}-{}",
        Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }
    let extension_path = dir.join("mdn-agents-bridge-extension.mjs");
    let tools_json = serde_json::to_string_pretty(scoped_tools).map_err(|error| {
        AppError::internal(format!(
            "failed to serialize scoped Pi bridge tools: {error}"
        ))
    })?;
    let source = format!(
        r#"// Auto-generated per-attempt MDN Agents Governance Bridge extension for Pi (--mode rpc).
// Contains zero credentials; reads MDN_AGENTS_BRIDGE_MCP_URL & MDN_AGENTS_BRIDGE_TOKEN from env.
const SCOPED_TOOLS = {tools_json};
const ALLOWED_TOOL_NAMES = new Set(SCOPED_TOOLS.map((t) => t.name));

async function invokeForgeBridge(toolName, toolCallId, params) {{
  const mcpUrl = process.env.MDN_AGENTS_BRIDGE_MCP_URL;
  const token = process.env.MDN_AGENTS_BRIDGE_TOKEN;
  if (!mcpUrl || !token) {{
    return {{
      content: [{{ type: "text", text: "MDN Agents bridge credentials unavailable" }}],
      isError: true,
    }};
  }}
  const payload = {{
    jsonrpc: "2.0",
    id: toolCallId || `pi-${{Date.now()}}`,
    method: "tools/call",
    params: {{
      name: toolName,
      arguments: params && typeof params === "object" ? params : {{}},
      _meta: {{ idempotency_key: toolCallId || `pi-${{toolName}}-${{Date.now()}}` }},
    }},
  }};
  const response = await fetch(mcpUrl, {{
    method: "POST",
    headers: {{
      "Content-Type": "application/json",
      Authorization: `Bearer ${{token}}`,
    }},
    body: JSON.stringify(payload),
  }});
  const text = await response.text();
  if (!response.ok) {{
    return {{
      content: [{{ type: "text", text: `Forge bridge HTTP ${{response.status}}: ${{text}}` }}],
      isError: true,
    }};
  }}
  const parsed = JSON.parse(text);
  if (parsed.error) {{
    return {{
      content: [{{ type: "text", text: JSON.stringify(parsed.error) }}],
      isError: true,
    }};
  }}
  const result = parsed.result || {{}};
  return {{
    content: Array.isArray(result.content)
      ? result.content
      : [{{ type: "text", text: JSON.stringify(result.structuredContent ?? result) }}],
    details: result.structuredContent,
    isError: Boolean(result.isError),
  }};
}}

export default function mdn-agentsGovernanceBridgeExtension(pi) {{
  // Defense-in-depth: block any tool call outside the scoped Forge TaskGrant manifest.
  if (typeof pi.on === "function") {{
    pi.on("tool_call", async (event) => {{
      if (!ALLOWED_TOOL_NAMES.has(event?.toolName)) {{
        return {{
          block: true,
          reason: `Tool '${{event?.toolName ?? "unknown"}}' is blocked by MDN Agents TaskGrant governance boundary`,
        }};
      }}
      return undefined;
    }});
  }}
  for (const tool of SCOPED_TOOLS) {{
    pi.registerTool({{
      name: tool.name,
      label: tool.name,
      description: tool.description || `MDN Agents governed tool ${{tool.name}}`,
      parameters: tool.inputSchema || {{ type: "object", properties: {{}}, additionalProperties: true }},
      async execute(toolCallId, params) {{
        return invokeForgeBridge(tool.name, toolCallId, params);
      }},
    }});
  }}
}}
"#
    );
    std::fs::write(&extension_path, source)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&extension_path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(EphemeralPiBridgeExtensionGuard {
        dir,
        extension_path,
    })
}

async fn write_pi_rpc_command(stdin: &mut ChildStdin, frame: &Value) -> Result<(), std::io::Error> {
    let mut line = serde_json::to_string(frame).unwrap_or_else(|_| "{}".to_string());
    line.push('\n');
    stdin.write_all(line.as_bytes()).await?;
    stdin.flush().await
}

fn is_matching_rpc_response(event: &Value, expected_id: &str, expected_command: &str) -> bool {
    if event.get("type").and_then(Value::as_str) != Some("response") {
        return false;
    }
    if let Some(id) = event.get("id").and_then(Value::as_str) {
        return id == expected_id;
    }
    event.get("command").and_then(Value::as_str) == Some(expected_command)
}

fn rpc_response_error_message(event: &Value) -> Option<String> {
    if event.get("success").and_then(Value::as_bool) == Some(false) {
        Some(
            event
                .get("error")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| "pi RPC command returned success=false".to_string()),
        )
    } else {
        None
    }
}

fn pi_agent_end_error_message(event: &Value) -> Option<String> {
    let messages = event.get("messages").and_then(Value::as_array)?;
    for message in messages.iter().rev() {
        if message.get("role").and_then(Value::as_str) == Some("assistant") {
            let stop_reason = message.get("stopReason").and_then(Value::as_str);
            let err_msg = message
                .get("errorMessage")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if stop_reason == Some("error") || err_msg.is_some() {
                return Some(
                    err_msg
                        .unwrap_or("pi agent_end reported stopReason=error")
                        .to_string(),
                );
            }
            return None;
        }
    }
    None
}

async fn wait_for_cancel(cancel_rx: &mut watch::Receiver<bool>) {
    loop {
        if *cancel_rx.borrow() {
            return;
        }
        if cancel_rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

pub(crate) fn pi_rpc_profile_args(
    config: &AgentCliProfileConfig,
    profile: &str,
    extra_args: &[String],
) -> Result<Vec<String>, AppError> {
    if config.remote_computer_required {
        return Err(AppError::bad_request(format!(
            "agent runtime profile requires Remote Computer execution: {profile}"
        )));
    }
    let mut args = config.args.clone();
    args.extend_from_slice(extra_args);
    validate_pi_governed_args(&args)?;
    Ok(args)
}

async fn run_pi_rpc_turn(
    state: &AppState,
    ctx: &AdapterExecutionContext,
    req: PiRpcRunRequest,
    sink: &dyn RuntimeEventSink,
    mut cancel_rx: watch::Receiver<bool>,
) -> Result<AdapterTurnOutcome, AppError> {
    let profile = normalize_agent_cli_profile(&req.profile)?;
    let config =
        agent_cli_profile_config_for_session(state, ctx.session_id, Some(&profile), Some("pi"))
            .await
            .map_err(AppError::with_known_execution_outcome)?;
    let runtime_type = config.runtime_type.clone();
    let effective_args = pi_rpc_profile_args(&config, &profile, &req.extra_args)?;
    if ctx.bridge.is_none() {
        return Err(AppError::bad_request(
            "pi runtime adapter requires Forge Governance Bridge credentials before launch",
        ));
    }
    crate::budget_ledger_runtime::enforce_external_runtime_budget_gate(
        state,
        ctx.session_id,
        &runtime_type,
        None,
    )
    .await?;

    let task_grant = state.get_task_grant(ctx.task_grant_id).await?;
    let scoped_tools =
        scoped_bridge_tools_for_session_grant(state, ctx.session_id, &task_grant).await?;
    let pi_bridge_extension = write_ephemeral_pi_bridge_extension(ctx.attempt_id, &scoped_tools)?;

    let workspace = state.workspace_root.join(ctx.session_id.to_string());
    tokio::fs::create_dir_all(&workspace).await?;

    state
        .append_event(
            "tool",
            None,
            ctx.session_id,
            "agent_cli.task.started",
            json!({
                "profile": profile,
                "runtime_type": runtime_type,
                "protocol": "pi_rpc",
                "resumed": req.is_resume,
                "governed_tool_count": scoped_tools.len(),
                "native_tools_disabled": true,
                "task": &req.prompt,
                "workspace": workspace,
                "runner": "pi-rpc"
            }),
        )
        .await?;

    let mut command = Command::new(&config.command);
    configure_process_group(&mut command);
    command.kill_on_drop(true);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.current_dir(&workspace);

    if !args_specify_mode_flag(&effective_args) {
        command.arg("--mode").arg("rpc");
    }
    // Physically disable Pi's built-in tools (read/write/edit/bash) and auto-discovered extensions,
    // mounting ONLY the dynamically generated Forge Governance Bridge extension.
    if !args_specify_flag(&effective_args, "--no-tools", "-nt") {
        command.arg("--no-tools");
    }
    if !args_specify_flag(&effective_args, "--no-extensions", "-ne") {
        command.arg("--no-extensions");
    }
    command
        .arg("--extension")
        .arg(&pi_bridge_extension.extension_path);
    for arg in &effective_args {
        command.arg(arg);
    }

    command.env("MDN_AGENTS_AGENT_CLI_PROFILE", &profile);
    command.env("MDN_AGENTS_RUNTIME_PROTOCOL", "pi_rpc");
    for (key, value) in &config.env {
        command.env(key, value);
    }
    let mut inputs = crate::cli_input::CliInputs::default();
    let timeout_seconds = req
        .timeout_seconds
        .or(config.timeout_seconds)
        .unwrap_or(180)
        .clamp(1, 900);
    let deadline = tokio::time::sleep(Duration::from_secs(timeout_seconds));
    tokio::pin!(deadline);
    let prepare = async {
        inputs
            .attach_env(
                &mut command,
                &workspace,
                crate::cli_input::TASK_ENV,
                &req.prompt,
            )
            .await?;
        for (key, value) in &req.extra_env {
            if key == crate::cli_input::DELTA_ENV {
                inputs
                    .attach_env(&mut command, &workspace, key, value)
                    .await?;
            } else {
                command.env(key, value);
            }
        }
        Ok::<_, AppError>(())
    };
    tokio::select! {
        biased;
        _ = wait_for_cancel(&mut cancel_rx) => return Ok(AdapterTurnOutcome::Cancelled {
            external_run_ref: req.resume_session_ref, cursor: req.resume_cursor, reason: "Pi RPC cancelled before launch".into(),
        }),
        _ = &mut deadline => return Err(AppError::bad_request("Pi RPC input preparation timed out")),
        result = prepare => result?,
    }
    // Strip platform secrets last so neither host env nor profile env can leak them.
    strip_platform_secrets_from_command(&mut command);

    let cancel_grace_period = agent_cli_cancel_grace_period();

    let mut child = command.spawn()?;
    let process_group_id = child.id();
    let mut process_guard = ProcessGroupGuard::new(process_group_id);
    let mut stdin_pipe = child
        .stdin
        .take()
        .ok_or_else(|| AppError::internal("pi RPC stdin pipe unavailable"))?;
    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| AppError::internal("pi RPC stdout pipe unavailable"))?;
    let stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| AppError::internal("pi RPC stderr pipe unavailable"))?;

    let stderr_task = tokio::spawn(async move {
        let mut reader = stderr_pipe;
        let mut buf = Vec::new();
        let _ = reader.read_to_end(&mut buf).await;
        String::from_utf8_lossy(&buf).to_string()
    });

    let event_limit = runtime_adapter_event_limit();
    let parse_limit = event_limit.saturating_add(1);
    let mut stdout_reader = BufReader::new(stdout_pipe);
    let mut raw_line = Vec::new();
    let mut stdout_full = String::new();
    let mut adapter_events = Vec::new();
    let mut parsed_event_count = 0usize;
    let mut truncation_recorded = false;
    let mut external_run_ref: Option<String> = req.resume_session_ref.clone();
    let mut latest_cursor: Option<String> = None;
    let mut rpc_error: Option<String> = None;
    let mut stdin_open = true;

    let mut cancelled = *cancel_rx.borrow();
    let mut timed_out = false;
    let mut pipe_broken = false;

    let mut phase = if !cancelled {
        if let Some(session_ref) = req
            .resume_session_ref
            .as_deref()
            .filter(|_| req.is_resume && !req.degraded_rehydrate)
        {
            let switch_cmd = json!({
                "id": PI_RPC_SWITCH_SESSION_CMD_ID,
                "type": "switch_session",
                "sessionPath": session_ref
            });
            tokio::select! {
                biased;
                _ = wait_for_cancel(&mut cancel_rx) => {
                    cancelled = true;
                    PiRpcPhase::Done
                }
                _ = &mut deadline => {
                    timed_out = true;
                    PiRpcPhase::Done
                }
                res = write_pi_rpc_command(&mut stdin_pipe, &switch_cmd) => {
                    if res.is_err() {
                        pipe_broken = true;
                        rpc_error = Some("pi RPC stdin closed while sending switch_session".to_string());
                        PiRpcPhase::Done
                    } else {
                        PiRpcPhase::AwaitingSwitchSession
                    }
                }
            }
        } else {
            let get_state_cmd = json!({
                "id": PI_RPC_GET_STATE_CMD_ID,
                "type": "get_state"
            });
            tokio::select! {
                biased;
                _ = wait_for_cancel(&mut cancel_rx) => {
                    cancelled = true;
                    PiRpcPhase::Done
                }
                _ = &mut deadline => {
                    timed_out = true;
                    PiRpcPhase::Done
                }
                res = write_pi_rpc_command(&mut stdin_pipe, &get_state_cmd) => {
                    if res.is_err() {
                        pipe_broken = true;
                        rpc_error = Some("pi RPC stdin closed while sending get_state".to_string());
                        PiRpcPhase::Done
                    } else {
                        PiRpcPhase::AwaitingGetState
                    }
                }
            }
        }
    } else {
        PiRpcPhase::Done
    };

    let mut stdin_holder = if pipe_broken { None } else { Some(stdin_pipe) };
    if pipe_broken {
        stdin_open = false;
    }

    while !cancelled && !timed_out && phase != PiRpcPhase::Done {
        raw_line.clear();
        let read_result = tokio::select! {
            biased;
            _ = wait_for_cancel(&mut cancel_rx) => {
                cancelled = true;
                break;
            }
            _ = &mut deadline => {
                timed_out = true;
                break;
            }
            bytes = stdout_reader.read_until(b'\n', &mut raw_line) => bytes,
        };

        let bytes_read = match read_result {
            Ok(0) => break,
            Ok(n) => n,
            Err(error) => return Err(error.into()),
        };
        let _ = bytes_read;

        let line = String::from_utf8_lossy(&raw_line);
        stdout_full.push_str(&line);

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(raw_event) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let event = redact_runtime_adapter_event(raw_event);
        let adapter_event_type = runtime_adapter_event_type(&event);
        let event_index = parsed_event_count;
        parsed_event_count += 1;

        if let Some(found_ref) = runtime_adapter_external_run_ref(&adapter_event_type, &event)
            && (external_run_ref.is_none() || adapter_event_type == "response")
        {
            external_run_ref = Some(found_ref);
        }
        let cursor = format!("event:{parsed_event_count}");
        latest_cursor = Some(cursor.clone());

        if adapter_events.len() < parse_limit {
            adapter_events.push(RuntimeAdapterEvent {
                index: event_index,
                adapter_event_type: adapter_event_type.clone(),
                event: event.clone(),
            });
        }

        if ctx.event_ingestion_policy.records_raw_events() {
            if event_index < event_limit {
                state
                    .append_event(
                        "runtime_adapter",
                        None,
                        ctx.session_id,
                        "runtime_adapter.event",
                        json!({
                            "profile": profile,
                            "runtime_type": &runtime_type,
                            "log_mode": RuntimeAdapterLogMode::PiRpcJsonl.as_str(),
                            "adapter_event_type": &adapter_event_type,
                            "event_index": event_index,
                            "event": &event,
                        }),
                    )
                    .await?;
            } else if !truncation_recorded {
                truncation_recorded = true;
                state
                    .append_event(
                        "runtime_adapter",
                        None,
                        ctx.session_id,
                        "runtime_adapter.events_truncated",
                        json!({
                            "profile": profile,
                            "runtime_type": &runtime_type,
                            "log_mode": RuntimeAdapterLogMode::PiRpcJsonl.as_str(),
                            "event_count": parsed_event_count,
                            "recorded_event_count": event_limit,
                        }),
                    )
                    .await?;
            }
        }

        sink.record_progress(RuntimeAdapterStreamUpdate {
            external_run_ref: external_run_ref.clone(),
            cursor,
        })
        .await?;

        match phase {
            PiRpcPhase::AwaitingSwitchSession => {
                if is_matching_rpc_response(&event, PI_RPC_SWITCH_SESSION_CMD_ID, "switch_session")
                {
                    if let Some(err_msg) = rpc_response_error_message(&event) {
                        rpc_error = Some(err_msg);
                        phase = PiRpcPhase::Done;
                    } else if event
                        .get("data")
                        .and_then(|d| d.get("cancelled"))
                        .and_then(Value::as_bool)
                        == Some(true)
                    {
                        rpc_error = Some("pi RPC switch_session was cancelled".to_string());
                        phase = PiRpcPhase::Done;
                    } else if let Some(stdin) = stdin_holder.as_mut() {
                        let get_state_cmd = json!({
                            "id": PI_RPC_GET_STATE_CMD_ID,
                            "type": "get_state"
                        });
                        tokio::select! {
                            biased;
                            _ = wait_for_cancel(&mut cancel_rx) => {
                                cancelled = true;
                                phase = PiRpcPhase::Done;
                            }
                            _ = &mut deadline => {
                                timed_out = true;
                                phase = PiRpcPhase::Done;
                            }
                            res = write_pi_rpc_command(stdin, &get_state_cmd) => {
                                if res.is_err() {
                                    pipe_broken = true;
                                    rpc_error = Some("pi RPC stdin closed while sending get_state".to_string());
                                    phase = PiRpcPhase::Done;
                                } else {
                                    phase = PiRpcPhase::AwaitingGetState;
                                }
                            }
                        }
                    }
                }
            }
            PiRpcPhase::AwaitingGetState => {
                if is_matching_rpc_response(&event, PI_RPC_GET_STATE_CMD_ID, "get_state") {
                    if let Some(err_msg) = rpc_response_error_message(&event) {
                        rpc_error = Some(err_msg);
                        phase = PiRpcPhase::Done;
                    } else if let Some(stdin) = stdin_holder.as_mut() {
                        let prompt_cmd = json!({
                            "id": PI_RPC_PROMPT_CMD_ID,
                            "type": "prompt",
                            "message": &req.prompt
                        });
                        tokio::select! {
                            biased;
                            _ = wait_for_cancel(&mut cancel_rx) => {
                                cancelled = true;
                                phase = PiRpcPhase::Done;
                            }
                            _ = &mut deadline => {
                                timed_out = true;
                                phase = PiRpcPhase::Done;
                            }
                            res = write_pi_rpc_command(stdin, &prompt_cmd) => {
                                if res.is_err() {
                                    pipe_broken = true;
                                    rpc_error = Some("pi RPC stdin closed while sending prompt".to_string());
                                    phase = PiRpcPhase::Done;
                                } else {
                                    phase = PiRpcPhase::AwaitingPromptCompletion;
                                }
                            }
                        }
                    }
                }
            }
            PiRpcPhase::AwaitingPromptCompletion => {
                if is_matching_rpc_response(&event, PI_RPC_PROMPT_CMD_ID, "prompt") {
                    if let Some(err_msg) = rpc_response_error_message(&event) {
                        rpc_error = Some(err_msg);
                        phase = PiRpcPhase::Done;
                    }
                } else if adapter_event_type == "agent_end" {
                    if let Some(error_msg) = pi_agent_end_error_message(&event) {
                        rpc_error = Some(error_msg);
                    }
                    // Close stdin EOF so the Pi RPC subprocess exits cleanly.
                    stdin_holder = None;
                    stdin_open = false;
                    phase = PiRpcPhase::Done;
                }
            }
            PiRpcPhase::Done => {}
        }
    }

    if !cancelled && !timed_out && rpc_error.is_none() {
        match phase {
            PiRpcPhase::AwaitingSwitchSession | PiRpcPhase::AwaitingGetState => {
                rpc_error = Some(format!(
                    "pi RPC subprocess exited before completing {phase:?} handshake"
                ));
            }
            PiRpcPhase::AwaitingPromptCompletion => {
                let suspended_for_approval = state
                    .get_workflow_step_run(ctx.workflow_step_run_id)
                    .await
                    .ok()
                    .is_some_and(|step| step.status == "waiting_approval");
                if !suspended_for_approval {
                    rpc_error = Some(
                        "pi RPC subprocess exited before emitting agent_end completion event"
                            .to_string(),
                    );
                }
            }
            PiRpcPhase::Done => {}
        }
    }

    if cancelled {
        let abort_grace = (cancel_grace_period / 2).max(Duration::from_millis(50));
        let mut abort_sent = false;
        if stdin_open && let Some(mut stdin) = stdin_holder.take() {
            let abort_cmd = json!({
                "id": PI_RPC_ABORT_CMD_ID,
                "type": "abort"
            });
            // Bound the abort write so a subprocess with a full stdin pipe cannot stall cancellation.
            if tokio::time::timeout(abort_grace, write_pi_rpc_command(&mut stdin, &abort_cmd))
                .await
                .is_ok_and(|res| res.is_ok())
            {
                abort_sent = true;
            }
            drop(stdin);
        }

        // Allow Pi to settle cleanly after protocol-level `abort` (when sent), then escalate to SIGTERM -> SIGKILL.
        let exited_on_abort = if abort_sent {
            tokio::time::timeout(abort_grace, child.wait())
                .await
                .is_ok()
        } else {
            false
        };
        if !exited_on_abort {
            if let Some(pgid) = process_group_id {
                signal_process_group_term(pgid);
            }
            let exited_on_term = tokio::time::timeout(abort_grace, child.wait())
                .await
                .is_ok();
            if !exited_on_term {
                process_guard.terminate_now();
                let _ = child.wait().await;
            }
        }
        // Always ensure no orphan descendants remain in the process group.
        process_guard.terminate_now();

        let stderr_full = tokio::time::timeout(Duration::from_secs(2), stderr_task)
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default();
        let limit = execution_output_limit_bytes();
        let stdout = truncate_output(&stdout_full, limit);
        let stderr = truncate_output(&stderr_full, limit);
        state
            .append_event(
                "tool",
                None,
                ctx.session_id,
                "agent_cli.task.cancelled",
                json!({
                    "profile": profile,
                    "runtime_type": runtime_type,
                    "protocol": "pi_rpc",
                    "abort_sent": abort_sent,
                    "stdout": stdout.text,
                    "stdout_bytes": stdout.original_bytes,
                    "stdout_truncated": stdout.truncated,
                    "stderr": stderr.text,
                    "stderr_bytes": stderr.original_bytes,
                    "stderr_truncated": stderr.truncated,
                    "runtime_adapter_event_count": adapter_events.len(),
                    "external_run_ref": external_run_ref,
                    "runtime_event_cursor": latest_cursor,
                    "runner": "pi-rpc"
                }),
            )
            .await?;
        return Ok(AdapterTurnOutcome::Cancelled {
            external_run_ref: external_run_ref.or(req.resume_session_ref),
            cursor: latest_cursor.or(req.resume_cursor),
            reason: "pi RPC execution cancelled".to_string(),
        });
    }

    // Drop stdin before waiting on child exit (handles RPC error / EOF / agent_end).
    drop(stdin_holder);

    if timed_out {
        process_guard.terminate_now();
        let _ = child.wait().await;
        let _ = tokio::time::timeout(Duration::from_secs(2), stderr_task).await;
        return Err(AppError::bad_request("pi RPC execution timed out"));
    }

    let mut status = None;
    tokio::select! {
        biased;
        _ = wait_for_cancel(&mut cancel_rx) => {
            cancelled = true;
        }
        _ = &mut deadline => {
            timed_out = true;
        }
        waited = child.wait() => {
            status = Some(waited?);
        }
    }

    if timed_out {
        process_guard.terminate_now();
        let _ = child.wait().await;
        let _ = tokio::time::timeout(Duration::from_secs(2), stderr_task).await;
        return Err(AppError::bad_request("pi RPC execution timed out"));
    }

    if cancelled {
        if let Some(pgid) = process_group_id {
            signal_process_group_term(pgid);
        }
        let waited = tokio::time::timeout(cancel_grace_period, child.wait()).await;
        if waited.is_err() {
            process_guard.terminate_now();
            let _ = child.wait().await;
        } else {
            process_guard.terminate_now();
        }
        let _ = tokio::time::timeout(Duration::from_secs(2), stderr_task).await;
        return Ok(AdapterTurnOutcome::Cancelled {
            external_run_ref: external_run_ref.or(req.resume_session_ref),
            cursor: latest_cursor.or(req.resume_cursor),
            reason: "pi RPC execution cancelled".to_string(),
        });
    }

    let status = status.ok_or_else(|| AppError::internal("pi RPC exit status missing"))?;
    process_guard.terminate_now();
    process_guard.disarm();
    let stderr_full = tokio::time::timeout(Duration::from_secs(2), stderr_task)
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();

    let turn_recording = if ctx
        .event_ingestion_policy
        .records_normalized_turn_metadata()
    {
        record_runtime_adapter_turn_metadata(
            state,
            ctx.session_id,
            &profile,
            &config,
            &adapter_events,
            &effective_args,
            None,
        )
        .await?
    } else {
        RuntimeAdapterTurnRecording::default()
    };

    let limit = execution_output_limit_bytes();
    let stdout = truncate_output(&stdout_full, limit);
    let stderr = truncate_output(&stderr_full, limit);
    let profile_source = match config.source {
        AgentCliProfileConfigSource::Managed => "managed",
        AgentCliProfileConfigSource::Environment => "environment",
    };

    let succeeded = status.success() && rpc_error.is_none() && !pipe_broken;
    let event_type = if succeeded {
        "agent_cli.task.completed"
    } else {
        "agent_cli.task.failed"
    };
    state
        .append_event(
            "tool",
            None,
            ctx.session_id,
            event_type,
            json!({
                "profile": profile,
                "profile_source": profile_source,
                "runtime_type": runtime_type,
                "protocol": "pi_rpc",
                "exit_code": status.code(),
                "rpc_error": rpc_error,
                "stdout": stdout.text,
                "stdout_bytes": stdout.original_bytes,
                "stdout_truncated": stdout.truncated,
                "stderr": stderr.text,
                "stderr_bytes": stderr.original_bytes,
                "stderr_truncated": stderr.truncated,
                "runtime_adapter_event_count": adapter_events.len(),
                "runtime_turn_event_count": turn_recording.event_count,
                "runtime_final_artifact_count": turn_recording.final_artifact_count,
                "external_run_ref": external_run_ref,
                "runtime_event_cursor": latest_cursor,
                "runner": "pi-rpc"
            }),
        )
        .await?;

    if let Some(error_msg) = rpc_error {
        return Err(
            AppError::bad_request(format!("pi RPC command failed: {error_msg}"))
                .with_known_execution_outcome(),
        );
    }
    if !status.success() {
        return Err(AppError::bad_request(format!(
            "pi RPC execution failed with exit code {:?}",
            status.code()
        ))
        .with_known_execution_outcome());
    }

    let final_external_ref = external_run_ref.clone().or(req.resume_session_ref);
    let final_cursor = latest_cursor.clone().or(req.resume_cursor);
    let result = json!({
        "runner": "pi-rpc",
        "protocol": "pi_rpc",
        "profile": profile,
        "profile_source": profile_source,
        "runtime_type": runtime_type,
        "status": status.code(),
        "stdout": stdout.text,
        "stdout_bytes": stdout.original_bytes,
        "stdout_truncated": stdout.truncated,
        "stderr": stderr.text,
        "stderr_bytes": stderr.original_bytes,
        "stderr_truncated": stderr.truncated,
        "runtime_adapter_event_count": adapter_events.len(),
        "runtime_turn_event_count": turn_recording.event_count,
        "runtime_final_artifact_count": turn_recording.final_artifact_count,
        "external_run_ref": final_external_ref,
        "runtime_event_cursor": final_cursor
    });

    Ok(AdapterTurnOutcome::Completed {
        external_run_ref: final_external_ref.clone(),
        cursor: final_cursor.clone(),
        output_payload: json!({
            "status": "completed",
            "runtime_adapter": "pi",
            "runtime_mode": ctx.runtime_mode,
            "protocol": "pi_rpc",
            "resumed": req.is_resume,
            "degraded_rehydrate": req.degraded_rehydrate,
            "delta_event_count": req.delta_event_count,
            "external_run_ref": final_external_ref,
            "runtime_event_cursor": final_cursor,
            "agent_cli": result
        }),
    })
}

#[async_trait]
impl RuntimeAdapter for PiRpcRuntimeAdapter {
    fn name(&self) -> &'static str {
        "pi"
    }

    fn capabilities(&self) -> RuntimeCapabilitySet {
        RuntimeAdapterRegistry::descriptor("pi")
            .expect("pi descriptor registered")
            .capabilities
    }

    async fn start(
        &self,
        state: &AppState,
        ctx: &AdapterExecutionContext,
        req: AdapterStartRequest,
        sink: &dyn RuntimeEventSink,
        cancel_rx: watch::Receiver<bool>,
    ) -> Result<AdapterTurnOutcome, AppError> {
        let extra_env = bridge_env_vars_for_context(ctx);
        run_pi_rpc_turn(
            state,
            ctx,
            PiRpcRunRequest {
                profile: req.profile,
                prompt: req.prompt,
                extra_args: req.extra_args,
                timeout_seconds: req.timeout_seconds,
                resume_session_ref: None,
                resume_cursor: None,
                is_resume: false,
                degraded_rehydrate: false,
                delta_event_count: 0,
                extra_env,
            },
            sink,
            cancel_rx,
        )
        .await
    }

    async fn resume(
        &self,
        state: &AppState,
        ctx: &AdapterExecutionContext,
        req: AdapterResumeRequest,
        sink: &dyn RuntimeEventSink,
        cancel_rx: watch::Receiver<bool>,
    ) -> Result<AdapterTurnOutcome, AppError> {
        let mut extra_env = bridge_env_vars_for_context(ctx);
        if let Some(ref ext_ref) = req.external_run_ref {
            extra_env.push((
                "MDN_AGENTS_RESUME_EXTERNAL_REF".to_string(),
                ext_ref.clone(),
            ));
        }
        if let Some(ref cursor) = req.resume_cursor {
            extra_env.push(("MDN_AGENTS_RESUME_CURSOR".to_string(), cursor.clone()));
        }
        extra_env.push((
            "MDN_AGENTS_RESUME_DELTA_EVENTS".to_string(),
            serde_json::to_string(&req.delta_events).unwrap_or_else(|_| "[]".to_string()),
        ));
        extra_env.push((
            "MDN_AGENTS_RESUME_DEGRADED_REHYDRATE".to_string(),
            if req.degraded_rehydrate { "1" } else { "0" }.to_string(),
        ));
        let delta_event_count = req.delta_events.len();
        let prompt = req
            .rehydrate_prompt
            .unwrap_or_else(|| format_resume_delta_prompt(&req.delta_events));
        run_pi_rpc_turn(
            state,
            ctx,
            PiRpcRunRequest {
                profile: req.profile,
                prompt,
                extra_args: req.extra_args,
                timeout_seconds: req.timeout_seconds,
                resume_session_ref: req.external_run_ref,
                resume_cursor: req.resume_cursor,
                is_resume: true,
                degraded_rehydrate: req.degraded_rehydrate,
                delta_event_count,
                extra_env,
            },
            sink,
            cancel_rx,
        )
        .await
    }

    async fn cancel(
        &self,
        _state: &AppState,
        _ctx: &AdapterExecutionContext,
        _external_run_ref: Option<&str>,
        _reason: &str,
    ) -> Result<AdapterCancelOutcome, AppError> {
        Ok(AdapterCancelOutcome {
            acknowledged: true,
            remote_state: "pi_rpc_abort_and_process_group_terminated".to_string(),
        })
    }
}
