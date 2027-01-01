use std::path::Path;

use crate::{
    AgentRuntimeProfile, AgentRuntimeProfileReleaseGate, AppError, RuntimeAdapterRegistry,
};

pub(crate) fn evaluate_agent_runtime_profile_release_gate(
    profile: &AgentRuntimeProfile,
) -> AgentRuntimeProfileReleaseGate {
    let runtime_type_supported = RuntimeAdapterRegistry::supported_profile_types()
        .iter()
        .any(|runtime_type| runtime_type == &profile.runtime_type);
    let requires_managed_profile =
        RuntimeAdapterRegistry::requires_managed_gate(&profile.runtime_type);
    let allowed_commands = RuntimeAdapterRegistry::allowed_commands(&profile.runtime_type)
        .into_iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let runtime_allowlisted = if profile.runtime_type == "agent_cli" {
        true
    } else {
        runtime_type_supported
    };
    let sdk_program = profile.runtime_type == "sdk_program";
    let command_allowlisted = if sdk_program {
        // Do not normalize paths or expose the worker's other programs in the catalog.
        Path::new(&profile.command).is_absolute()
            && std::env::var("MDN_AGENTS_SDK_PROGRAMS")
                .is_ok_and(|paths| paths.split(':').any(|path| path == profile.command))
    } else if profile.runtime_type == "hosted" {
        false
    } else if allowed_commands.is_empty() {
        profile.runtime_type == "agent_cli"
    } else {
        agent_runtime_profile_command_allowlisted(&profile.command, &allowed_commands)
    };
    let mut blocking_reasons = Vec::new();
    if !runtime_type_supported {
        blocking_reasons.push(format!(
            "runtime type is not supported: {}",
            profile.runtime_type
        ));
    }
    if profile.status != "enabled" {
        blocking_reasons.push(format!("profile status is {}", profile.status));
    }
    if requires_managed_profile && !runtime_allowlisted {
        blocking_reasons.push(format!(
            "runtime type is not in the managed runtime allowlist: {}",
            profile.runtime_type
        ));
    }
    if sdk_program {
        if !Path::new(&profile.command).is_absolute() {
            blocking_reasons.push("sdk_program command must be an absolute path".into());
        } else if !command_allowlisted {
            blocking_reasons.push(
                "sdk_program command must match an entry in MDN_AGENTS_SDK_PROGRAMS exactly".into(),
            );
        }
        if !profile.env.as_object().is_some_and(|env| env.is_empty()) {
            blocking_reasons.push("sdk_program profile env must be empty".into());
        }
        if profile.remote_computer_required {
            blocking_reasons.push("sdk_program requires a local worker".into());
        }
    } else if requires_managed_profile && !command_allowlisted {
        blocking_reasons.push(format!(
            "command is not allowlisted for runtime type {}",
            profile.runtime_type
        ));
    }
    if profile.runtime_type == "grok_cli" {
        blocking_reasons.extend(validate_grok_cli_profile_contract(profile));
    }
    if profile.runtime_type == "hosted" {
        blocking_reasons.push(
            "hosted runtimes are reserved until a production hosted-runtime policy is installed"
                .to_string(),
        );
    }
    let release_state = if blocking_reasons.is_empty() {
        "passed"
    } else {
        "blocked"
    }
    .to_string();
    AgentRuntimeProfileReleaseGate {
        profile_id: profile.id,
        name: profile.name.clone(),
        runtime_type: profile.runtime_type.clone(),
        command: profile.command.clone(),
        status: profile.status.clone(),
        release_state,
        fail_closed: !blocking_reasons.is_empty(),
        requires_managed_profile,
        runtime_type_supported,
        runtime_allowlisted,
        command_allowlisted,
        remote_computer_required: profile.remote_computer_required,
        allowed_commands,
        blocking_reasons,
    }
}

/// Validates governed `grok_cli` profile arguments (Issue #41):
/// - Rejects permission-bypass flags (`--yolo`, `--always-approve`,
///   `--permission-mode bypassPermissions`, `--dangerously-skip-permissions`)
/// - Rejects `--include-partial-messages`
/// - Requires `--output-format streaming-messages-json`
/// - Requires trailing headless-prompt flag (`-p` or `--single`)
pub(crate) fn validate_grok_cli_profile_contract(profile: &AgentRuntimeProfile) -> Vec<String> {
    validate_grok_cli_args(&profile.default_args, true)
}

fn is_bypass_permissions_mode(raw: &str) -> bool {
    let normalized: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .filter(|c| *c != '-' && *c != '_')
        .collect();
    normalized == "bypasspermissions"
}

/// Validates `grok_cli` arguments for forbidden permission bypass / partial-message flags
/// and, when `require_contract_flags` is true, required governed output format and trailing prompt flag.
pub(crate) fn validate_grok_cli_args(args: &[String], require_contract_flags: bool) -> Vec<String> {
    let mut violations = Vec::new();
    let mut has_streaming_messages_json = false;

    let mut idx = 0usize;
    while idx < args.len() {
        let raw = args[idx].trim();
        let lower = raw.to_ascii_lowercase();

        if lower == "--yolo" || lower.starts_with("--yolo=") {
            violations.push(
                "grok_cli forbids permission-bypass flag --yolo; business actions must remain on MandoForge approval governance".to_string(),
            );
        } else if lower == "--always-approve" || lower.starts_with("--always-approve=") {
            violations.push(
                "grok_cli forbids permission-bypass flag --always-approve; business actions must remain on MandoForge approval governance".to_string(),
            );
        } else if lower == "--dangerously-skip-permissions"
            || lower.starts_with("--dangerously-skip-permissions=")
        {
            violations.push(
                "grok_cli forbids permission-bypass flag --dangerously-skip-permissions"
                    .to_string(),
            );
        } else if lower == "--permission-mode" {
            match args.get(idx + 1).map(|v| v.trim()) {
                None | Some("") => {
                    violations.push("grok_cli --permission-mode requires a value".to_string());
                }
                Some(next) if next.starts_with('-') => {
                    violations.push(format!(
                        "grok_cli --permission-mode cannot take flag-like value '{next}'"
                    ));
                    // Do NOT skip `idx + 1`; inspect it as a flag on the next iteration.
                }
                Some(next) => {
                    if is_bypass_permissions_mode(next) {
                        violations.push(
                            "grok_cli forbids --permission-mode bypassPermissions; business actions must remain on MandoForge approval governance".to_string(),
                        );
                    }
                    idx += 1;
                }
            }
        } else if let Some(mode_val) = lower.strip_prefix("--permission-mode=") {
            if is_bypass_permissions_mode(mode_val) {
                violations.push(
                    "grok_cli forbids --permission-mode=bypassPermissions; business actions must remain on MandoForge approval governance".to_string(),
                );
            }
        } else if lower == "--include-partial-messages"
            || lower.starts_with("--include-partial-messages=")
        {
            violations.push(
                "grok_cli forbids --include-partial-messages to keep streaming-messages-json turn normalization deterministic".to_string(),
            );
        } else if lower == "--output-format" {
            match args.get(idx + 1).map(|v| v.trim()) {
                None | Some("") => {
                    violations.push(
                        "grok_cli --output-format requires streaming-messages-json".to_string(),
                    );
                }
                Some(next) if next.starts_with('-') => {
                    violations.push(format!(
                        "grok_cli --output-format cannot take flag-like value '{next}'"
                    ));
                    // Do NOT skip `idx + 1`; inspect it as a flag on the next iteration.
                }
                Some(next) => {
                    if next.eq_ignore_ascii_case("streaming-messages-json") {
                        has_streaming_messages_json = true;
                    } else {
                        violations.push(format!(
                            "grok_cli forbids non-governed --output-format '{next}'; only streaming-messages-json is allowed"
                        ));
                    }
                    idx += 1;
                }
            }
        } else if let Some(fmt_val) = lower.strip_prefix("--output-format=") {
            if fmt_val == "streaming-messages-json" {
                has_streaming_messages_json = true;
            } else {
                violations.push(format!(
                    "grok_cli forbids non-governed --output-format='{fmt_val}'; only streaming-messages-json is allowed"
                ));
            }
        }

        idx += 1;
    }

    if require_contract_flags {
        if !has_streaming_messages_json {
            violations.push(
                "grok_cli profile requires --output-format streaming-messages-json".to_string(),
            );
        }
        let has_trailing_prompt_flag = args
            .last()
            .is_some_and(|flag| matches!(flag.trim(), "-p" | "--single"));
        if !has_trailing_prompt_flag {
            violations.push(
                "grok_cli profile requires a trailing headless-prompt flag (-p or --single)"
                    .to_string(),
            );
        }
    }

    violations
}

/// Composes `grok_cli` launch arguments from profile default args + per-request args
/// while rejecting forbidden permission-bypass / partial-message flags and preserving
/// the trailing headless-prompt flag (`-p` or `--single`) immediately before the prompt.
pub(crate) fn grok_cli_launch_args(
    default_args: &[String],
    request_args: &[String],
) -> Result<Vec<String>, AppError> {
    let mut violations = validate_grok_cli_args(default_args, false);
    violations.extend(validate_grok_cli_args(request_args, false));

    let mut composed = default_args.to_vec();
    let mut trailing_prompt_flag: Option<String> = None;
    if composed.last().is_some_and(|flag| {
        let trimmed = flag.trim();
        trimmed.eq_ignore_ascii_case("-p") || trimmed.eq_ignore_ascii_case("--single")
    }) {
        trailing_prompt_flag = composed.pop().map(|flag| flag.trim().to_ascii_lowercase());
    }

    let mut extra = request_args.to_vec();
    if extra.last().is_some_and(|flag| {
        let trimmed = flag.trim();
        trimmed.eq_ignore_ascii_case("-p") || trimmed.eq_ignore_ascii_case("--single")
    }) {
        let extra_flag = extra.pop().map(|flag| flag.trim().to_ascii_lowercase());
        if trailing_prompt_flag.is_none() {
            trailing_prompt_flag = extra_flag;
        }
    }
    if extra.iter().any(|flag| {
        let lower = flag.trim().to_ascii_lowercase();
        lower == "-p"
            || lower == "--single"
            || lower.starts_with("-p=")
            || lower.starts_with("--single=")
    }) {
        violations.push(
            "grok_cli request_args cannot contain mid-list or inline -p / --single prompt flags"
                .to_string(),
        );
    }
    composed.extend(extra);

    if let Some(flag) = trailing_prompt_flag {
        composed.push(flag);
    } else {
        composed.push("-p".to_string());
    }

    // Re-validate the final composed argument vector so split-token smuggling across
    // default_args + request_args cannot slip through.
    violations.extend(validate_grok_cli_args(&composed, false));
    if !violations.is_empty() {
        return Err(AppError::bad_request(format!(
            "grok_cli launch arguments rejected: {}",
            violations.join("; ")
        )));
    }
    Ok(composed)
}

fn agent_runtime_profile_command_allowlisted(command: &str, allowed_commands: &[String]) -> bool {
    let command = command.split_whitespace().next().unwrap_or_default();
    let basename = Path::new(command)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(command);
    allowed_commands
        .iter()
        .any(|allowed| allowed == command || allowed == basename)
}
