//! Deliver process input without exceeding operating-system argument and environment limits.

use std::{fs::File, path::Path, process::Stdio};

use tempfile::NamedTempFile;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::process::Command;

use crate::{AppError, execution::AgentCliProfileConfig};

const INLINE_BYTES: usize = 32 * 1024;
pub(crate) const TASK_ENV: &str = "MDN_AGENTS_AGENT_TASK";
pub(crate) const DELTA_ENV: &str = "MDN_AGENTS_RESUME_DELTA_EVENTS";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Transport {
    Codex,
    Claude,
    Grok,
    File,
    Legacy,
}

impl Transport {
    fn for_profile(config: &AgentCliProfileConfig) -> Self {
        if config.runtime_type == "sdk_program" {
            return Self::File;
        }
        if config
            .env
            .iter()
            .any(|(name, value)| name == "MDN_AGENTS_CLI_INPUT_FILES" && value == "1")
        {
            return Self::File;
        }
        // A type label describes output parsing as well. A wrapper with that label need
        // not implement the vendor's stdin or resume protocol.
        let executable = Path::new(&config.command)
            .file_name()
            .and_then(|name| name.to_str());
        match (config.runtime_type.as_str(), executable) {
            ("codex_cli", Some("codex" | "codex.exe")) => Self::Codex,
            ("claude_code", Some("claude" | "claude.exe")) => Self::Claude,
            ("grok_cli", Some("grok" | "grok.exe" | "grok-cli" | "grok_cli")) => Self::Grok,
            _ => Self::Legacy,
        }
    }
}

pub(crate) fn profile_supports_interactions(config: &AgentCliProfileConfig) -> bool {
    !config.remote_computer_required && Transport::for_profile(config) != Transport::Legacy
}

/// Named files live until the child and its process group stop, including on error or cancellation.
#[derive(Default)]
pub(crate) struct CliInputs {
    files: Vec<NamedTempFile>,
}

impl CliInputs {
    async fn attach_file(
        &mut self,
        command: &mut Command,
        workspace: &Path,
        key: &str,
        contents: &str,
    ) -> Result<(), AppError> {
        let file = tempfile::Builder::new()
            .prefix(".mdn-input-")
            .tempfile_in(workspace.canonicalize()?)?;
        let mut writer = tokio::fs::File::from_std(file.as_file().try_clone()?);
        writer.write_all(contents.as_bytes()).await?;
        writer.flush().await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            writer
                .set_permissions(std::fs::Permissions::from_mode(0o400))
                .await?;
        }
        // Resolve relative workspace roots before changing the child's current directory.
        command
            .env_remove(key)
            .env(format!("{key}_FILE"), file.path());
        self.files.push(file);
        Ok(())
    }

    pub(crate) async fn attach_env(
        &mut self,
        command: &mut Command,
        workspace: &Path,
        key: &str,
        contents: &str,
    ) -> Result<(), AppError> {
        if contents.len() <= INLINE_BYTES {
            command.env_remove(format!("{key}_FILE")).env(key, contents);
            Ok(())
        } else {
            self.attach_file(command, workspace, key, contents).await
        }
    }

    pub(crate) async fn attach_cli_delta(
        &mut self,
        command: &mut Command,
        workspace: &Path,
        config: &AgentCliProfileConfig,
        contents: &str,
    ) -> Result<(), AppError> {
        if config.runtime_type == "sdk_program" {
            return self
                .attach_file(command, workspace, DELTA_ENV, contents)
                .await;
        }
        if contents.len() > INLINE_BYTES && Transport::for_profile(config) == Transport::Legacy {
            return Err(AppError::bad_request(
                "large CLI resume input requires an admin-configured MDN_AGENTS_CLI_INPUT_FILES=1 profile",
            ));
        }
        self.attach_env(command, workspace, DELTA_ENV, contents)
            .await
    }

    pub(crate) async fn configure(
        &mut self,
        command: &mut Command,
        workspace: &Path,
        config: &AgentCliProfileConfig,
        extra_args: &[String],
        task: &str,
        resume_ref: Option<&str>,
    ) -> Result<(), AppError> {
        let grok_owned_args = if config.runtime_type == "grok_cli" {
            Some(crate::grok_cli_launch_args(&config.args, extra_args)?)
        } else {
            None
        };
        let mut args: Vec<&str> = match grok_owned_args.as_ref() {
            Some(composed) => composed.iter().map(String::as_str).collect(),
            None => config
                .args
                .iter()
                .chain(extra_args)
                .map(String::as_str)
                .collect(),
        };
        let mode = Transport::for_profile(config);
        let framed = mode == Transport::Claude
            && (args
                .windows(2)
                .any(|a| a == ["--input-format", "stream-json"])
                || args.contains(&"--input-format=stream-json"));
        let large = task.len() > INLINE_BYTES;
        if large && mode == Transport::Legacy {
            return Err(AppError::bad_request(
                "large CLI input requires an admin-configured MDN_AGENTS_CLI_INPUT_FILES=1 profile",
            ));
        }

        if mode == Transport::Codex && large && args.last() == Some(&"-") {
            args.pop();
        }
        let grok_trailing_prompt = if config.runtime_type == "grok_cli"
            && args
                .last()
                .is_some_and(|flag| matches!(*flag, "-p" | "--single"))
        {
            args.pop()
        } else {
            None
        };

        // Wrappers keep their original small-argument protocol. The standard executables use
        // their own documented resume switches; wrapper profiles can consume the existing resume env.
        if mode == Transport::Codex && !args.contains(&"exec") {
            command.arg("exec");
        }
        command.args(&args);
        if mode == Transport::Claude && !args.iter().any(|arg| matches!(*arg, "-p" | "--print")) {
            command.arg("--print");
        }
        if let Some(id) = resume_ref
            .filter(|_| matches!(mode, Transport::Codex | Transport::Claude | Transport::Grok))
        {
            if id.starts_with('-') || id.is_empty() {
                return Err(AppError::bad_request(
                    "invalid native CLI resume session identifier",
                ));
            }
            match mode {
                Transport::Codex if args.contains(&"resume") => {
                    if args.contains(&"--last") || !args.contains(&id) {
                        return Err(AppError::bad_request(
                            "configured Codex resume target does not match the delegated session",
                        ));
                    }
                }
                Transport::Codex => {
                    command.args(["resume", id]);
                }
                Transport::Claude | Transport::Grok => {
                    let mut explicit = false;
                    for (index, arg) in args.iter().enumerate() {
                        let target = match *arg {
                            "--continue" | "-c" => {
                                return Err(AppError::bad_request(
                                    "CLI --continue cannot select a delegated session by ID",
                                ));
                            }
                            "--resume" | "-r" => Some(args.get(index + 1).copied().unwrap_or("")),
                            other => other.strip_prefix("--resume="),
                        };
                        if let Some(target) = target {
                            if target != id || explicit {
                                return Err(AppError::bad_request(
                                    "configured CLI resume target does not match the delegated session",
                                ));
                            }
                            explicit = true;
                        }
                    }
                    if !explicit {
                        command.args(["--resume", id]);
                    }
                }
                _ => {}
            }
        }
        if !large && !framed && config.runtime_type != "sdk_program" {
            if let Some(prompt_flag) = grok_trailing_prompt {
                command.arg(prompt_flag);
            }
            command
                .arg(task)
                .env_remove("MDN_AGENTS_AGENT_TASK_FILE")
                .env(TASK_ENV, task);
            return Ok(());
        }
        if mode == Transport::File {
            self.attach_file(command, workspace, TASK_ENV, task).await?;
            return Ok(());
        }

        // A seekable, anonymous input has no pipe buffer. Child stdout, cancellation and
        // deadlines remain governed by the existing execution loop even when the child reads slowly.
        let bytes = if framed {
            let mut frame = serde_json::to_vec(&serde_json::json!({
                "type": "user", "message":{"role":"user","content":task}, "parent_tool_use_id": null
            }))?;
            frame.push(b'\n');
            Some(frame)
        } else {
            None
        };
        let file: File = tempfile::tempfile_in(workspace)?;
        let mut stdin = tokio::fs::File::from_std(file);
        stdin
            .write_all(bytes.as_deref().unwrap_or(task.as_bytes()))
            .await?;
        stdin.rewind().await?;
        command.stdin(Stdio::from(stdin.into_std().await));
        command
            .env_remove(TASK_ENV)
            .env_remove("MDN_AGENTS_AGENT_TASK_FILE");
        if mode == Transport::Codex {
            command.arg("-");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::AgentCliProfileConfigSource;
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};

    fn profile(name: &str) -> AgentCliProfileConfig {
        AgentCliProfileConfig {
            command: match name {
                "codex_cli" => "codex",
                "claude_code" => "claude",
                _ => name,
            }
            .into(),
            args: Vec::new(),
            env: Vec::new(),
            timeout_seconds: None,
            remote_computer_required: false,
            runtime_type: name.into(),
            source: AgentCliProfileConfigSource::Managed,
        }
    }

    // Read from a real subprocess. Digest the private bytes instead of retaining the prompt in test logs.
    const READ: &str = r#"import os, sys, hashlib, json, stat
def read_file(key):
    path = os.environ.get(key + "_FILE")
    if path is None:
        return None
    assert os.path.dirname(path) == os.getcwd()
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o400
    return open(path, "rb").read()
task = read_file("MDN_AGENTS_AGENT_TASK")
if task is None:
    task = sys.stdin.buffer.read()
    if "--input-format=stream-json" in sys.argv:
        task = json.loads(task)["message"]["content"].encode()
delta = read_file("MDN_AGENTS_RESUME_DELTA_EVENTS")
assert "MDN_AGENTS_AGENT_TASK" not in os.environ
assert "MDN_AGENTS_RESUME_DELTA_EVENTS" not in os.environ
print(json.dumps([sys.argv[1:], hashlib.sha256(task).hexdigest(), hashlib.sha256(delta).hexdigest() if delta else None]))
"#;

    #[tokio::test]
    async fn oversized_cli_input_preserves_start_and_resume_bytes_and_cleans_private_files() {
        let dir = tempfile::tempdir().unwrap();
        let id = "fa2f78a7-5edf-4158-9300-9169849ed7f0";
        let task = format!("完整输入\n{}\nend", "p".repeat(180_000));
        let delta = json!([{"content":"d".repeat(160_000)}]).to_string();
        for (mut config, resume, expected_args) in [
            (profile("codex_cli"), false, vec!["exec", "-"]),
            (profile("codex_cli"), true, vec!["exec", "resume", id, "-"]),
            (profile("claude_code"), false, vec!["--print"]),
            (
                profile("claude_code"),
                true,
                vec!["--print", "--resume", id],
            ),
            (profile("agent_cli"), true, Vec::new()),
        ] {
            if config.runtime_type == "agent_cli" {
                config
                    .env
                    .push(("MDN_AGENTS_CLI_INPUT_FILES".into(), "1".into()));
            }
            assert!(crate::execution::agent_cli_interaction_input_supported(
                &config
            ));
            let mut cmd = Command::new("python3");
            cmd.current_dir(dir.path())
                .args(["-c", READ])
                .stdin(Stdio::null());
            let mut inputs = CliInputs::default();
            if resume {
                inputs
                    .attach_env(&mut cmd, dir.path(), DELTA_ENV, &delta)
                    .await
                    .unwrap();
            }
            inputs
                .configure(
                    &mut cmd,
                    dir.path(),
                    &config,
                    &[],
                    &task,
                    resume.then_some(id),
                )
                .await
                .unwrap();
            crate::execution::strip_platform_secrets_from_command(&mut cmd);
            let result = cmd.output().await.unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            let read: Value = serde_json::from_slice(&result.stdout).unwrap();
            assert_eq!(read[0], json!(expected_args));
            assert_eq!(
                read[1],
                json!(format!("{:x}", Sha256::digest(task.as_bytes())))
            );
            assert_eq!(
                read[2],
                json!(resume.then(|| format!("{:x}", Sha256::digest(delta.as_bytes()))))
            );
            drop(inputs);
            assert_eq!(dir.path().read_dir().unwrap().count(), 0);
        }

        let mut claude = profile("claude_code");
        claude.args = vec![
            "--print".into(),
            "--input-format=stream-json".into(),
            "--resume".into(),
            id.into(),
        ];
        let mut cmd = Command::new("python3");
        cmd.current_dir(dir.path()).args(["-c", READ]);
        CliInputs::default()
            .configure(&mut cmd, dir.path(), &claude, &[], &task, Some(id))
            .await
            .unwrap();
        let out = cmd.output().await.unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let read: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(read[0], json!(claude.args));
        assert_eq!(
            read[1],
            json!(format!("{:x}", Sha256::digest(task.as_bytes())))
        );
    }

    #[tokio::test]
    async fn legacy_cli_preserves_small_input_and_requires_large_file_negotiation() {
        let dir = tempfile::tempdir().unwrap();
        let mut inputs = CliInputs::default();
        let mut cmd = Command::new("legacy-wrapper");
        let config = profile("agent_cli");
        assert!(!crate::execution::agent_cli_interaction_input_supported(
            &config
        ));
        inputs
            .configure(&mut cmd, dir.path(), &config, &[], "small", None)
            .await
            .unwrap();
        assert_eq!(cmd.as_std().get_args().last().unwrap(), "small");
        assert!(
            cmd.as_std()
                .get_envs()
                .any(|(k, v)| k == TASK_ENV && v.is_some_and(|s| s == "small"))
        );
        assert!(
            inputs
                .configure(
                    &mut cmd,
                    dir.path(),
                    &config,
                    &[],
                    &"p".repeat(150_000),
                    None
                )
                .await
                .is_err()
        );
        assert!(
            inputs
                .attach_cli_delta(&mut cmd, dir.path(), &config, &"d".repeat(150_000))
                .await
                .is_err()
        );
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }
    #[tokio::test]
    async fn vendor_label_on_a_custom_command_requires_file_opt_in() {
        let dir = tempfile::tempdir().unwrap();
        let large_task = "t".repeat(180_000);
        let large_delta = "d".repeat(160_000);
        for (kind, executable) in [
            ("claude_code", "review-wrapper"),
            ("codex_cli", "codex-proxy"),
            ("claude_code", "claude_code"),
        ] {
            let mut config = profile(kind);
            config.command = dir.path().join(executable).to_string_lossy().into_owned();
            let mut inputs = CliInputs::default();
            let mut legacy = Command::new(&config.command);
            assert!(!profile_supports_interactions(&config));
            inputs
                .configure(
                    &mut legacy,
                    dir.path(),
                    &config,
                    &[],
                    "original prompt",
                    Some("wrapper-session"),
                )
                .await
                .unwrap();
            assert_eq!(
                legacy.as_std().get_args().collect::<Vec<_>>(),
                ["original prompt"]
            );
            assert!(
                inputs
                    .configure(&mut legacy, dir.path(), &config, &[], &large_task, None)
                    .await
                    .is_err()
            );
            assert!(
                inputs
                    .attach_cli_delta(&mut legacy, dir.path(), &config, &large_delta)
                    .await
                    .is_err()
            );

            config
                .env
                .push(("MDN_AGENTS_CLI_INPUT_FILES".into(), "1".into()));
            assert!(profile_supports_interactions(&config));
            let mut cmd = Command::new("python3");
            cmd.current_dir(dir.path()).args(["-c", READ]);
            inputs
                .attach_cli_delta(&mut cmd, dir.path(), &config, &large_delta)
                .await
                .unwrap();
            inputs
                .configure(
                    &mut cmd,
                    dir.path(),
                    &config,
                    &[],
                    &large_task,
                    Some("wrapper-session"),
                )
                .await
                .unwrap();
            crate::execution::strip_platform_secrets_from_command(&mut cmd);
            let out = cmd.output().await.unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            let read: Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(read[0], json!([]));
            assert_eq!(
                read[1],
                json!(format!("{:x}", Sha256::digest(large_task.as_bytes())))
            );
            assert_eq!(
                read[2],
                json!(format!("{:x}", Sha256::digest(large_delta.as_bytes())))
            );
        }
    }
    #[tokio::test]
    async fn interrupted_file_delivery_removes_the_session_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let (ready, staged) = tokio::sync::oneshot::channel();
        let workspace = dir.path().to_owned();
        let job = tokio::spawn(async move {
            let mut inputs = CliInputs::default();
            let mut command = Command::new("unused");
            inputs
                .attach_env(&mut command, &workspace, DELTA_ENV, &"d".repeat(160_000))
                .await
                .unwrap();
            ready.send(()).unwrap();
            std::future::pending::<()>().await;
            drop(inputs);
        });
        staged.await.unwrap();
        assert_eq!(dir.path().read_dir().unwrap().count(), 1);
        job.abort();
        assert!(job.await.unwrap_err().is_cancelled());
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }
}
