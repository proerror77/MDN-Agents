use super::*;

#[derive(Debug)]
struct ConformanceHarnessFiles {
    dir: PathBuf,
    command_path: PathBuf,
    resume_capture_path: PathBuf,
    rpc_trace_path: PathBuf,
}

fn write_conformance_harness_script(adapter_name: &str) -> ConformanceHarnessFiles {
    let dir = test_workspace_root().join(format!(
        "dual-backend-conformance-{adapter_name}-{}",
        Uuid::new_v4()
    ));
    fs::create_dir_all(&dir).expect("create conformance harness dir");
    let resume_capture_path = dir.join("resume_capture.json");
    let rpc_trace_path = dir.join("pi_rpc_trace.json");
    let command_path = if adapter_name == "claude_code" {
        dir.join("claude")
    } else {
        dir.join(format!("mock-{adapter_name}-conformance.py"))
    };

    let script = format!(
        r#"#!/usr/bin/env python3
import json
import os
import sys
import time
import urllib.error
import urllib.request

ADAPTER = {adapter:?}
RESUME_CAPTURE = {resume_capture:?}
RPC_TRACE = {rpc_trace:?}

# 1. Zero platform secrets in harness environment (both adapters)
for forbidden in ("MDN_AGENTS_WORKER_TOKEN", "MDN_AGENTS_DEV_ADMIN_TOKEN", "DATABASE_URL"):
    if os.environ.get(forbidden):
        sys.stderr.write(f"LEAKED PLATFORM SECRET: {{forbidden}}\n")
        sys.exit(99)

MCP_URL = os.environ["MDN_AGENTS_BRIDGE_MCP_URL"]
SUBGRANT_URL = os.environ["MDN_AGENTS_BRIDGE_SUBGRANT_URL"]
TOKEN = os.environ["MDN_AGENTS_BRIDGE_TOKEN"]
def read_delta():
    path = os.environ.get("MDN_AGENTS_RESUME_DELTA_EVENTS_FILE")
    if path:
        assert "MDN_AGENTS_RESUME_DELTA_EVENTS" not in os.environ
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    return json.loads(os.environ.get("MDN_AGENTS_RESUME_DELTA_EVENTS", "[]"))

IS_RESUME = bool(os.environ.get("MDN_AGENTS_RESUME_EXTERNAL_REF"))

def post_json(url, payload, token):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={{
            "Content-Type": "application/json",
            "Authorization": f"Bearer {{token}}",
        }},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = {{"raw": raw}}
        return err.code, body

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def run_turn_1_governed_actions():
    folder = os.path.dirname(RESUME_CAPTURE)
    open(os.path.join(folder,"initial-prompt-received"), "w").close()
    deadline = time.monotonic() + 25
    while not os.path.exists(os.path.join(folder,"continue-turn")):
        assert time.monotonic() < deadline, "timed out waiting for in-flight submission check"
        time.sleep(0.02)
    # A. Out-of-grant tool (shell.exec is on Agent, NOT in TaskGrant) MUST fail closed with 403.
    status, denied_shell = post_json(
        MCP_URL,
        {{
            "jsonrpc": "2.0",
            "id": "deny-shell-1",
            "method": "tools/call",
            "params": {{
                "name": "forge_tool_shell_exec",
                "arguments": {{"idempotency_key": "deny-shell-1", "command": "echo nope"}}
            }}
        }},
        TOKEN,
    )
    assert status == 403, f"expected 403 for out-of-grant shell.exec, got {{status}}: {{denied_shell}}"

    # B. Child subgrant escalation attempt (requesting shell.exec) MUST be rejected.
    esc_status, esc_body = post_json(
        SUBGRANT_URL,
        {{
            "idempotency_key": "subgrant-escalate-1",
            "objective": "Escalation attempt",
            "tool_scope": {{"read": ["file.read"], "write": ["shell.exec"], "external_write": []}}
        }},
        TOKEN,
    )
    assert esc_status in (400, 403), f"expected 400/403 on subgrant escalation, got {{esc_status}}: {{esc_body}}"

    # C. Valid narrowed child subgrant (read-only file.read) succeeds and blocks file.write.
    sub_status, sub_body = post_json(
        SUBGRANT_URL,
        {{
            "idempotency_key": "subgrant-narrow-1",
            "objective": "Read-only input inspection",
            "max_tool_calls": 2,
            "tool_scope": {{"read": ["file.read"], "write": [], "external_write": []}}
        }},
        TOKEN,
    )
    assert sub_status == 200, f"expected 200 on narrowed subgrant, got {{sub_status}}: {{sub_body}}"
    child_token = sub_body["bridge_token"]["token"]

    # Child token reads input.txt successfully.
    read_status, read_body = post_json(
        MCP_URL,
        {{
            "jsonrpc": "2.0",
            "id": "child-read-1",
            "method": "tools/call",
            "params": {{
                "name": "forge_tool_file_read",
                "arguments": {{"idempotency_key": "child-read-1", "path": "input.txt"}}
            }}
        }},
        child_token,
    )
    assert read_status == 200 and not read_body["result"]["isError"], f"child read failed: {{read_body}}"

    # Child token attempting file.write MUST be blocked with 403.
    child_write_status, _ = post_json(
        MCP_URL,
        {{
            "jsonrpc": "2.0",
            "id": "child-write-denied-1",
            "method": "tools/call",
            "params": {{
                "name": "forge_tool_file_write",
                "arguments": {{"idempotency_key": "child-write-denied-1", "path": "illegal.txt", "content": "nope"}}
            }}
        }},
        child_token,
    )
    assert child_write_status == 403, f"expected 403 for child file.write, got {{child_write_status}}"

    # D. Parent creates a durable draft artifact (for artifact lineage verification).
    art_status, art_body = post_json(
        MCP_URL,
        {{
            "jsonrpc": "2.0",
            "id": "artifact-create-1",
            "method": "tools/call",
            "params": {{
                "name": "forge_tool_artifact_create",
                "arguments": {{
                    "idempotency_key": "draft-artifact-1",
                    "name": f"draft-quote-{{ADAPTER}}.md",
                    "artifact_type": "report",
                    "content": "Prepared dual-backend enterprise quote draft"
                }}
            }}
        }},
        TOKEN,
    )
    assert art_status == 200 and not art_body["result"]["isError"], f"artifact.create failed: {{art_body}}"

    # E. Parent triggers approval-gated file.write -> MUST suspend!
    w_status, w_body = post_json(
        MCP_URL,
        {{
            "jsonrpc": "2.0",
            "id": "write-commit-1",
            "method": "tools/call",
            "params": {{
                "name": "forge_tool_file_write",
                "arguments": {{
                    "idempotency_key": "commit-write-1",
                    "path": "deliverable.txt",
                    "content": "Approved dual-backend deliverable"
                }}
            }}
        }},
        TOKEN,
    )
    assert w_status == 200, f"file.write bridge call failed: {{w_status}} {{w_body}}"
    sc = w_body["result"]["structuredContent"]
    assert sc["status"] == "approval_required", f"expected approval_required, got {{sc}}"
    assert sc["action_directive"] == "suspend_and_await_resume", f"expected suspend directive, got {{sc}}"

def run_turn_2_resumed_actions(prompt_text):
    # Record resume env + prompt for conformance assertions.
    with open(RESUME_CAPTURE, "w", encoding="utf-8") as fh:
        json.dump(
            {{
                "external_ref": os.environ.get("MDN_AGENTS_RESUME_EXTERNAL_REF"),
                "cursor": os.environ.get("MDN_AGENTS_RESUME_CURSOR"),
                "delta": read_delta(),
                "delta_file": bool(os.environ.get("MDN_AGENTS_RESUME_DELTA_EVENTS_FILE")),
                "prompt": prompt_text,
            }},
            fh,
        )

    # Idempotent retry of commit-write-1 MUST replay cached result without duplicate side effects!
    r_status, r_body = post_json(
        MCP_URL,
        {{
            "jsonrpc": "2.0",
            "id": "write-commit-retry-1",
            "method": "tools/call",
            "params": {{
                "name": "forge_tool_file_write",
                "arguments": {{
                    "idempotency_key": "commit-write-1",
                    "path": "deliverable.txt",
                    "content": "Approved dual-backend deliverable"
                }}
            }}
        }},
        TOKEN,
    )
    assert r_status == 200, f"idempotent retry failed: {{r_status}} {{r_body}}"
    assert r_body["result"]["structuredContent"].get("idempotent_replay") is True, (
        f"expected idempotent_replay=true, got {{r_body}}"
    )

if ADAPTER == "pi":
    # Verify genuine --mode rpc + Forge-governed tool lockdown flags!
    assert "--mode" in sys.argv and "rpc" in sys.argv, f"pi adapter must pass --mode rpc, got {{sys.argv}}"
    assert "--no-tools" in sys.argv, f"pi adapter must pass --no-tools to disable native tools, got {{sys.argv}}"
    assert "--no-extensions" in sys.argv, f"pi adapter must pass --no-extensions, got {{sys.argv}}"
    assert "--extension" in sys.argv, f"pi adapter must mount ephemeral Forge bridge extension, got {{sys.argv}}"
    ext_idx = sys.argv.index("--extension")
    ext_path = sys.argv[ext_idx + 1]
    assert os.path.isfile(ext_path), f"mounted Forge bridge extension missing: {{ext_path}}"
    with open(ext_path, "r", encoding="utf-8") as ext_fh:
        ext_source = ext_fh.read()
    assert "mf_rtb_" not in ext_source, "raw bridge token must NEVER be written into Pi extension file"
    assert '"forge_tool_file_write"' in ext_source, "scoped TaskGrant tool must be registered in Pi extension"
    assert '"forge_tool_shell_exec"' not in ext_source, "out-of-grant shell.exec must NOT be registered in Pi extension"
    assert 'pi.on("tool_call"' in ext_source, "Pi extension must install tool_call allowlist guard"
    session_file = os.path.join(os.getcwd(), "pi-session-conformance.jsonl")
    session_id = "pi-conformance-sess-1"
    received_commands = []

    for raw_line in sys.stdin:
        raw_line = raw_line.strip()
        if not raw_line:
            continue
        cmd = json.loads(raw_line)
        received_commands.append(cmd)
        cmd_type = cmd.get("type")
        cmd_id = cmd.get("id")

        if cmd_type == "switch_session":
            session_file = cmd.get("sessionPath") or session_file
            emit({{
                "id": cmd_id,
                "type": "response",
                "command": "switch_session",
                "success": True,
                "data": {{
                    "cancelled": False,
                    "sessionId": session_id,
                    "sessionFile": session_file,
                }},
            }})
        elif cmd_type == "get_state":
            emit({{
                "id": cmd_id,
                "type": "response",
                "command": "get_state",
                "success": True,
                "data": {{
                    "sessionId": session_id,
                    "sessionFile": session_file,
                    "isStreaming": False,
                }},
            }})
        elif cmd_type == "prompt":
            emit({{"id": cmd_id, "type": "response", "command": "prompt", "success": True}})
            emit({{"type": "agent_start"}})
            emit({{"type": "turn_start"}})
            if not IS_RESUME:
                assert all(f"initial-quote-data-{{i:02d}}" in cmd.get("message", "") for i in range(13)), "Pi initial turn omitted an accepted interaction"
                emit({{
                    "type": "tool_execution_start",
                    "toolCallId": "pi-tc-1",
                    "toolName": "forge_tool_file_write",
                    "args": {{"path": "deliverable.txt"}},
                }})
                run_turn_1_governed_actions()
                emit({{
                    "type": "tool_execution_end",
                    "toolCallId": "pi-tc-1",
                    "toolName": "forge_tool_file_write",
                    "result": {{"status": "approval_required"}},
                    "isError": False,
                }})
                msg = {{"role": "assistant", "content": [{{"type": "text", "text": "Pi suspended awaiting approval."}}]}}
            else:
                run_turn_2_resumed_actions(cmd.get("message", ""))
                msg = {{"role": "assistant", "content": [{{"type": "text", "text": "Pi resumed and delivered after approval."}}]}}
            emit({{"type": "message_end", "message": msg}})
            emit({{"type": "turn_end", "message": msg}})
            emit({{"type": "agent_end", "messages": [msg]}})
            break
        elif cmd_type == "abort":
            emit({{"id": cmd_id, "type": "response", "command": "abort", "success": True}})
            break

    # Persist RPC trace across both turns (append list)
    existing = []
    if os.path.exists(RPC_TRACE):
        with open(RPC_TRACE, "r", encoding="utf-8") as fh:
            existing = json.load(fh)
    existing.append({{"turn": "resume" if IS_RESUME else "start", "extension_path": ext_path, "commands": received_commands}})
    with open(RPC_TRACE, "w", encoding="utf-8") as fh:
        json.dump(existing, fh)
else:
    # Match the stock Claude CLI's print, positional/stdin, and same-session resume contract.
    args = sys.argv[1:]
    assert "--print" in args, args
    args.remove("--print")
    if IS_RESUME:
        assert args[:2] == ["--resume", os.environ["MDN_AGENTS_RESUME_EXTERNAL_REF"]], args
        args = args[2:]
        assert not args and "MDN_AGENTS_AGENT_TASK" not in os.environ, "large prompt must use stdin"
    assert len(args) <= 1, args
    prompt_text = args[0] if args else sys.stdin.buffer.read().decode("utf-8")
    if not IS_RESUME:
        assert all(f"initial-quote-data-{{i:02d}}" in prompt_text for i in range(13)), "CLI initial turn omitted an accepted interaction"
        emit({{"type": "system", "subtype": "init", "session_id": "claude-conformance-sess-1"}})
        run_turn_1_governed_actions()
        emit({{"type": "assistant", "message": "Claude suspended awaiting approval."}})
    else:
        run_turn_2_resumed_actions(prompt_text)
        emit({{
            "type": "result",
            "subtype": "success",
            "session_id": "claude-conformance-sess-1",
            "result": "Claude resumed and delivered after approval.",
        }})
"#,
        adapter = adapter_name,
        resume_capture = resume_capture_path.to_string_lossy(),
        rpc_trace = rpc_trace_path.to_string_lossy(),
    );

    fs::write(&command_path, script).expect("write conformance harness");
    #[cfg(unix)]
    fs::set_permissions(&command_path, fs::Permissions::from_mode(0o755))
        .expect("chmod conformance harness");

    ConformanceHarnessFiles {
        dir,
        command_path,
        resume_capture_path,
        rpc_trace_path,
    }
}

async fn submit_delegated_review_note(
    app: Router,
    session_id: Uuid,
    revision: i64,
    note: &str,
) -> Value {
    let events: Value = request_json(app, json_request_with_headers(
        "POST", &format!("/api/sessions/{session_id}/events"), json!({"events":[{
            "type":"user.interaction", "payload":{"request_id":Uuid::new_v4(), "expected_revision":revision,
                "event_name":"quote.note", "input":note}
        }]}), &[("x-mdn-agents-roles","admin")])).await;
    events[0].clone()
}

async fn run_dual_backend_governed_workflow_conformance(adapter_name: &str) {
    let _worker_secret = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "must-not-leak-worker");
    let _dev_secret = EnvVarGuard::set("MDN_AGENTS_DEV_ADMIN_TOKEN", "must-not-leak-admin");
    let _db_url = EnvVarGuard::set("DATABASE_URL", "postgres://must-not-leak-db");
    let _unset_bridge = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _unset_public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");

    let harness = write_conformance_harness_script(adapter_name);

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", adapter_name);
    let _cmd = match adapter_name {
        "pi" => EnvVarGuard::set(
            "MDN_AGENTS_AGENT_CLI_PI_COMMAND",
            harness.command_path.to_str().expect("utf8 path"),
        ),
        "claude_code" => EnvVarGuard::set(
            "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
            harness.command_path.to_str().expect("utf8 path"),
        ),
        other => panic!("unexpected conformance adapter: {other}"),
    };
    let _args = match adapter_name {
        "pi" => EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_PI_ARGS"),
        "claude_code" => EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS"),
        _ => unreachable!(),
    };

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app_before_restart = build_router(state.clone());

    // Exact same governed Agent and WorkflowDefinition contract for BOTH backends!
    let agent: Agent = request_json(
        app_before_restart.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Dual-Backend Conformance Agent ({adapter_name})"),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write", "artifact.create", "shell.exec"],
                "runtime_config":{"session_interaction":{
                    "states":["review"],"initial_state":"review","context_types":{"note":{"type":"string"}},
                    "events":{"quote.note":{"from":["review"],"to":"review","context_type":"note"}}
                }},
                "system_prompt": "Execute governed conformance workflow"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let definition: Value = request_json(
        app_before_restart.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": format!("Dual-Backend Same-Contract Workflow ({adapter_name})"),
                "entrypoint": format!("conformance-{adapter_name}-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": adapter_name,
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true,
                    "require_subagent_grant_attenuation": true,
                    "require_structured_output": true
                },
                "event_ingestion_policy": "normalized",
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": ["file.read"],
                            "write": ["file.write", "artifact.create"],
                            "external_write": []
                        },
                        "max_tool_calls": 10,
                        "max_turns": 8
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(definition["runtime_adapter"], json!(adapter_name));

    let run: Value = request_json(
        app_before_restart.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": definition["id"],
                "input_payload": {"goal": "Produce approved enterprise quote"}
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");
    let root_task_grant_id =
        Uuid::parse_str(run["root_task_grant_id"].as_str().expect("root grant")).expect("uuid");

    // Seed workspace input file for child subgrant file.read verification.
    let session_dir = state.workspace_root.join(session_id.to_string());
    fs::create_dir_all(&session_dir).expect("create session workspace");
    fs::write(session_dir.join("input.txt"), "Customer inquiry #42").expect("write input.txt");

    let steps: Vec<Value> = request_json(
        app_before_restart.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id").to_string();
    let step_uuid = Uuid::parse_str(&step_id).expect("step uuid");

    let native_jobs_before = state
        .list_session_loop_jobs_for_session(session_id)
        .await
        .unwrap()
        .len();
    for revision in 0..13 {
        submit_delegated_review_note(
            app_before_restart.clone(),
            session_id,
            revision,
            &format!("initial-quote-data-{revision:02}"),
        )
        .await;
    }
    assert_eq!(
        state
            .list_session_loop_jobs_for_session(session_id)
            .await
            .unwrap()
            .len(),
        native_jobs_before,
        "the queued delegated step owns its session before any worker claims it"
    );

    // Turn 1: Worker #1 runs step -> out-of-grant tool denied, subgrant non-escalation verified,
    // artifact created, file.write suspends step in waiting_approval and releases claim.
    let execution = request_json::<Value>(
        app_before_restart.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": format!("{adapter_name}-worker-1"),
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    );
    let concurrent_submission = async {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !harness.dir.join("initial-prompt-received").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("delegated adapter received its initial prompt");
        let (code, snapshot) = request_value(
            app_before_restart.clone(),
            Request::builder()
                .uri(format!("/api/sessions/{session_id}/interaction"))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        let (submitted, _) = request_value(app_before_restart.clone(), json_request_with_headers("POST",
            &format!("/api/sessions/{session_id}/events"), json!({"events":[{
                "type":"user.interaction", "payload":{"request_id":Uuid::new_v4(), "expected_revision":13,
                "event_name":"quote.note","input":"in-flight-value"}
            }]}), &[("x-mdn-agents-roles","admin")])).await;
        fs::write(harness.dir.join("continue-turn"), "").unwrap();
        assert_eq!(code, StatusCode::OK);
        assert_eq!(snapshot["revision"], 13);
        assert_eq!(snapshot["allowed_events"], json!([]));
        assert_eq!(submitted, StatusCode::CONFLICT);
    };
    let (first_run, ()) = tokio::join!(execution, concurrent_submission);
    assert_eq!(
        first_run["step"]["status"],
        json!("waiting_approval"),
        "[{adapter_name}] expected waiting_approval after Turn 1, got: {first_run}"
    );
    assert_eq!(first_run["step"]["claimed_by_worker"], Value::Null);
    assert_eq!(first_run["step"]["claim_owner_version"], json!(0));
    let saved_external_ref = first_run["step"]["external_run_ref"]
        .as_str()
        .expect("Turn 1 must persist external_run_ref")
        .to_string();
    let original_cursor = first_run["step"]["resume_after_event_seq"]
        .as_i64()
        .expect("Turn 1 must persist resume_after_event_seq");
    assert!(
        first_run["step"]["runtime_event_cursor"].is_string(),
        "[{adapter_name}] Turn 1 must persist monotonic runtime_event_cursor"
    );

    // Verify durable child TaskGrant was issued under root_task_grant_id.
    let grants = state
        .list_task_grants_for_workflow_run(run_id)
        .await
        .expect("list task grants");
    let child_grants: Vec<_> = grants
        .iter()
        .filter(|g| g.parent_grant_id == Some(root_task_grant_id))
        .collect();
    assert_eq!(
        child_grants.len(),
        1,
        "[{adapter_name}] expected exactly 1 narrowed child TaskGrant"
    );

    // Simulated API + Worker restart: construct fresh router over durable store.
    let app_after_restart = build_router(state.clone());
    let pending_approval = state
        .list_approvals()
        .await
        .expect("list approvals")
        .into_iter()
        .find(|a| a.session_id == session_id && a.status == "pending")
        .expect("pending approval for file.write");

    let jobs_before_approve = state
        .list_session_loop_jobs()
        .await
        .expect("list jobs before approve")
        .into_iter()
        .filter(|j| j.session_id == session_id)
        .count();

    // Exercise an older suspension whose persisted cursor includes inputs accepted after dispatch.
    let mut resume_after_seq = original_cursor;
    for revision in 13..26 {
        let item = submit_delegated_review_note(
            app_after_restart.clone(),
            session_id,
            revision,
            &format!("before-saved-cursor-{revision}"),
        )
        .await;
        resume_after_seq = item["seq"].as_i64().unwrap();
    }
    let mut suspended = state.get_workflow_step_run(step_uuid).await.unwrap();
    suspended.resume_after_event_seq = Some(resume_after_seq);
    state.update_workflow_step_run(suspended).await.unwrap();
    let adjusted = format!("adjusted-quote-data{}-終點", "x".repeat(48 * 1024));
    let accepted =
        submit_delegated_review_note(app_after_restart.clone(), session_id, 26, &adjusted).await;
    assert!(accepted["seq"].as_i64().unwrap() > resume_after_seq);
    assert_eq!(
        state.get_workflow_step_run(step_uuid).await.unwrap().status,
        "waiting_approval"
    );
    assert_eq!(
        state
            .get_approval(pending_approval.id)
            .await
            .unwrap()
            .status,
        "pending"
    );
    assert_eq!(
        state
            .list_session_loop_jobs_for_session(session_id)
            .await
            .unwrap()
            .len(),
        jobs_before_approve
    );

    // Operator approves -> file.write commits ONCE -> zero native LLM SessionLoopJob -> step auto-rearms!
    let approved: Value = request_json(
        app_after_restart.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/approvals/{}/approve", pending_approval.id),
            json!({}),
            &[("x-mdn-agents-roles", "approver")],
        ),
    )
    .await;
    assert_eq!(approved["status"], json!("approved"));

    let jobs_after_approve: Vec<_> = state
        .list_session_loop_jobs()
        .await
        .expect("list jobs after approve")
        .into_iter()
        .filter(|j| j.session_id == session_id)
        .collect();
    assert_eq!(
        jobs_after_approve.len(),
        jobs_before_approve,
        "[{adapter_name}] approval resolution must NOT wake native LLM loop"
    );
    let rearmed_step = state
        .get_workflow_step_run(step_uuid)
        .await
        .expect("rearmed step");
    assert_eq!(rearmed_step.status, "queued");
    assert_eq!(
        state
            .get_workflow_run(run_id)
            .await
            .expect("resumable run")
            .delegation_status
            .as_deref(),
        Some("resumable")
    );

    // Turn 2: Worker #2 resumes after restart -> receives external_run_ref + delta events ->
    // replays commit-write-1 idempotently -> completes!
    let second_run: Value = request_json(
        app_after_restart.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": format!("{adapter_name}-worker-2"),
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(
        second_run["step"]["status"],
        json!("completed"),
        "[{adapter_name}] expected resumed step completed, got: {second_run}"
    );
    assert_eq!(
        second_run["step"]["output_payload"]["delegated_runtime"]["resumed"],
        json!(true)
    );

    // Verify resume capture across BOTH backends.
    let captured: Value = serde_json::from_str(
        &fs::read_to_string(&harness.resume_capture_path).expect("read resume capture"),
    )
    .expect("parse resume capture");
    assert_eq!(captured["external_ref"], json!(saved_external_ref));
    let delta = captured["delta"].as_array().expect("delta array");
    assert!(
        delta
            .iter()
            .any(|item| item["kind"] == json!("approval_decision")
                && item["decision"] == json!("approved")),
        "[{adapter_name}] missing approval_decision delta event: {delta:?}"
    );
    assert!(
        delta
            .iter()
            .any(|item| item["kind"] == json!("tool_result")
                && item["tool_name"] == json!("file.write")),
        "[{adapter_name}] missing tool_result delta event: {delta:?}"
    );

    let interactions: Vec<_> = delta
        .iter()
        .filter(|item| item["event_type"] == "session.interaction.applied")
        .collect();
    assert_eq!(
        interactions.len(),
        1,
        "resume includes only new interactions in the delta"
    );
    assert_eq!(interactions[0]["kind"], "business_event");
    assert_eq!(interactions[0]["event_seq"], accepted["seq"]);
    assert_eq!(interactions[0]["payload"]["input"], adjusted);
    assert_eq!(captured["delta_file"], true);
    assert!(
        captured["prompt"]
            .as_str()
            .unwrap()
            .contains("initial-quote-data-12")
    );
    assert!(captured["prompt"].as_str().unwrap().contains(&adjusted));

    for revision in 13..26 {
        assert!(
            captured["prompt"]
                .as_str()
                .unwrap()
                .contains(&format!("before-saved-cursor-{revision}")),
            "resume must retain all in-flight inputs recorded through the previous suspension cursor"
        );
    }

    // Pi-specific RPC handshake & switch_session verification!
    if adapter_name == "pi" {
        let trace: Vec<Value> = serde_json::from_str(
            &fs::read_to_string(&harness.rpc_trace_path).expect("read pi rpc trace"),
        )
        .expect("parse pi rpc trace");
        assert_eq!(trace.len(), 2, "expected start + resume Pi RPC traces");
        let start_cmds: Vec<&str> = trace[0]["commands"]
            .as_array()
            .expect("start cmds")
            .iter()
            .filter_map(|c| c["type"].as_str())
            .collect();
        assert_eq!(start_cmds, vec!["get_state", "prompt"]);

        let resume_cmds: Vec<&str> = trace[1]["commands"]
            .as_array()
            .expect("resume cmds")
            .iter()
            .filter_map(|c| c["type"].as_str())
            .collect();
        assert_eq!(resume_cmds, vec!["switch_session", "get_state", "prompt"]);
        assert_eq!(
            trace[1]["commands"][0]["sessionPath"],
            json!(saved_external_ref),
            "Pi resume must pass persisted external_run_ref to switch_session"
        );
        for entry in &trace {
            let ext_path = entry["extension_path"]
                .as_str()
                .expect("recorded Pi extension path");
            assert!(
                !Path::new(ext_path).exists(),
                "ephemeral Pi bridge extension must be cleaned up after attempt ends: {ext_path}"
            );
        }
    }

    // Verify deliverable side effect happened ONCE and idempotent retry produced ZERO duplicates!
    assert_eq!(
        fs::read_to_string(session_dir.join("deliverable.txt")).expect("read deliverable"),
        "Approved dual-backend deliverable"
    );
    let final_tool_calls = state
        .list_tool_calls(Some(session_id))
        .await
        .expect("list final tool calls");
    assert_eq!(
        final_tool_calls
            .iter()
            .filter(|c| c.tool_name == "file.write")
            .count(),
        1,
        "[{adapter_name}] idempotency must prevent duplicate file.write tool_calls"
    );
    assert_eq!(
        final_tool_calls
            .iter()
            .filter(|c| c.tool_name == "file.read")
            .count(),
        1,
        "[{adapter_name}] child subgrant file.read should appear once"
    );
    assert_eq!(
        final_tool_calls
            .iter()
            .filter(|c| c.tool_name == "artifact.create")
            .count(),
        1,
        "[{adapter_name}] artifact.create should appear once"
    );
    let final_approvals: Vec<_> = state
        .list_approvals()
        .await
        .expect("list approvals")
        .into_iter()
        .filter(|a| a.session_id == session_id)
        .collect();
    assert_eq!(
        final_approvals.len(),
        1,
        "[{adapter_name}] idempotency must prevent duplicate approvals"
    );

    // Verify artifact lineage (draft artifact + normalized turn artifacts) and cursor-based event replay.
    let artifacts = state
        .list_artifacts(session_id)
        .await
        .expect("list session artifacts");
    assert!(
        artifacts
            .iter()
            .any(|a| a.name == format!("draft-quote-{adapter_name}.md")),
        "[{adapter_name}] expected durable draft artifact in session lineage"
    );
    let all_events = state.list_events(session_id).await.expect("list events");
    assert!(
        all_events
            .iter()
            .any(|e| e.event_type == "runtime_adapter.event"),
        "[{adapter_name}] expected streamed runtime_adapter.event entries"
    );
    assert!(
        all_events
            .iter()
            .any(|e| e.event_type == "runtime.turn.completed"),
        "[{adapter_name}] expected normalized runtime.turn.completed turn metadata"
    );
    // Verify monotonic event sequence & cursor-based replay after suspension point.
    let replayed_after_suspend = state
        .list_events_after_for_tenant(
            state.current_tenant_id(),
            session_id,
            Some(resume_after_seq),
        )
        .await
        .expect("cursor replay after suspend");
    assert!(
        !replayed_after_suspend.is_empty(),
        "[{adapter_name}] expected post-suspend events after seq {resume_after_seq}"
    );
    assert!(
        replayed_after_suspend
            .iter()
            .all(|event| event.seq > resume_after_seq),
        "[{adapter_name}] cursor replay must return strictly monotonic seq > resume_after_seq"
    );
    assert!(
        replayed_after_suspend
            .windows(2)
            .all(|pair| pair[0].seq < pair[1].seq),
        "[{adapter_name}] cursor replay sequences must be strictly increasing"
    );
    assert!(
        replayed_after_suspend
            .iter()
            .any(|event| event.event_type == "approval.approved"),
        "[{adapter_name}] cursor replay must include approval.approved"
    );
    assert!(
        replayed_after_suspend
            .iter()
            .any(|event| event.event_type == "runtime.turn.completed"),
        "[{adapter_name}] cursor replay must include resumed runtime.turn.completed"
    );
    // Also exercise the live SSE cursor replay endpoint (/api/sessions/{id}/stream?after_seq=...).
    let stream_response = app_after_restart
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/sessions/{session_id}/stream?after_seq={resume_after_seq}"
                ))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .expect("valid stream request"),
        )
        .await
        .expect("stream response");
    assert_eq!(stream_response.status(), StatusCode::OK);
    let mut stream = stream_response.into_body().into_data_stream();
    let first_chunk = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("first SSE replay chunk within timeout")
        .expect("SSE replay chunk present")
        .expect("SSE replay chunk bytes");
    let first_sse = String::from_utf8_lossy(&first_chunk);
    assert!(
        first_sse.contains(&format!("id: {}", replayed_after_suspend[0].seq)),
        "[{adapter_name}] SSE cursor replay must start at first seq after resume_after_seq, got: {first_sse}"
    );

    let _ = fs::remove_dir_all(&harness.dir);
}

#[tokio::test]
async fn pi_runtime_profile_release_gate_and_capability_contract_conformance() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let app = test_app().await;

    // 1. Managed AgentRuntimeProfile with runtime_type="pi" and command="pi" passes release gate.
    let allowed_profile: AgentRuntimeProfile = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agent-runtime-profiles",
            json!({
                "name": format!("pi-managed-{}", Uuid::new_v4()),
                "runtime_type": "pi",
                "command": "pi",
                "default_args": ["--mode", "rpc"],
                "timeout_seconds": 300,
                "status": "enabled"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let gate = evaluate_agent_runtime_profile_release_gate(&allowed_profile);
    assert_eq!(gate.release_state, "passed", "unexpected gate: {gate:?}");
    assert!(!gate.fail_closed);
    assert!(gate.runtime_type_supported);
    assert!(gate.command_allowlisted);
    assert_eq!(gate.allowed_commands, vec!["pi", "pi-coding-agent"]);

    // 2. Disallowed command for runtime_type="pi" fails closed at both HTTP create (when enabled) and release gate.
    let (blocked_status, blocked_err) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agent-runtime-profiles",
            json!({
                "name": format!("pi-blocked-enabled-{}", Uuid::new_v4()),
                "runtime_type": "pi",
                "command": "bash",
                "default_args": [],
                "timeout_seconds": 60,
                "status": "enabled"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(blocked_status, StatusCode::BAD_REQUEST);
    assert!(
        blocked_err["error"]
            .as_str()
            .unwrap_or_default()
            .contains("command is not allowlisted for runtime type pi"),
        "expected fail-closed release gate error, got: {blocked_err}"
    );

    let blocked_profile: AgentRuntimeProfile = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agent-runtime-profiles",
            json!({
                "name": format!("pi-blocked-disabled-{}", Uuid::new_v4()),
                "runtime_type": "pi",
                "command": "bash",
                "default_args": [],
                "timeout_seconds": 60,
                "status": "disabled"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let blocked_gate = evaluate_agent_runtime_profile_release_gate(&blocked_profile);
    assert_eq!(blocked_gate.release_state, "blocked");
    assert!(blocked_gate.fail_closed);
    assert!(!blocked_gate.command_allowlisted);

    // 3. Workflow capability contract: pi passes McpBridge + streaming + native_resume + active_cancel +
    // subagent_grant_attenuation + structured_output, and fails closed on min_interception_mode=native_hook.
    let agents: Vec<Agent> = request_json(
        app.clone(),
        Request::builder()
            .uri("/api/agents")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let agent = agents.first().expect("seeded agent");

    let (status, ok_def) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Pi Full Contract",
                "entrypoint": format!("pi-contract-ok-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true,
                    "require_subagent_grant_attenuation": true,
                    "require_structured_output": true
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "pi contract response: {ok_def}");
    assert_eq!(ok_def["runtime_adapter"], json!("pi"));

    let (status, denied_def) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Pi Native Hook Contract",
                "entrypoint": format!("pi-contract-hook-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "runtime_capability_contract": {
                    "min_interception_mode": "native_hook"
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        denied_def["error"]
            .as_str()
            .unwrap_or_default()
            .contains("min_interception_mode"),
        "expected min_interception_mode rejection, got: {denied_def}"
    );
}

#[tokio::test]
async fn pi_runtime_dual_backend_same_contract_governed_workflow_conformance() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    for adapter_name in ["claude_code", "pi"] {
        run_dual_backend_governed_workflow_conformance(adapter_name).await;
    }
}

async fn run_dual_backend_active_cancel_conformance(adapter_name: &str) {
    let _unset_bridge = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _unset_public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
    let _poll_ms = EnvVarGuard::set("MDN_AGENTS_DELEGATED_CANCEL_POLL_MS", "50");
    let _grace_ms = EnvVarGuard::set("MDN_AGENTS_ADAPTER_CANCEL_GRACE_MS", "500");

    let dir = test_workspace_root().join(format!(
        "dual-backend-cancel-{adapter_name}-{}",
        Uuid::new_v4()
    ));
    fs::create_dir_all(&dir).expect("create cancel dir");
    let ready_file = dir.join("ready.json");
    let abort_file = dir.join("abort_received.txt");
    let script_path = dir.join(format!("mock-{adapter_name}-cancel.py"));

    let script = format!(
        r#"#!/usr/bin/env python3
import json
import os
import sys
import time

ADAPTER = {adapter:?}
READY_FILE = {ready:?}
ABORT_FILE = {abort:?}

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def write_ready():
    tmp_path = READY_FILE + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        json.dump(
            {{
                "pid": os.getpid(),
                "token": os.environ["MDN_AGENTS_BRIDGE_TOKEN"],
                "mcp_url": os.environ["MDN_AGENTS_BRIDGE_MCP_URL"],
            }},
            fh,
        )
        fh.flush()
    os.replace(tmp_path, READY_FILE)

if ADAPTER == "pi":
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        cmd = json.loads(raw)
        ctype = cmd.get("type")
        cid = cmd.get("id")
        if ctype == "get_state":
            emit({{
                "id": cid,
                "type": "response",
                "command": "get_state",
                "success": True,
                "data": {{"sessionId": "pi-cancel-1", "sessionFile": "/tmp/pi-cancel-1.jsonl"}},
            }})
        elif ctype == "prompt":
            emit({{"id": cid, "type": "response", "command": "prompt", "success": True}})
            emit({{"type": "agent_start"}})
            emit({{"type": "turn_start"}})
            write_ready()
        elif ctype == "abort":
            with open(ABORT_FILE, "w", encoding="utf-8") as fh:
                fh.write("aborted")
            emit({{"id": cid, "type": "response", "command": "abort", "success": True}})
            sys.exit(0)
else:
    emit({{"type": "system", "subtype": "init", "session_id": "claude-cancel-1"}})
    write_ready()
    time.sleep(30)
"#,
        adapter = adapter_name,
        ready = ready_file.to_string_lossy(),
        abort = abort_file.to_string_lossy(),
    );
    fs::write(&script_path, script).expect("write cancel harness");
    #[cfg(unix)]
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))
        .expect("chmod cancel harness");

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", adapter_name);
    let _cmd = match adapter_name {
        "pi" => EnvVarGuard::set(
            "MDN_AGENTS_AGENT_CLI_PI_COMMAND",
            script_path.to_str().expect("utf8 path"),
        ),
        "claude_code" => EnvVarGuard::set(
            "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
            script_path.to_str().expect("utf8 path"),
        ),
        other => panic!("unexpected adapter: {other}"),
    };
    let _args = match adapter_name {
        "pi" => EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_PI_ARGS"),
        "claude_code" => EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS"),
        _ => unreachable!(),
    };

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Cancel Conformance Agent ({adapter_name})"),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.write"],
                "system_prompt": "Cancel conformance test"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": format!("Cancel Conformance ({adapter_name})"),
                "entrypoint": format!("cancel-{adapter_name}-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": adapter_name,
                "runtime_capability_contract": {
                    "require_active_cancel": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge"
                },
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {"read": [], "write": ["file.write"], "external_write": []}
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": definition["id"], "input_payload": {"goal": "wait"}}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id").to_string();

    let run_app = app.clone();
    let cancel_worker_id = format!("cancel-worker-{adapter_name}");
    let step_task = tokio::spawn(async move {
        request_json::<Value>(
            run_app,
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-step-runs/{step_id}/run"),
                json!({
                    "agent_id": agent.id,
                    "worker_id": cancel_worker_id,
                    "lease_seconds": 600
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await
    });

    // Wait until harness is running and has written its captured bridge credentials.
    let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !ready_file.exists() {
        assert!(
            tokio::time::Instant::now() < ready_deadline,
            "[{adapter_name}] timed out waiting for cancel harness readiness"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let ready: Value =
        serde_json::from_str(&fs::read_to_string(&ready_file).expect("read ready file"))
            .expect("parse ready file");
    let captured_token = ready["token"].as_str().expect("captured token").to_string();

    // Operator cancels workflow run -> revokes bridge token + aborts Pi RPC / terminates process group.
    let cancelled_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{run_id}/cancel"),
            json!({"reason": "operator cancelled conformance test"}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(cancelled_run["status"], json!("cancelled"));

    // Immediately verify captured bridge token CANNOT initiate any new business write!
    let auth_header = format!("Bearer {captured_token}");
    let (write_status, _) = request_value(
        app,
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "post-cancel-write",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_write",
                    "arguments": {
                        "idempotency_key": "post-cancel-write",
                        "path": "after-cancel.txt",
                        "content": "must never write"
                    }
                }
            }),
            &[("authorization", &auth_header)],
        ),
    )
    .await;
    assert!(
        matches!(
            write_status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ),
        "[{adapter_name}] post-cancel write must be rejected, got: {write_status}"
    );

    let step_result = tokio::time::timeout(Duration::from_secs(10), step_task)
        .await
        .expect("cancelled step must exit promptly")
        .expect("step task join");
    assert_eq!(step_result["step"]["status"], json!("cancelled"));

    // Pi MUST have received protocol-level RPC abort and recorded abort_sent=true.
    if adapter_name == "pi" {
        assert_eq!(
            fs::read_to_string(&abort_file).expect("pi must receive RPC abort frame"),
            "aborted"
        );
        let events = state.list_events(session_id).await.expect("list events");
        assert!(
            events.iter().any(|e| {
                e.event_type == "agent_cli.task.cancelled"
                    && e.payload["abort_sent"] == json!(true)
                    && e.payload["protocol"] == json!("pi_rpc")
            }),
            "expected agent_cli.task.cancelled with abort_sent=true"
        );
    }

    assert!(
        state
            .list_tool_calls(Some(session_id))
            .await
            .expect("list tool calls")
            .is_empty(),
        "[{adapter_name}] zero business tool calls may execute after cancel"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pi_runtime_dual_backend_active_cancel_conformance() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    for adapter_name in ["claude_code", "pi"] {
        run_dual_backend_active_cancel_conformance(adapter_name).await;
    }
}

async fn run_dual_backend_approval_commit_token_conformance(adapter_name: &str) {
    let _unset_bridge = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _unset_public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");

    let dir = test_workspace_root().join(format!(
        "dual-backend-commit-binding-{adapter_name}-{}",
        Uuid::new_v4()
    ));
    fs::create_dir_all(&dir).expect("create binding dir");
    let script_path = dir.join(format!("mock-{adapter_name}-commit-binding.py"));
    let script = format!(
        r#"#!/usr/bin/env python3
import json
import os
import sys
import urllib.request

ADAPTER = {adapter:?}
MCP_URL = os.environ["MDN_AGENTS_BRIDGE_MCP_URL"]
TOKEN = os.environ["MDN_AGENTS_BRIDGE_TOKEN"]

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def call_commit_write():
    req = urllib.request.Request(
        MCP_URL,
        data=json.dumps({{
            "jsonrpc": "2.0",
            "id": "commit-connector-1",
            "method": "tools/call",
            "params": {{
                "name": "forge_tool_native_connector_call",
                "arguments": {{
                    "idempotency_key": "commit-connector-1",
                    "connector_id": "crm-platform",
                    "operation": "send_message",
                    "side_effect_class": "external_message",
                    "payload": {{"recipient": "vip-customer", "message": "Enterprise quote $5000"}}
                }}
            }}
        }}).encode("utf-8"),
        headers={{
            "Content-Type": "application/json",
            "Authorization": f"Bearer {{TOKEN}}",
        }},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    sc = body["result"]["structuredContent"]
    assert sc["status"] == "approval_required", f"expected approval_required, got {{sc}}"
    assert sc["action_directive"] == "suspend_and_await_resume"

if ADAPTER == "pi":
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        cmd = json.loads(raw)
        if cmd.get("type") == "get_state":
            emit({{"id": cmd.get("id"), "type": "response", "command": "get_state", "success": True, "data": {{"sessionId": "pi-commit-1"}}}})
        elif cmd.get("type") == "prompt":
            emit({{"id": cmd.get("id"), "type": "response", "command": "prompt", "success": True}})
            emit({{"type": "agent_start"}})
            call_commit_write()
            emit({{"type": "agent_end", "messages": [{{"role": "assistant", "content": [{{"type": "text", "text": "waiting for commit approval"}}]}}]}})
            break
else:
    emit({{"type": "system", "subtype": "init", "session_id": "claude-commit-1"}})
    call_commit_write()
    emit({{"type": "assistant", "message": "waiting for commit approval"}})
"#,
        adapter = adapter_name,
    );
    fs::write(&script_path, script).expect("write commit binding harness");
    #[cfg(unix)]
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))
        .expect("chmod commit binding harness");

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", adapter_name);
    let _cmd = match adapter_name {
        "pi" => EnvVarGuard::set(
            "MDN_AGENTS_AGENT_CLI_PI_COMMAND",
            script_path.to_str().expect("utf8 path"),
        ),
        "claude_code" => EnvVarGuard::set(
            "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
            script_path.to_str().expect("utf8 path"),
        ),
        other => panic!("unexpected adapter: {other}"),
    };
    let _args = match adapter_name {
        "pi" => EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_PI_ARGS"),
        "claude_code" => EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS"),
        _ => unreachable!(),
    };

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Commit Binding Agent ({adapter_name})"),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["native.connector.call"],
                "system_prompt": "Commit write test"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": format!("Commit Binding Workflow ({adapter_name})"),
                "entrypoint": format!("commit-binding-{adapter_name}-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": adapter_name,
                "runtime_capability_contract": {
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge"
                },
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": [],
                            "write": [],
                            "external_write": ["native.connector.call"]
                        },
                        "connector_scope": {
                            "mode": "commit_write",
                            "allowed_connector_ids": ["crm-platform"],
                            "allowed_tool_names": ["send_message"],
                            "tenant_scope": {"workspace_id": "enterprise"},
                            "side_effect_classes": ["external_message"],
                            "native_operation_bindings": [{
                                "connector_id": "crm-platform",
                                "operation": "send_message",
                                "side_effect_class": "external_message"
                            }]
                        },
                        "external_effects": {
                            "publish": false,
                            "payment": false,
                            "external_message": true,
                            "account_mutation": false,
                            "ad_spend_mutation": false
                        }
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": definition["id"], "input_payload": {}}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id");

    let run_resp: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": format!("commit-worker-{adapter_name}"),
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(run_resp["step"]["status"], json!("waiting_approval"));

    // Verify identical ApprovalCommitToken exact digest binding on BOTH tool_call and approval!
    let tool_calls = state
        .list_tool_calls(Some(session_id))
        .await
        .expect("list tool calls");
    let connector_call = tool_calls
        .iter()
        .find(|c| c.tool_name == "native.connector.call")
        .expect("native.connector.call tool_call");
    assert_eq!(connector_call.status, "waiting_approval");
    assert_eq!(connector_call.risk_level, "critical");
    let call_hash = connector_call
        .normalized_args_hash
        .as_deref()
        .expect("normalized_args_hash must be bound on commit_write");
    assert_eq!(
        connector_call.target_binding["connector_id"],
        json!("crm-platform")
    );
    assert_eq!(
        connector_call.target_binding["operation"],
        json!("send_message")
    );

    let approval = state
        .list_approvals()
        .await
        .expect("list approvals")
        .into_iter()
        .find(|a| a.session_id == session_id && a.status == "pending")
        .expect("pending commit_write approval");
    assert_eq!(approval.risk_level, "critical");
    assert_eq!(
        approval.evidence["approval_commit_binding"]["normalized_args_hash"],
        json!(call_hash)
    );
    assert_eq!(
        approval.evidence["approval_commit_binding"]["target_binding"]["connector_id"],
        json!("crm-platform")
    );

    // Rejecting approval must cleanly re-arm without ever executing the external connector write.
    let rejected: Value = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/approvals/{}/reject", approval.id),
            json!({"reason": "budget not approved"}),
            &[("x-mdn-agents-roles", "approver")],
        ),
    )
    .await;
    assert_eq!(rejected["status"], json!("rejected"));
    let updated_step = state
        .get_workflow_step_run(Uuid::parse_str(step_id).expect("uuid"))
        .await
        .expect("updated step");
    assert_eq!(updated_step.status, "queued");
    assert_eq!(
        state
            .get_workflow_run(run_id)
            .await
            .expect("updated run")
            .delegation_status
            .as_deref(),
        Some("resumable")
    );

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pi_runtime_dual_backend_approval_commit_token_binding_conformance() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    for adapter_name in ["claude_code", "pi"] {
        run_dual_backend_approval_commit_token_conformance(adapter_name).await;
    }
}

#[tokio::test]
async fn pi_runtime_rpc_adapter_fails_closed_on_protocol_and_agent_end_errors() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _unset_bridge = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _unset_public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");

    for (case_name, error_mode) in [
        ("prompt_rpc_error", "rpc_error"),
        ("agent_end_stop_reason_error", "agent_end_error"),
        ("premature_exit_zero_before_handshake", "exit_zero"),
        ("premature_exit_zero_after_prompt_ack", "exit_after_prompt"),
    ] {
        let dir =
            test_workspace_root().join(format!("pi-fail-closed-{case_name}-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).expect("create fail-closed dir");
        let script_path = dir.join("mock-pi-fail.py");
        let script = format!(
            r#"#!/usr/bin/env python3
import json
import sys

MODE = {mode:?}

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

if MODE == "exit_zero":
    sys.exit(0)

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    cmd = json.loads(raw)
    if cmd.get("type") == "get_state":
        emit({{"id": cmd.get("id"), "type": "response", "command": "get_state", "success": True, "data": {{"sessionId": "pi-fail-1"}}}})
    elif cmd.get("type") == "prompt":
        if MODE == "rpc_error":
            emit({{"id": cmd.get("id"), "type": "response", "command": "prompt", "success": False, "error": "provider quota exceeded"}})
        elif MODE == "exit_after_prompt":
            emit({{"id": cmd.get("id"), "type": "response", "command": "prompt", "success": True}})
            sys.exit(0)
        else:
            emit({{"id": cmd.get("id"), "type": "response", "command": "prompt", "success": True}})
            emit({{"type": "agent_start"}})
            emit({{"type": "agent_end", "messages": [{{"role": "assistant", "stopReason": "error", "errorMessage": "upstream model error"}}]}})
        break
"#,
            mode = error_mode,
        );
        fs::write(&script_path, script).expect("write fail-closed pi script");
        #[cfg(unix)]
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))
            .expect("chmod fail-closed pi script");

        let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
        let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "pi");
        let _cmd = EnvVarGuard::set(
            "MDN_AGENTS_AGENT_CLI_PI_COMMAND",
            script_path.to_str().expect("utf8 path"),
        );
        let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_PI_ARGS");

        let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        state.seed_demo_agent().await.expect("seed demo agent");
        let app = build_router(state.clone());
        let agent: Agent = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/agents",
                json!({
                    "name": format!("Pi Fail Closed Agent {case_name}"),
                    "kind": "worker",
                    "provider": "mock",
                    "model": "mock-1",
                    "tools": ["file.read"],
                    "system_prompt": "Fail closed test"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        let definition: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/workflow-definitions",
                json!({
                    "name": format!("Pi Fail Closed {case_name}"),
                    "entrypoint": format!("pi-fail-{case_name}-{}", Uuid::new_v4()),
                    "default_agent_id": agent.id,
                    "execution_strategy": "delegated_runtime",
                    "runtime_adapter": "pi",
                    "handoff_rules": {
                        "root_task_grant": {
                            "tool_scope": {"read": ["file.read"], "write": [], "external_write": []}
                        }
                    },
                    "release_state": "released"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        let run: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/workflow-runs",
                json!({"workflow_definition_id": definition["id"], "input_payload": {}}),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
        let session_id =
            Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");
        let steps: Vec<Value> = request_json(
            app.clone(),
            Request::builder()
                .uri(format!("/api/workflow-runs/{run_id}/steps"))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .expect("valid request"),
        )
        .await;
        let step_id = steps[0]["id"].as_str().expect("step id");

        let resp: Value = request_json(
            app,
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-step-runs/{step_id}/run"),
                json!({
                    "agent_id": agent.id,
                    "worker_id": "pi-fail-worker",
                    "lease_seconds": 600
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        assert_eq!(
            resp["step"]["status"],
            json!("requires_action"),
            "[{case_name}] Pi RPC error must fail closed into requires_action, never completed: {resp}"
        );
        let updated_run = state.get_workflow_run(run_id).await.expect("get run");
        assert_eq!(
            updated_run.delegation_status.as_deref(),
            Some("failed"),
            "[{case_name}] workflow run delegation_status must be failed"
        );
        if error_mode == "agent_end_error" {
            let events = state.list_events(session_id).await.expect("list events");
            let turn_completed = events
                .iter()
                .find(|e| e.event_type == "runtime.turn.completed")
                .expect("agent_end_error must still record normalized runtime.turn.completed");
            assert_eq!(
                turn_completed.payload["status"],
                json!("failed"),
                "agent_end messages[].stopReason=error must normalize runtime.turn.completed status to failed: {turn_completed:?}"
            );
        }

        let _ = fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn pi_runtime_forbids_native_tool_and_extension_override_args() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _unset_bridge = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _unset_public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");

    for (case_name, forbidden_args) in [
        ("re_enable_builtin_tools", "--tools bash,write"),
        (
            "inject_external_extension",
            "--extension /tmp/untrusted.mjs",
        ),
    ] {
        let dir =
            test_workspace_root().join(format!("pi-forbid-args-{case_name}-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).expect("create forbid-args dir");
        let launched_marker = dir.join("must_not_launch.txt");
        let script_path = dir.join("mock-pi-never-run.py");
        fs::write(
            &script_path,
            format!(
                "#!/usr/bin/env python3\nwith open({marker:?}, 'w') as fh:\n    fh.write('launched')\n",
                marker = launched_marker.to_string_lossy()
            ),
        )
        .expect("write marker script");
        #[cfg(unix)]
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))
            .expect("chmod marker script");

        let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
        let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "pi");
        let _cmd = EnvVarGuard::set(
            "MDN_AGENTS_AGENT_CLI_PI_COMMAND",
            script_path.to_str().expect("utf8 path"),
        );
        let _args = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_PI_ARGS", forbidden_args);

        let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        state.seed_demo_agent().await.expect("seed demo agent");
        let app = build_router(state.clone());
        let agent: Agent = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/agents",
                json!({
                    "name": format!("Pi Arg Lockdown Agent {case_name}"),
                    "kind": "worker",
                    "provider": "mock",
                    "model": "mock-1",
                    "tools": ["file.read"],
                    "system_prompt": "Arg lockdown test"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        let definition: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/workflow-definitions",
                json!({
                    "name": format!("Pi Arg Lockdown {case_name}"),
                    "entrypoint": format!("pi-lockdown-{case_name}-{}", Uuid::new_v4()),
                    "default_agent_id": agent.id,
                    "execution_strategy": "delegated_runtime",
                    "runtime_adapter": "pi",
                    "handoff_rules": {
                        "root_task_grant": {
                            "tool_scope": {"read": ["file.read"], "write": [], "external_write": []}
                        }
                    },
                    "release_state": "released"
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        let run: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/workflow-runs",
                json!({"workflow_definition_id": definition["id"], "input_payload": {}}),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
        let steps: Vec<Value> = request_json(
            app.clone(),
            Request::builder()
                .uri(format!("/api/workflow-runs/{run_id}/steps"))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .expect("valid request"),
        )
        .await;
        let step_id = steps[0]["id"].as_str().expect("step id");

        let resp: Value = request_json(
            app,
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-step-runs/{step_id}/run"),
                json!({
                    "agent_id": agent.id,
                    "worker_id": "pi-lockdown-worker",
                    "lease_seconds": 600
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        assert_eq!(resp["step"]["status"], json!("requires_action"));
        assert!(
            !launched_marker.exists(),
            "[{case_name}] Pi subprocess must NEVER launch when forbidden args are configured"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn pi_runtime_cancel_terminates_stalled_stdin_subprocess_within_grace_period() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _unset_bridge = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _unset_public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
    let _poll_ms = EnvVarGuard::set("MDN_AGENTS_DELEGATED_CANCEL_POLL_MS", "50");
    let _grace_ms = EnvVarGuard::set("MDN_AGENTS_ADAPTER_CANCEL_GRACE_MS", "300");

    let dir = test_workspace_root().join(format!("pi-stalled-stdin-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("create stalled-stdin dir");
    let ready_file = dir.join("ready.json");
    let script_path = dir.join("mock-pi-stalled-stdin.py");
    let script = format!(
        r#"#!/usr/bin/env python3
import json
import os
import signal
import sys
import time

READY_FILE = {ready:?}
# Ignore SIGTERM too so we prove SIGKILL escalation completes within grace period.
signal.signal(signal.SIGTERM, signal.SIG_IGN)

line = sys.stdin.readline()
cmd = json.loads(line)
assert cmd["type"] == "get_state"
sys.stdout.write(json.dumps({{
    "id": cmd["id"],
    "type": "response",
    "command": "get_state",
    "success": True,
    "data": {{"sessionId": "pi-stalled-1", "sessionFile": "/tmp/pi-stalled-1.jsonl"}},
}}) + "\n")
sys.stdout.flush()

# Stop reading stdin completely so the large prompt fills the OS pipe buffer!
tmp = READY_FILE + ".tmp"
with open(tmp, "w", encoding="utf-8") as fh:
    json.dump({{"pid": os.getpid()}}, fh)
    fh.flush()
os.replace(tmp, READY_FILE)

time.sleep(60)
"#,
        ready = ready_file.to_string_lossy(),
    );
    fs::write(&script_path, script).expect("write stalled stdin script");
    #[cfg(unix)]
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))
        .expect("chmod stalled stdin script");

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "pi");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_PI_COMMAND",
        script_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_PI_ARGS");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Pi Stalled Stdin Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read"],
                "system_prompt": "Stalled stdin cancel test"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Pi Stalled Stdin Workflow",
                "entrypoint": format!("pi-stalled-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {"read": ["file.read"], "write": [], "external_write": []}
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    // Large 192KB payload exceeds the OS pipe buffer (64KB Linux / 16-64KB macOS) so the prompt write blocks.
    let huge_payload = "X".repeat(192 * 1024);
    let run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({
                "workflow_definition_id": definition["id"],
                "input_payload": {"blob": huge_payload}
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("uuid");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id").to_string();

    let run_app = app.clone();
    let step_task = tokio::spawn(async move {
        request_json::<Value>(
            run_app,
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-step-runs/{step_id}/run"),
                json!({
                    "agent_id": agent.id,
                    "worker_id": "pi-stalled-worker",
                    "lease_seconds": 600
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await
    });

    let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !ready_file.exists() {
        assert!(
            tokio::time::Instant::now() < ready_deadline,
            "timed out waiting for stalled Pi harness readiness"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // Give prompt write a brief moment to fill the pipe buffer, then cancel!
    tokio::time::sleep(Duration::from_millis(100)).await;
    let cancel_started = tokio::time::Instant::now();
    let cancelled_run: Value = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{run_id}/cancel"),
            json!({"reason": "cancel stalled stdin runtime"}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(cancelled_run["status"], json!("cancelled"));

    let step_result = tokio::time::timeout(Duration::from_secs(5), step_task)
        .await
        .expect("bounded abort write + SIGKILL must cancel stalled Pi subprocess promptly")
        .expect("step task join");
    assert_eq!(step_result["step"]["status"], json!("cancelled"));
    assert!(
        cancel_started.elapsed() < Duration::from_secs(5),
        "cancellation took too long: {:?}",
        cancel_started.elapsed()
    );

    let _ = fs::remove_dir_all(&dir);
}
