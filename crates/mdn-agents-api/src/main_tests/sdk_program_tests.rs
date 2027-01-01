use super::*;

const PROGRAMS: &str = "MDN_AGENTS_SDK_PROGRAMS";

fn post(uri: &str, body: Value, role: &str) -> Request<Body> {
    json_request_with_headers("POST", uri, body, &[("x-mdn-agents-roles", role)])
}

fn executable(dir: &Path, name: &str, source: &str) -> PathBuf {
    let path = dir.join(name);
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../sdk")
        .canonicalize()
        .unwrap();
    fs::write(&path, source.replace("__SDK__", sdk.to_str().unwrap())).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    path
}

struct ProgramRun {
    app: Router,
    run: WorkflowRun,
    step: WorkflowStepRun,
}

impl ProgramRun {
    async fn new(state: &AppState, name: &str, path: &Path, environment: bool) -> Self {
        Self::with_types(state, name, path, environment, "sdk_program", "sdk_program").await
    }

    async fn with_types(
        state: &AppState,
        name: &str,
        path: &Path,
        environment: bool,
        profile_type: &str,
        adapter: &str,
    ) -> Self {
        let app = build_router(state.clone());
        let profile: AgentRuntimeProfile = request_json(
            app.clone(),
            post(
                "/api/agent-runtime-profiles",
                json!({"name":name, "runtime_type":profile_type, "command":path,
                "default_args":["--trusted-option"], "env":{}}),
                "admin",
            ),
        )
        .await;
        let environment_id = if environment {
            let env: Environment = request_json(
                app.clone(),
                post(
                    "/api/environments",
                    json!({"name":name, "runtime_profile_id":profile.id}),
                    "admin",
                ),
            )
            .await;
            Some(env.id)
        } else {
            None
        };
        let agent: Agent = request_json(
            app.clone(),
            post(
                "/api/agents",
                json!({"name":name, "kind":"worker", "provider":"mock", "model":"mock-1",
                "runtime_profile_id": (!environment).then_some(profile.id),
                "tools":["file.read","file.write"], "system_prompt":"Use the bridge."}),
                "admin",
            ),
        )
        .await;
        let definition: WorkflowDefinition = request_json(app.clone(), post(
            "/api/workflow-definitions", json!({
                "name":name, "entrypoint":name, "default_agent_id":agent.id,
                "default_environment_id":environment_id, "execution_strategy":"delegated_runtime",
                "runtime_adapter":adapter, "release_state":"released",
                "runtime_capability_contract":{"require_native_resume":true,
                    "require_active_cancel":true,"min_interception_mode":"mcp_bridge"},
                "handoff_rules":{"root_task_grant":{"tool_scope":{
                    "read":["file.read"],"write":["file.write"],"external_write":[]}}}
            }), "admin"
        )).await;
        let run: WorkflowRun = request_json(
            app.clone(),
            post(
                "/api/workflow-runs",
                json!({"workflow_definition_id":definition.id,
                "input_payload":{"objective":"Read the packet"}}),
                "operator",
            ),
        )
        .await;
        let step = state
            .list_workflow_step_runs(run.id)
            .await
            .unwrap()
            .remove(0);
        Self { app, run, step }
    }

    async fn execute(&self) -> Value {
        request_json(
            self.app.clone(),
            post(
                &format!("/api/workflow-step-runs/{}/run", self.step.id),
                json!({"agent_id":self.step.agent_id, "worker_id":"program-worker"}),
                "operator",
            ),
        )
        .await
    }
}

fn completed(response: &Value) -> &Value {
    let output = &response["step"]["output_payload"]["delegated_runtime"];
    assert_eq!(
        response["step"]["status"], "completed",
        "{}",
        output["reason"]
    );
    assert_eq!(output["agent_cli"]["runtime_final_artifact_count"], 1);
    &output["agent_cli"]
}

#[tokio::test]
async fn sdk_program_requires_an_exact_operator_path_and_empty_env() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let app = build_router(test_state_with_worker(Arc::new(InlineExecutionWorker)));
    for (list, path, env, reason) in [
        ("", "/opt/reports", json!({}), PROGRAMS),
        ("/opt/reports", "/opt/other", json!({}), PROGRAMS),
        ("/opt/reports", "/other/reports", json!({}), PROGRAMS),
        ("/opt/reports", "/opt/./reports", json!({}), PROGRAMS),
        ("/opt/reports", "/opt/reports ", json!({}), PROGRAMS),
        ("reports", "reports", json!({}), "absolute"),
        (
            "/opt/reports",
            "/opt/reports",
            json!({"SETTING":"value"}),
            "env",
        ),
    ] {
        let _allow = EnvVarGuard::set(PROGRAMS, list);
        let (status, error) = request_value(
            app.clone(),
            post(
                "/api/agent-runtime-profiles",
                json!({"name":"reports", "runtime_type":"sdk_program", "command":path, "env":env}),
                "admin",
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(error.to_string().contains(reason), "{error}");
    }
}

#[tokio::test]
async fn sdk_program_node_and_python_use_their_own_bound_profile_and_real_bridge() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _base = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
    let dir = tempfile::tempdir().unwrap();
    let node = executable(
        dir.path(),
        "read.mjs",
        r#"#!/usr/bin/env node
import {runGovernedProgram} from "__SDK__/typescript/src/index.ts";
await runGovernedProgram(async ({task, step, resume, bridge}) => {
  if (!task.includes("Read the packet") || resume || !process.env.MDN_AGENTS_AGENT_TASK_FILE ||
      process.env.MDN_AGENTS_AGENT_TASK || process.argv.slice(2).join() !== "--trusted-option") throw Error();
  const {structuredContent} = await bridge.readContext();
  return ["node", step.workflow_step_run_id, structuredContent.context_packet_id].join(" ");
});
"#,
    );
    let python = executable(
        dir.path(),
        "read.py",
        r#"#!/usr/bin/env python3
import os, sys
sys.dont_write_bytecode = True
sys.path.insert(0, "__SDK__/python/src")
from mdn_agent_sdk import run_governed_program
def read(ctx):
    assert "Read the packet" in ctx.task and ctx.resume is None
    assert os.environ["MDN_AGENTS_AGENT_TASK_FILE"] and "MDN_AGENTS_AGENT_TASK" not in os.environ
    assert sys.argv[1:] == ["--trusted-option"]
    packet = ctx.bridge.read_context()["structuredContent"]["context_packet_id"]
    return " ".join(["python", ctx.step["workflow_step_run_id"], packet])
run_governed_program(read)
"#,
    );
    let _allow = EnvVarGuard::set(
        PROGRAMS,
        &format!("{}:{}", node.display(), python.display()),
    );
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let first = ProgramRun::new(&state, "node-reader", &node, false).await;
    let second = ProgramRun::new(&state, "python-reader", &python, true).await;
    for (program, language) in [(first, "node"), (second, "python")] {
        let response = program.execute().await;
        let result = completed(&response);
        assert_eq!(result["profile"], format!("{language}-reader"));
        let expected = format!(
            "{language} {} {}",
            program.step.id,
            response["context_packet"]["id"].as_str().unwrap()
        );
        assert!(result["stdout"].as_str().unwrap().contains(&expected));
        assert!(!result.to_string().contains("mf_rtb_"));
        let events = state
            .list_events(program.run.primary_session_id)
            .await
            .unwrap();
        let answer = events
            .iter()
            .find(|event| event.event_type == "runtime.final")
            .unwrap();
        assert_eq!(answer.payload["final_message"], expected);
    }
}

#[tokio::test]
async fn sdk_program_removed_after_enable_cannot_start_a_pinned_version() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = executable(dir.path(), "reader", "#!/bin/sh\ntouch started\n");
    let allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let program = ProgramRun::new(&state, "reader", &path, false).await;
    drop(allow);
    let _removed = EnvVarGuard::remove(PROGRAMS);
    let response = program.execute().await;
    assert_eq!(response["step"]["status"], "requires_action");
    assert!(
        response["step"]["output_payload"]["delegated_runtime"]["reason"]
            .as_str()
            .unwrap()
            .contains(PROGRAMS)
    );
    assert!(
        !state
            .workspace_root
            .join(program.run.primary_session_id.to_string())
            .join("started")
            .exists()
    );
}

#[tokio::test]
async fn sdk_program_parks_and_resumes_after_approval_or_rejection() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _base = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
    let dir = tempfile::tempdir().unwrap();
    let path = executable(
        dir.path(),
        "write.mjs",
        r#"#!/usr/bin/env node
import {runGovernedProgram} from "__SDK__/typescript/src/index.ts";
import {writeFileSync} from "node:fs";
await runGovernedProgram(async ({task, bridge, resume, setExternalRunRef}) => {
  if (!resume) {
    setExternalRunRef("report-17");
    await bridge.invokeDelegatedTool("forge_tool_file_write", {path:"report.txt", content:"accepted"});
    writeFileSync("continued", "unexpected");
    return "unexpected";
  }
  if (resume.externalRunRef !== "report-17" || !resume.cursor || !task.includes("Read the packet") ||
      !process.env.MDN_AGENTS_RESUME_DELTA_EVENTS_FILE || process.env.MDN_AGENTS_RESUME_DELTA_EVENTS) throw Error();
  const decision = resume.deltaEvents.find(e => e.kind === "approval_decision").decision;
  const result = resume.deltaEvents.find(e => e.kind === "tool_result");
  if (decision === "approved" && !(result?.succeeded && result.tool_name === "file.write")) throw Error();
  return "decision " + decision;
});
"#,
    );
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    for decision in ["approve", "reject"] {
        let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        let program = ProgramRun::new(&state, "writer", &path, false).await;
        let workspace = state
            .workspace_root
            .join(program.run.primary_session_id.to_string());
        let parked = program.execute().await;
        assert_eq!(parked["step"]["status"], "waiting_approval");
        assert_eq!(parked["step"]["external_run_ref"], "report-17");
        assert!(!workspace.join("continued").exists());
        assert!(!workspace.join("report.txt").exists());
        let approvals = state.list_approvals().await.unwrap();
        assert_eq!(approvals.len(), 1);
        let _: Value = request_json(
            program.app.clone(),
            post(
                &format!("/api/approvals/{}/{decision}", approvals[0].id),
                json!({"reason":"test decision"}),
                "approver",
            ),
        )
        .await;
        let resumed = program.execute().await;
        let expected = if decision == "approve" {
            "decision approved"
        } else {
            "decision rejected"
        };
        assert!(
            completed(&resumed)["stdout"]
                .as_str()
                .unwrap()
                .contains(expected)
        );
        assert_eq!(workspace.join("report.txt").exists(), decision == "approve");
        assert_eq!(
            state
                .list_tool_calls(Some(program.run.primary_session_id))
                .await
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn sdk_program_name_alone_cannot_delegate_an_unmanaged_cli() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = executable(dir.path(), "unmanaged", "#!/bin/sh\ntouch started\n");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let program = ProgramRun::with_types(
        &state,
        "sdk_program",
        &path,
        false,
        "agent_cli",
        "sdk_program",
    )
    .await;
    let response = program.execute().await;
    assert_eq!(response["step"]["status"], "requires_action");
    let reason = response["step"]["output_payload"]["delegated_runtime"]["reason"]
        .as_str()
        .unwrap();
    assert!(
        reason.contains("sdk_program") && reason.contains("agent_cli"),
        "{reason}"
    );
    assert!(
        !state
            .workspace_root
            .join(program.run.primary_session_id.to_string())
            .join("started")
            .exists()
    );
}

#[tokio::test]
async fn sdk_program_profile_selection_also_respects_named_claude_bindings() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = executable(
        dir.path(),
        "claude",
        r#"#!/bin/sh
test -n "$MDN_AGENTS_AGENT_TASK" || exit 1
echo '{"type":"result","subtype":"success","result":"legacy input"}'
"#,
    );
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let program = ProgramRun::with_types(
        &state,
        "named-claude",
        &path,
        false,
        "claude_code",
        "claude_code",
    )
    .await;
    let response = program.execute().await;
    assert_eq!(completed(&response)["profile"], "named-claude");
}

#[tokio::test]
async fn sdk_program_cancel_stops_the_process_group() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _poll = EnvVarGuard::set("MDN_AGENTS_DELEGATED_CANCEL_POLL_MS", "50");
    let dir = tempfile::tempdir().unwrap();
    let path = executable(
        dir.path(),
        "wait",
        r#"#!/bin/sh
(sleep 1; touch survived) >/dev/null 2>&1 &
touch started
sleep 30
"#,
    );
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let program = ProgramRun::new(&state, "waiting", &path, false).await;
    let workspace = state
        .workspace_root
        .join(program.run.primary_session_id.to_string());
    let cancel = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !workspace.join("started").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let _: Value = request_json(
            program.app.clone(),
            post(
                &format!("/api/workflow-runs/{}/cancel", program.run.id),
                json!({"reason":"stop"}),
                "operator",
            ),
        )
        .await;
    };
    let (response, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(program.execute(), cancel)
    })
    .await
    .unwrap();
    assert_eq!(response["step"]["status"], "cancelled");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!workspace.join("survived").exists());
}
