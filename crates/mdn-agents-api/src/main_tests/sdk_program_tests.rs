use super::*;

#[path = "lost_delegated_worker_tests.rs"]
mod lost_delegated_worker_tests;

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
        Self::with_types(
            state,
            name,
            path,
            environment,
            ("sdk_program", "sdk_program"),
            "delegated_runtime",
            json!({}),
        )
        .await
    }

    async fn with_types(
        state: &AppState,
        name: &str,
        path: &Path,
        environment: bool,
        (profile_type, adapter): (&str, &str),
        strategy: &str,
        step_graph: Value,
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
        let definition: WorkflowDefinition = request_json(
            app.clone(),
            post(
                "/api/workflow-definitions",
                json!({
                    "name":name, "entrypoint":name, "default_agent_id":agent.id,
                    "default_environment_id":environment_id, "execution_strategy":strategy,
                    "runtime_adapter":adapter, "release_state":"released", "step_graph":step_graph,
                    "runtime_capability_contract":{"require_native_resume":true,
                        "require_active_cancel":true,"min_interception_mode":"mcp_bridge"},
                    "handoff_rules":{"root_task_grant":{"tool_scope":{
                        "read":["file.read"],"write":["file.write"],"external_write":[]}}}
                }),
                "admin",
            ),
        )
        .await;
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

    async fn next_step(&mut self, state: &AppState, key: &str) {
        let steps = state.list_workflow_step_runs(self.run.id).await.unwrap();
        let mut queued = steps.into_iter().filter(|s| s.status == "queued");
        self.step = queued.next().expect("next step");
        assert_eq!(self.step.step_key, key);
        assert!(queued.next().is_none());
    }

    async fn execute_native(&self, state: &AppState) -> Value {
        // Observe Postgres projection before the explicit enqueue in the step handler.
        let session = self.run.primary_session_id;
        let projected = if matches!(state.store, StoreBackend::Postgres(_)) {
            let event = state
                .append_event(
                    "user",
                    None,
                    session,
                    "session.goal.updated",
                    json!({"goal": self.step.step_key}),
                )
                .await
                .unwrap();
            let jobs = state
                .list_session_loop_jobs_for_session(session)
                .await
                .unwrap();
            let mut queued = jobs
                .iter()
                .filter(|job| job.status == SessionLoopJobStatus::Queued);
            let job = queued.next().expect("trigger queued native job");
            assert_eq!(job.trigger_event_id, Some(event.id));
            assert!(queued.next().is_none());
            Some(job.id)
        } else {
            None
        };
        let response = self.execute().await;
        assert_eq!(response["step"]["status"], "completed", "{response}");
        if let Some(id) = projected {
            assert_eq!(response["session_loop_job"]["id"], json!(id));
        }
        response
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
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    check_program_decisions(&state, "delegated_runtime", &["approve", "reject"]).await;
}

#[tokio::test]
async fn mixed_sdk_program_resumes_after_approval() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    check_program_decisions(&state, "native_steps", &["approve"]).await;
}

#[tokio::test]
async fn mixed_sdk_program_resumes_after_rejection() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    check_program_decisions(&state, "native_steps", &["reject"]).await;
}

#[tokio::test]
async fn mixed_sdk_program_resumes_after_expiry() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    check_program_decisions(&state, "native_steps", &["expire"]).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_mixed_sdk_program_resumes_after_approval_rejection_or_expiry() {
    let mut state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    if let StoreBackend::Postgres(pool) = &state.store {
        state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    }
    check_program_decisions(&state, "native_steps", &["approve", "reject", "expire"]).await;
}

async fn check_program_decisions(state: &AppState, strategy: &str, decisions: &[&str]) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _base = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
    let dir = tempfile::tempdir().unwrap();
    let path = executable(
        dir.path(),
        "write.mjs",
        r#"#!/usr/bin/env node
import {runGovernedProgram} from "__SDK__/typescript/src/index.ts";
import {existsSync, writeFileSync} from "node:fs";
await runGovernedProgram(async ({task, bridge, resume, setExternalRunRef}) => {
  if (!resume) {
    setExternalRunRef("report-17");
    if (existsSync("hold")) {
      writeFileSync("started", "");
      while (existsSync("hold")) await new Promise(resolve => setTimeout(resolve, 10));
    }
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
    let requests = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let (address, server) = wave1_budgets_and_brakes_tests::spawn_mock_openai_server(
        requests.clone(),
        Default::default(),
        json!({"choices":[{"message":{"role":"assistant","tool_calls":[{
            "id":"done","type":"function","function":{"name":"complete_task",
            "arguments":json!({"status":"completed","summary":"done"}).to_string()}
        }]}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}),
    )
    .await;
    let _url = EnvVarGuard::set("MDN_AGENTS_PROVIDER_BASE_URL", &format!("http://{address}"));
    let _key = EnvVarGuard::set("MDN_AGENTS_PROVIDER_API_KEY", "local-test-only");
    let mixed = strategy == "native_steps";
    for &decision in decisions {
        requests.lock().await.clear();
        let graph = if mixed {
            json!({"steps":[
                {"key":"before","type":"agent","start":true},
                {"key":"write","type":"delegated_runtime","depends_on":["before"]},
                {"key":"after","type":"agent","depends_on":["write"]}
            ]})
        } else {
            json!({})
        };
        let mut program = ProgramRun::with_types(
            state,
            &format!("writer-{}", Uuid::new_v4()),
            &path,
            false,
            ("sdk_program", "sdk_program"),
            strategy,
            graph,
        )
        .await;
        let session = program.run.primary_session_id;
        let workspace = state.workspace_root.join(session.to_string());
        if mixed {
            program.execute_native(state).await;
            assert_eq!(requests.lock().await.len(), 1);
            program.next_step(state, "write").await;
        }
        let message = "Keep the receipt with the report";
        let check_message =
            matches!(state.store, StoreBackend::Postgres(_)) && decision == "approve";
        let parked = if check_message {
            fs::create_dir_all(&workspace).unwrap();
            fs::write(workspace.join("hold"), "").unwrap();
            let send = async {
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !workspace.join("started").exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                let event: SessionEvent = request_json(
                    program.app.clone(),
                    post(
                        &format!("/api/sessions/{session}/messages"),
                        json!({"message":message}),
                        "operator",
                    ),
                )
                .await;
                let jobs = state
                    .list_session_loop_jobs_for_session(session)
                    .await
                    .unwrap();
                fs::remove_file(workspace.join("hold")).unwrap();
                assert_eq!(
                    jobs.len(),
                    2,
                    "a message during delegation must not queue a native turn"
                );
                assert!(
                    state
                        .list_events(session)
                        .await
                        .unwrap()
                        .iter()
                        .any(|e| e.id == event.id)
                );
            };
            tokio::join!(program.execute(), send).0
        } else {
            program.execute().await
        };
        assert_eq!(parked["step"]["status"], "waiting_approval");
        assert_eq!(parked["step"]["external_run_ref"], "report-17");
        assert!(!workspace.join("continued").exists());
        assert!(!workspace.join("report.txt").exists());
        let approvals: Vec<_> = state
            .list_approvals()
            .await
            .unwrap()
            .into_iter()
            .filter(|a| a.session_id == session)
            .collect();
        assert_eq!(approvals.len(), 1);
        let jobs = state
            .list_session_loop_jobs_for_session(session)
            .await
            .unwrap();
        let _: Value = request_json(
            program.app.clone(),
            post(
                &format!("/api/approvals/{}/{decision}", approvals[0].id),
                json!({"reason":"test decision"}),
                "approver",
            ),
        )
        .await;
        let step = state.get_workflow_step_run(program.step.id).await.unwrap();
        let after = state
            .list_session_loop_jobs_for_session(session)
            .await
            .unwrap();
        assert_eq!(
            (step.status.as_str(), after.len()),
            ("queued", jobs.len()),
            "{decision} must rearm the step without a native job"
        );
        assert_eq!(
            state
                .get_workflow_run(program.run.id)
                .await
                .unwrap()
                .delegation_status
                .as_deref(),
            Some("resumable")
        );
        let resumed = program.execute().await;
        let expected = match decision {
            "approve" => "decision approved",
            "reject" => "decision rejected",
            "expire" => "decision expired",
            _ => unreachable!(),
        };
        assert_eq!(requests.lock().await.len(), usize::from(mixed));
        assert!(
            completed(&resumed)["stdout"]
                .as_str()
                .unwrap()
                .contains(expected)
        );
        assert_eq!(workspace.join("report.txt").exists(), decision == "approve");
        let calls = state.list_tool_calls(Some(session)).await.unwrap();
        assert_eq!(
            calls.iter().filter(|c| c.tool_name == "file.write").count(),
            1
        );
        if mixed {
            program.next_step(state, "after").await;
            let after = program.execute_native(state).await;
            assert_eq!(requests.lock().await.len(), 2);
            if check_message {
                // A native step reads the session at claim time, before appending
                // its own worker instruction and rendering the bounded prompt.
                assert_eq!(
                    after["step"]["context_packet_id"],
                    after["context_packet"]["id"]
                );
                assert_eq!(
                    after["context_packet"]["task"]["last_user_message"],
                    message
                );
            }
            assert_eq!(
                state.get_workflow_run(program.run.id).await.unwrap().status,
                "completed"
            );
        }
    }
    server.abort();
}

async fn assert_known_failure(state: &AppState, program: &ProgramRun, response: &Value) -> String {
    assert_eq!(response["step"]["status"], "requires_action");
    assert_eq!(
        state
            .get_workflow_run(program.run.id)
            .await
            .unwrap()
            .delegation_status
            .as_deref(),
        Some("failed")
    );
    assert!(
        response["step"]["artifact_ids"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    response["step"]["output_payload"]["delegated_runtime"]["reason"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn sdk_program_name_alone_cannot_delegate_a_mismatched_profile() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = executable(dir.path(), "unmanaged", "#!/bin/sh\ntouch started\n");
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    for (profile_type, adapter) in [("agent_cli", "sdk_program"), ("sdk_program", "claude_code")] {
        let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        let program = ProgramRun::with_types(
            &state,
            adapter,
            &path,
            false,
            (profile_type, adapter),
            "delegated_runtime",
            json!({}),
        )
        .await;
        let response = program.execute().await;
        let reason = assert_known_failure(&state, &program, &response).await;
        assert!(
            reason.contains(profile_type) && reason.contains(adapter),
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
}

async fn run_with_output(output: &str) -> (AppState, ProgramRun, Value) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = executable(
        dir.path(),
        "emit",
        &format!("#!/bin/sh\nprintf '%s\\n' '{output}'\n"),
    );
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let program = ProgramRun::with_types(
        &state,
        "emit",
        &path,
        false,
        ("sdk_program", "sdk_program"),
        "delegated_runtime",
        json!({"steps": [
            {"key":"first", "type":"delegated_runtime", "start":true},
            {"key":"second", "type":"delegated_runtime", "depends_on":["first"]}
        ]}),
    )
    .await;
    let response = program.execute().await;
    (state, program, response)
}

async fn assert_missing_answer(output: &str) {
    let (state, program, response) = run_with_output(output).await;
    let reason = assert_known_failure(&state, &program, &response).await;
    assert!(reason.contains("final answer"), "{reason}");
    let session = program.run.primary_session_id;
    let steps = state.list_workflow_step_runs(program.run.id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].step_key, "first");
    let events = state.list_events(session).await.unwrap();
    assert!(!events.iter().any(|e| matches!(
        e.event_type.as_str(),
        "runtime.final" | "workflow.delegated_runtime.completed"
    )));
    assert!(
        !state
            .list_artifacts(session)
            .await
            .unwrap()
            .iter()
            .any(|a| a.name == "runtime-final-message.md")
    );
}

#[tokio::test]
async fn sdk_program_zero_exit_without_a_final_answer_fails() {
    assert_missing_answer("diagnostic").await;
}

#[tokio::test]
async fn sdk_program_turn_failed_is_not_an_answer() {
    assert_missing_answer(r#"{"type":"turn.failed","message":"upstream unavailable"}"#).await;
}

#[tokio::test]
async fn sdk_program_message_output_is_not_an_answer() {
    assert_missing_answer(r#"{"type":"message.output","text":"diagnostic"}"#).await;
}

#[tokio::test]
async fn sdk_program_requires_the_exact_answer_fields() {
    for line in [
        r#"{"type":"turn.completed","final_message":"   ","message":"fallback"}"#,
        r#"{"type":"turn.completed","final_message":{"content":"nested"}}"#,
        r#"{"event":"turn.completed","final_message":"alias"}"#,
        r#"{"type":"turn.failed","final_message":"diagnostic"}"#,
    ] {
        assert_missing_answer(line).await;
    }
}

#[tokio::test]
async fn sdk_program_diagnostics_do_not_replace_the_answer() {
    let (state, program, response) = run_with_output(
        r#"{"type":"turn.completed","final_message":"the answer"}
{"type":"turn.failed","message":"upstream unavailable"}
{"type":"message.output","text":"diagnostic"}"#,
    )
    .await;
    completed(&response);
    let steps = state.list_workflow_step_runs(program.run.id).await.unwrap();
    assert!(steps.iter().any(|step| step.step_key == "second"));
    let session = program.run.primary_session_id;
    let events = state.list_events(session).await.unwrap();
    let answer = events
        .iter()
        .find(|e| e.event_type == "runtime.final")
        .unwrap();
    assert_eq!(answer.payload["final_message"], "the answer");
    assert_eq!(answer.payload["source_event_index"], 0);
    let artifacts = state.list_artifacts(session).await.unwrap();
    let artifact = artifacts
        .iter()
        .find(|a| a.name == "runtime-final-message.md")
        .unwrap();
    assert_eq!(artifact.content["markdown"], "the answer");
    assert_eq!(answer.payload["artifact_id"], json!(artifact.id));
}

#[tokio::test]
async fn sdk_program_records_a_late_final_answer_after_the_event_limit() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _limit = EnvVarGuard::set("MDN_AGENTS_RUNTIME_ADAPTER_EVENT_LIMIT", "1");
    let dir = tempfile::tempdir().unwrap();
    let path = executable(
        dir.path(),
        "late",
        r#"#!/bin/sh
echo '{"type":"turn.started"}'
echo '{"type":"progress"}'
echo '{"type":"progress"}'
echo '{"type":"turn.completed","final_message":"late answer"}'
"#,
    );
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let program = ProgramRun::new(&state, "late", &path, false).await;
    completed(&program.execute().await);
    let events = state
        .list_events(program.run.primary_session_id)
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "runtime_adapter.event")
            .count(),
        1
    );
    assert!(events.iter().any(|e| e.event_type == "runtime.final" && e.payload["final_message"] == "late answer"));
}

async fn replay_decided_call(language: &str, decision: &str) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _base = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
    let _public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
    let dir = tempfile::tempdir().unwrap();
    let path = match language {
        "node" => executable(
            dir.path(),
            "replay.mjs",
            r#"#!/usr/bin/env node
import {runGovernedProgram} from "__SDK__/typescript/src/index.ts";
await runGovernedProgram(async ({bridge}) => {
  await bridge.invokeDelegatedTool("forge_tool_file_write", {path:"report.txt", content:"yes"},
    {idempotencyKey:"same-write"});
  return "unexpected";
});
"#,
        ),
        "python" => executable(
            dir.path(),
            "replay.py",
            r#"#!/usr/bin/env python3
import sys
sys.dont_write_bytecode = True
sys.path.insert(0, "__SDK__/python/src")
from mdn_agent_sdk import run_governed_program
def write(ctx):
    ctx.bridge.invoke_delegated_tool("forge_tool_file_write", {"path":"report.txt", "content":"yes"},
                                     idempotency_key="same-write")
    return "unexpected"
run_governed_program(write)
"#,
        ),
        _ => unreachable!(),
    };
    let _allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let program = ProgramRun::new(&state, "retry", &path, false).await;
    let parked = program.execute().await;
    assert_eq!(parked["step"]["status"], "waiting_approval");
    let approvals = state.list_approvals().await.unwrap();
    assert_eq!(approvals.len(), 1);
    let _: Value = request_json(
        program.app.clone(),
        post(
            &format!("/api/approvals/{}/{decision}", approvals[0].id),
            json!({"reason":"test replay"}),
            "approver",
        ),
    )
    .await;
    let resumed = program.execute().await;
    let reason = assert_known_failure(&state, &program, &resumed).await;
    assert!(reason.contains("exit code Some(1)"), "{reason}");
    assert_eq!(state.list_approvals().await.unwrap().len(), 1);
    let session = program.run.primary_session_id;
    assert_eq!(state.list_tool_calls(Some(session)).await.unwrap().len(), 1);
    assert_eq!(
        state
            .workspace_root
            .join(session.to_string())
            .join("report.txt")
            .exists(),
        decision == "approve"
    );
    let events = state.list_events(session).await.unwrap();
    let failure = events
        .iter()
        .find(|e| e.event_type == "agent_cli.task.failed")
        .unwrap();
    let message = failure.payload["stderr"].as_str().unwrap();
    assert!(
        message.contains("decided") && message.contains("resume events"),
        "{message}"
    );
}

#[tokio::test]
async fn sdk_program_node_replays_rejected_call() {
    replay_decided_call("node", "reject").await;
}

#[tokio::test]
async fn sdk_program_node_replays_approved_call() {
    replay_decided_call("node", "approve").await;
}

#[tokio::test]
async fn sdk_program_python_replays_rejected_call() {
    replay_decided_call("python", "reject").await;
}

#[tokio::test]
async fn sdk_program_python_replays_approved_call() {
    replay_decided_call("python", "approve").await;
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
        ("claude_code", "claude_code"),
        "delegated_runtime",
        json!({}),
    )
    .await;
    let response = program.execute().await;
    assert_eq!(completed(&response)["profile"], "named-claude");
}

#[tokio::test]
async fn sdk_program_cancel_stops_the_process_group() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    check_program_cancel(&state, "delegated_runtime").await;
}

#[tokio::test]
async fn mixed_sdk_program_cancel_stops_the_process_group() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    check_program_cancel(&state, "native_steps").await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_mixed_sdk_program_cancel_stops_the_process_group() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    check_program_cancel(&state, "native_steps").await;
}

async fn check_program_cancel(state: &AppState, strategy: &str) {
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
    let program = ProgramRun::with_types(
        state,
        &format!("waiting-{}", Uuid::new_v4()),
        &path,
        false,
        ("sdk_program", "sdk_program"),
        strategy,
        json!({"steps":[
            {"key":"wait","type":"delegated_runtime","start":true},
            {"key":"after","type":"agent","depends_on":["wait"]}
        ]}),
    )
    .await;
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
        request_json::<Value>(
            program.app.clone(),
            post(
                &format!("/api/workflow-runs/{}/cancel", program.run.id),
                json!({"reason":"stop"}),
                "operator",
            ),
        )
        .await
    };
    let (response, cancelled) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(program.execute(), cancel)
    })
    .await
    .unwrap();
    assert_eq!(cancelled["delegation_status"], "cancel_requested");
    assert_eq!(response["step"]["status"], "cancelled");
    assert_eq!(
        state
            .get_workflow_run(program.run.id)
            .await
            .unwrap()
            .delegation_status
            .as_deref(),
        Some("cancelled")
    );
    assert_eq!(
        state
            .list_workflow_step_runs(program.run.id)
            .await
            .unwrap()
            .len(),
        1
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!workspace.join("survived").exists());
}
