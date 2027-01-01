use super::*;
use crate::handlers::execution_jobs::{worker_list_session_loop_jobs, worker_run_session_loop_job};

// The worker future is dropped after dispatch (and, for the SDK, an actual
// bridge request). Neither the adapter return path nor its cleanup can run.
const PROGRAM: &str = r#"#!/usr/bin/env python3
import json, os, pathlib, time, urllib.request
if "MDN_AGENTS_RESUME_DELTA_EVENTS_FILE" in os.environ:
    with open(os.environ["MDN_AGENTS_RESUME_DELTA_EVENTS_FILE"]) as f:
        decisions = [e["decision"] for e in json.load(f) if e["kind"] == "approval_decision"]
    print(json.dumps({"type": "turn.completed", "final_message": "received " + " ".join(decisions)}))
    raise SystemExit
if pathlib.Path(__file__).name == "approve.py":
    body = {"jsonrpc":"2.0","id":"ask","method":"tools/call","params":{
        "name":"forge_tool_file_write","idempotency_key":"request",
        "arguments":{"path":"report.txt","content":"approved"}}}
    req = urllib.request.Request(os.environ["MDN_AGENTS_BRIDGE_MCP_URL"], json.dumps(body).encode(),
        {"Content-Type":"application/json", "Authorization":"Bearer " + os.environ["MDN_AGENTS_BRIDGE_TOKEN"]})
    with urllib.request.urlopen(req, timeout=5) as response:
        assert json.load(response)["result"]["structuredContent"]["status"] == "approval_required"
pathlib.Path("started").touch()
time.sleep(30)
"#;

fn worker(id: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-mdn-agents-roles", "worker".parse().unwrap());
    headers.insert("x-mdn-agents-subject", "replacement".parse().unwrap());
    headers.insert("x-mdn-agents-worker-id", id.parse().unwrap());
    headers
}

struct Lost {
    state: AppState,
    program: ProgramRun,
    step: WorkflowStepRun,
    job: SessionLoopJob,
    _dir: tempfile::TempDir,
    _allow: EnvVarGuard,
}

impl Lost {
    async fn start(pg: bool, approval: bool) -> Self {
        let state = if pg {
            let mut state = workflow_start_tests::in_another_tenant(
                workflow_store_postgres_tests::postgres_workflow_store_state().await,
            )
            .await;
            let StoreBackend::Postgres(pool) = &state.store else {
                unreachable!()
            };
            state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
            state
        } else {
            test_state_with_worker(Arc::new(InlineExecutionWorker))
        };
        let _base = EnvVarGuard::remove("MDN_AGENTS_BRIDGE_BASE_URL");
        let _public = EnvVarGuard::remove("MDN_AGENTS_PUBLIC_BASE_URL");
        let dir = tempfile::tempdir().unwrap();
        let path = executable(
            dir.path(),
            if approval { "approve.py" } else { "run.py" },
            PROGRAM,
        );
        let allow = EnvVarGuard::set(PROGRAMS, path.to_str().unwrap());
        let adapter = if approval {
            "sdk_program"
        } else {
            "claude_code"
        };
        let program = ProgramRun::with_types(
            &state,
            "lost-worker",
            &path,
            false,
            adapter,
            adapter,
            json!({}),
        )
        .await;
        let session = program.run.primary_session_id;
        let marker = state
            .workspace_root
            .join(session.to_string())
            .join("started");
        tokio::select! {
            result = program.execute() => panic!("adapter returned before worker loss: {result}"),
            ready = tokio::time::timeout(Duration::from_secs(15), async {
                while !marker.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }) => ready.expect("adapter started"),
        }
        let step = state.get_workflow_step_run(program.step.id).await.unwrap();
        assert_eq!(
            step.status,
            if approval {
                "waiting_approval"
            } else {
                "running"
            }
        );
        assert!(step.claimed_by_worker.is_some() && step.active_attempt_id.is_some());
        let job = state
            .list_session_loop_jobs_for_session(session)
            .await
            .unwrap()
            .into_iter()
            .find(|j| j.reason == "workflow.delegated_runtime.run")
            .unwrap();
        assert_eq!(job.status, SessionLoopJobStatus::Running);
        assert_eq!(job.worker_id, step.claimed_by_worker);
        Self {
            state,
            program,
            step,
            job,
            _dir: dir,
            _allow: allow,
        }
    }

    async fn expire(&self) {
        provider_harness_tests::expire_workflow_completion_claims(
            &self.state,
            self.job.id,
            self.step.id,
        )
        .await;
    }

    async fn decide(&self, id: Uuid, decision: &str) {
        let _: Approval = request_json(
            self.program.app.clone(),
            post(
                &format!("/api/approvals/{id}/{decision}"),
                json!({"reason":"test decision"}),
                "approver",
            ),
        )
        .await;
    }

    async fn take_over(&self) -> Result<SessionLoopJob, AppError> {
        let headers = worker("replacement");
        let visible = worker_list_session_loop_jobs(&self.state, &headers)
            .await
            .unwrap();
        assert!(visible.iter().any(|j| j.id == self.job.id));
        worker_run_session_loop_job(&self.state, self.job.id, &headers).await
    }

    async fn check(&self, expected: &str, delegation: &str) {
        let job = self.state.get_session_loop_job(self.job.id).await.unwrap();
        let step = self
            .state
            .get_workflow_step_run(self.step.id)
            .await
            .unwrap();
        let run = self
            .state
            .get_workflow_run(self.program.run.id)
            .await
            .unwrap();
        let session = self.state.get_session(self.job.session_id).await.unwrap();
        let events = self.state.list_events(session.id).await.unwrap();
        let requests = events
            .iter()
            .filter(|e| e.event_type == "llm.request")
            .count();
        eprintln!(
            "llm.request={requests}, step={}, claimed={}, run={}, delegation={:?}, session={:?}, job={:?}",
            step.status,
            step.claimed_by_worker.is_some(),
            run.status,
            run.delegation_status,
            session.status,
            job.status
        );
        assert_eq!(requests, 0);
        assert_eq!(step.status, expected);
        assert_eq!(run.delegation_status.as_deref(), Some(delegation));
        assert!(step.claimed_by_worker.is_none());
        assert_ne!(session.status, SessionStatus::Failed);
        assert!(job.completed_at.is_some());
    }
}

async fn running(pg: bool) {
    let lost = Lost::start(pg, false).await;
    lost.expire().await;
    let result = lost.take_over().await;
    lost.check("requires_action", "outcome_unknown").await;
    result.unwrap();
}

async fn waiting(pg: bool) {
    let lost = Lost::start(pg, true).await;
    lost.expire().await;
    let result = lost.take_over().await;
    lost.decide(lost.step.approval_ids[0], "reject").await;
    lost.check("queued", "resumable").await;
    result.unwrap();
}

#[tokio::test]
async fn lost_worker_running() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    running(false).await;
}

#[tokio::test]
async fn lost_worker_waiting_approval() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    waiting(false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_lost_worker_running() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    running(true).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_lost_worker_waiting_approval() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    waiting(true).await;
}
