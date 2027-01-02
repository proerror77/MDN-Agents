use super::*;

async fn live_lease(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running"]).await;
    let (entered, release) = p.client.poll_gate.get_or_init(Default::default);
    let mut worker = Box::pin(p.execute(&p.b));
    tokio::select! {
        _=entered.notified()=>{},
        response=&mut worker=>panic!("missed poll: {response}"),
    }
    p.cancel().await;
    let session = p.run.primary_session_id;
    assert!(
        !p.state
            .get_session(session)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
    assert_eq!(
        p.summary().await.delegation_status.as_deref(),
        Some("cancel_requested")
    );
    assert_eq!(p.submit().await.0, StatusCode::CONFLICT);
    let mut statuses = Vec::new();
    for kind in ["user.message", "user.custom_tool_result"] {
        let payload = json!({"message":"after stop"});
        let (status, _) = request_value(
            p.app.clone(),
            post(
                &format!("/api/sessions/{session}/events"),
                json!({"events":[{"type":kind,"payload":payload}]}),
                "admin",
            ),
        )
        .await;
        statuses.push(status);
        // Exercise projection independently, including a write that raced with admission.
        let e = p
            .state
            .append_event("worker", None, session, kind, payload)
            .await
            .unwrap();
        project_session_event_to_loop(&p.state, &e).await.unwrap();
    }
    let jobs = p
        .state
        .list_session_loop_jobs_for_session(session)
        .await
        .unwrap();
    assert_eq!(
        jobs.iter()
            .filter(|job| job.status == SessionLoopJobStatus::Queued)
            .count(),
        0,
        "admission: {statuses:?}"
    );
    assert_eq!(statuses, [StatusCode::CONFLICT; 2]);
    release.notify_one();
    assert_eq!(worker.await["step"]["status"], "cancelled");
}
both_stores!(leased_session, live_lease);

pub(super) async fn legacy_stop(p: &Parallel, decision: &str) {
    let status = if decision == "outcome_unknown" {
        "queued"
    } else {
        "cancelled"
    };
    for (source, n) in [(&p.a, 1), (&p.b, 2)] {
        let mut step = claim(source.clone());
        let thread = format!("legacy-thread-{n}");
        let turn = format!("legacy-turn-{n}");
        let reference = format!("{thread}:{turn}");
        step.external_run_ref = Some(reference.clone());
        step.runtime_event_cursor = Some("turn.poll:running".to_string());
        step.output_payload = json!({"delegated_runtime":{"external_run_ref":reference,"poll":{"turn_id":turn,"status":"running"}}});
        if n == 1 || decision == "cancelled" {
            step.status = "cancelled".into();
            step.claimed_by_worker = None;
            step.claim_owner_version = 0;
            step.lease_expires_at = None;
            if n == 1 && decision != "cancelled" {
                step.output_payload["delegated_runtime"]["cancel_acknowledged"] = json!(true);
            }
        }
        p.state
            .record_codex_app_server_run(
                "delegated_runtime.turn.create",
                Some(thread.clone()),
                Some(turn.clone()),
                None,
                json!({"metadata":{
                    "workflow_run_id":p.run.id, "workflow_step_run_id":source.id,
                    "attempt_id":step.active_attempt_id
                }}),
                json!({"thread_id":thread,"turn_id":turn,"status":"running"}),
            )
            .await
            .unwrap();
        p.state.update_workflow_step_run(step).await.unwrap();
    }
    if decision == "cancelled" {
        p.state
            .append_event(
                "user",
                Some(p.run.id),
                p.run.primary_session_id,
                "workflow.run.cancelled",
                json!({
                    "workflow_run_id":p.run.id,"external_run_ref":"legacy-thread-1:legacy-turn-1",
                    "remote_interrupt_state":"interrupted"
                }),
            )
            .await
            .unwrap();
    }
    match &p.state.store {
        StoreBackend::Memory(inner) => {
            let mut store = inner.write().await;
            let run = store.workflow_runs.get_mut(&p.run.id).unwrap();
            run.status = status.into();
            run.delegation_status = Some(decision.into());
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query("UPDATE workflow_runs SET status=$3, delegation_status=$4 WHERE tenant_id=$1 AND id=$2")
                .bind(p.state.tenant_id).bind(p.run.id).bind(status).bind(decision)
                .execute(pool).await.unwrap();
        }
    }
}
pub(super) async fn check_legacy_stop(p: &Parallel) {
    // A takeover must find the old confirmation without replaying delivery.
    let confirmed = p
        .state
        .reconcile_turn_interrupts(p.run.id, Some(p.a.id))
        .await
        .unwrap();
    assert!(confirmed.acknowledged());
    assert!(p.interrupts().await.is_empty());
    *p.client.fail_interrupt_once.lock().await = Some("legacy-turn-2".into());
    p.cancel().await;
    assert_eq!(p.interrupts().await, ["legacy-turn-2"]);
    let retry = p
        .state
        .reconcile_turn_interrupts(p.run.id, Some(p.b.id))
        .await
        .unwrap();
    assert!(retry.acknowledged());
    p.cancel().await;
    assert_eq!(p.interrupts().await, ["legacy-turn-2", "legacy-turn-2"]);
}
#[tokio::test]
async fn restored_stop() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    for decision in ["cancel_requested", "cancelled", "outcome_unknown"] {
        let p = Parallel::new(false, "native_steps", "codex_app_server", vec![]).await;
        legacy_stop(&p, decision).await;
        check_legacy_stop(&p).await;
    }
}

async fn assert_stopped(p: &Parallel, expected: &str) {
    let run = p.summary().await;
    assert_eq!(run.delegation_status.as_deref(), Some(expected));
    let interrupts = p.interrupts().await;
    assert_eq!(
        interrupts.iter().filter(|id| *id == "turn-1").count(),
        2,
        "{interrupts:?}"
    );
    let log = p.state.list_audit_logs(p.a.session_id).await.unwrap();
    assert!(
        log.iter()
            .any(|l| l.resource_id == Some(p.a.id) && l.details["confirmed"] == true)
    );
    let calls = p.client.calls.lock().await.clone();
    let (status, body) = request_value(
        p.app.clone(),
        post(
            &format!("/api/workflow-step-runs/{}/run", p.a.id),
            json!({"agent_id":p.a.agent_id}),
            "operator",
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(*p.client.calls.lock().await, calls);
    assert_eq!(
        p.summary().await.delegation_status.as_deref(),
        Some(expected)
    );
}

async fn provider_stop(pg: bool, strategy: &str) {
    let p = Parallel::new(
        pg,
        strategy,
        "codex_app_server",
        vec!["running", "cancelled"],
    )
    .await;
    assert_eq!(p.execute(&p.a).await["step"]["status"], "running");
    *p.client.fail_interrupt_once.lock().await = Some("turn-1".into());
    p.execute(&p.b).await;
    assert_stopped(&p, "cancelled").await;
}
both_stores!(remote_cancel, provider_stop);

async fn execution_unknown(pg: bool, strategy: &str, finalizing: bool) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running"]).await;
    assert_eq!(p.execute(&p.a).await["step"]["status"], "running");
    let f = p.bridge(&p.b).await;
    let approval_id = write(&f).await;
    let b = p.state.get_workflow_step_run(f.step_id).await.unwrap();
    let tool_call_id = b.tool_call_ids[0];
    p.state
        .park_workflow_step_for_approval(
            f.step_id,
            &f.worker_id,
            f.attempt_id,
            b.resume_after_event_seq.unwrap(),
            None,
            None,
            json!({}),
        )
        .await
        .unwrap();
    p.state
        .decide_approval(approval_id, "approved")
        .await
        .unwrap();
    let q = &p.state.execution_queue;
    let job = q
        .enqueue(ExecutionJobRequest {
            session_id: f.session_id,
            environment_id: None,
            approval_id,
            tool_call_id,
            tool_name: "file.write".into(),
            max_attempts: None,
        })
        .await
        .unwrap();
    let started = q.start(job.id, "worker").await.unwrap();
    let generation = started.claim_generation;
    q.begin_executing_started(job.id, "worker", generation)
        .await
        .unwrap();
    if finalizing {
        q.begin_finalizing_started(
            job.id,
            "worker",
            generation,
            None,
            json!({"stage":"outcome_reconciliation"}),
        )
        .await
        .unwrap();
    }
    *p.client.fail_interrupt_once.lock().await = Some("turn-1".into());
    // The event is evidence only. It precedes the authoritative queue transition.
    let e = p.state.append_event(
        "worker", Some(job.id), f.session_id, "execution.outcome_unknown",
        json!({"execution_job_id":job.id,"approval_id":approval_id,"tool_call_id":tool_call_id}),
    ).await.unwrap();
    project_session_event_to_loop(&p.state, &e).await.unwrap();
    assert!(!p.summary().await.stops_steps());
    let settled = if finalizing {
        q.mark_outcome_unknown_finalizing(job.id, "worker", generation, "unknown")
            .await
            .unwrap()
    } else {
        q.mark_outcome_unknown_started(job.id, "worker", generation, "unknown")
            .await
            .unwrap()
    };
    if pg {
        // The database transaction fences new claims before post-commit delivery.
        assert_eq!(
            p.summary().await.delegation_status.as_deref(),
            Some("outcome_unknown")
        );
        assert!(p.interrupts().await.is_empty());
    }
    crate::execution::settle_ended_session_job(&p.state, settled)
        .await
        .unwrap();
    assert_stopped(&p, "outcome_unknown").await;
    p.cancel().await;
    assert_eq!(
        p.summary().await.delegation_status.as_deref(),
        Some("outcome_unknown")
    );
}
both_stores!(unknown_started, execution_unknown, false);
both_stores!(unknown_finalizing, execution_unknown, true);

async fn duplicate(pg: bool, strategy: &str, owner_first: Option<bool>) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running"]).await;
    let (real, copy) = if Some(p.a.id < p.b.id) == owner_first {
        (&p.a, &p.b)
    } else {
        (&p.b, &p.a)
    };
    let reference = "thread-1:turn-1";
    if owner_first.is_some() {
        p.execute(real).await;
    } else {
        let mut step = claim(real.clone());
        step.external_run_ref = Some(reference.into());
        p.state.update_workflow_step_run(step).await.unwrap();
    }
    let owner = p.state.get_workflow_step_run(real.id).await.unwrap();
    let mut other = claim(copy.clone());
    other.external_run_ref = Some(reference.into());
    p.state.update_workflow_step_run(other).await.unwrap();
    p.state
        .request_workflow_run_cancellation(p.run.id)
        .await
        .unwrap();
    let wrong = p
        .state
        .reconcile_turn_interrupts(p.run.id, Some(copy.id))
        .await
        .unwrap();
    assert_eq!(wrong.total, 0);
    let retry = p
        .state
        .reconcile_turn_interrupts(p.run.id, Some(real.id))
        .await
        .unwrap();
    assert_eq!(retry.acknowledged(), owner_first.is_some());
    p.cancel().await;
    assert_eq!(p.interrupts().await, ["turn-1"]);
    scope_readers(&p).await;
    for (name, step) in [("primary", &p.b), ("child", &p.a)] {
        let logs: Vec<AuditLog> = request_json(
            p.app.clone(),
            Request::builder()
                .uri("/api/audit-logs")
                .header("x-mdn-agents-subject", name)
                .header("x-mdn-agents-roles", "viewer")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        let details: Vec<_> = logs
            .iter()
            .filter(|l| l.action == "workflow.delegated_runtime.interrupt")
            .collect();
        if owner_first.is_some() && step.id == real.id {
            assert_eq!(details.len(), 1);
            assert_eq!(details[0].resource_id, Some(real.id));
            assert_eq!(
                details[0].details["attempt_id"],
                json!(owner.active_attempt_id)
            );
            assert_eq!(details[0].details["external_run_ref"], reference);
        } else {
            assert!(details.is_empty(), "{name}");
            assert!(
                !serde_json::to_string(&logs).unwrap().contains(reference),
                "{name}"
            );
        }
    }
}
both_stores!(owner_first, duplicate, Some(true));
both_stores!(owner_last, duplicate, Some(false));
both_stores!(ambiguous, duplicate, None);

async fn legacy_input(pg: bool, strategy: &str, shared: bool) {
    let p = Parallel::setup(pg, strategy, "claude_code", vec![], shared).await;
    let session = p.run.primary_session_id;
    let approval = if shared { Some(p.park_a().await) } else { None };
    let (status, body) = p.submit().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let event = p
        .state
        .interaction_events(session, None, 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let mut old = event.payload;
    old.as_object_mut().unwrap().remove("workflow_step_run_id");
    old["input"]["reason"] = json!("legacy-private");
    match &p.state.store {
        StoreBackend::Memory(inner) => {
            let mut store = inner.write().await;
            store
                .events
                .get_mut(&session)
                .unwrap()
                .iter_mut()
                .find(|e| e.id == event.id)
                .unwrap()
                .payload = old;
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query("UPDATE session_events SET payload=$1 WHERE tenant_id=$2 AND id=$3")
                .bind(old)
                .bind(p.state.tenant_id)
                .bind(event.id)
                .execute(pool)
                .await
                .unwrap();
        }
    }
    let workspace = p.state.workspace_root.join(session.to_string());
    let Some(approval) = approval else {
        assert_eq!(p.execute(&p.b).await["step"]["status"], "completed");
        let task = fs::read_to_string(workspace.join("received-task")).unwrap();
        assert!(task.contains("legacy-private"));
        return;
    };
    p.approve(approval).await;
    let a = p.state.get_workflow_step_run(p.a.id).await.unwrap();
    for (kind, id, call, marker) in [
        (
            "execution.completed",
            Uuid::new_v4(),
            a.tool_call_ids[0],
            "other-approval",
        ),
        ("execution.failed", approval, Uuid::new_v4(), "other-tool"),
        (
            "execution.completed",
            approval,
            a.tool_call_ids[0],
            "owned-execution",
        ),
    ] {
        p.state
            .append_event(
                "worker",
                None,
                session,
                kind,
                json!({"approval_id":id,"tool_call_id":call,"marker":marker}),
            )
            .await
            .unwrap();
    }
    let workspace = p.state.workspace_root.join(session.to_string());
    assert_eq!(p.execute(&p.a).await["step"]["status"], "completed");
    let delta = fs::read_to_string(workspace.join("received-delta")).unwrap();
    assert!(delta.contains("owned-execution"));
    assert_eq!(p.execute(&p.b).await["step"]["status"], "completed");
    let task = fs::read_to_string(workspace.join("received-task")).unwrap();
    assert!(task.contains("Review"), "empty task: {task}");
    let leaks: Vec<_> = ["legacy-private", "other-approval", "other-tool"]
        .into_iter()
        .filter(|v| delta.contains(v) || task.contains(v))
        .collect();
    assert!(leaks.is_empty(), "misattributed prompt or delta: {leaks:?}");
}
both_stores!(legacy_shared, legacy_input, true);
both_stores!(legacy_unique, legacy_input, false);
