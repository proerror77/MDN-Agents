use super::*;

impl Parallel {
    async fn pending(pg: bool, strategy: &str) -> Self {
        let p = Self::new(pg, strategy, "codex_app_server", vec!["running", "running"]).await;
        for step in [&p.a, &p.b] {
            assert_eq!(p.execute(step).await["step"]["status"], "running");
        }
        p
    }

    async fn interrupts(&self) -> Vec<String> {
        self.client
            .calls
            .lock()
            .await
            .iter()
            .filter_map(|s| s.strip_prefix("interrupt:").map(str::to_owned))
            .collect()
    }

    async fn fail_b_once(&self) {
        *self.client.fail_interrupt_once.lock().await = Some("turn-2".into());
    }

    fn interrupt_gate(&self, id: &str) -> &(String, tokio::sync::Notify, tokio::sync::Notify) {
        self.client
            .interrupt_gate
            .get_or_init(|| (id.into(), Default::default(), Default::default()))
    }

    async fn check_retry(&self) {
        assert_eq!(self.interrupts().await, ["turn-1", "turn-2", "turn-2"]);
        self.cancel().await;
        assert_eq!(self.interrupts().await, ["turn-1", "turn-2", "turn-2"]);
        assert_eq!(self.summary().await.status, "cancelled");
    }
}

async fn repeat_cancel(pg: bool, strategy: &str) {
    let p = Parallel::pending(pg, strategy).await;
    p.fail_b_once().await;
    p.cancel().await;
    assert_eq!(p.interrupts().await, ["turn-1", "turn-2"]);
    p.cancel().await;
    p.check_retry().await;
}

async fn cancellation_audit_on_interrupt_error(pg: bool, strategy: &str) {
    let p = Parallel::pending(pg, strategy).await;
    let session = p.run.primary_session_id;
    let request = json_request_with_headers(
        "POST",
        &format!("/api/workflow-runs/{}/cancel", p.run.id),
        json!({"reason":"original decision"}),
        &[
            ("x-mdn-agents-roles", "operator"),
            ("x-mdn-agents-subject", "original-operator"),
        ],
    );
    let (status, body) = crate::store_turn_interrupts::FAIL_INTERRUPT_WRITE
        .scope((), request_value(p.app.clone(), request))
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(p.summary().await.status, "cancelled");
    assert_eq!(p.interrupts().await, ["turn-1"]);
    p.cancel().await;
    let events = p.state.list_events(session).await.unwrap();
    let logs = p.state.list_audit_logs(Some(session)).await.unwrap();
    let decisions: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "workflow.run.cancelled")
        .collect();
    let audits: Vec<_> = logs
        .iter()
        .filter(|l| l.resource_id == Some(p.run.id) && l.action == "workflow.run.cancelled")
        .collect();
    assert_eq!((decisions.len(), audits.len()), (1, 1));
    for record in [&decisions[0].payload, &audits[0].details] {
        assert_eq!(record["requested_by"], "original-operator");
        assert_eq!(record["reason"], "original decision");
        assert_eq!(record["interrupt_reconciliation_failed"], true);
        assert!(record["confirmed_interrupt_count"].is_null());
        assert!(!record.to_string().contains("turn-1"));
    }
}
both_stores!(interrupt_write_error, cancellation_audit_on_interrupt_error);

async fn cancel_interrupted_create(pg: bool, strategy: &str, resume: bool) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running"]).await;
    p.execute(&p.a).await;
    if resume {
        let mut step = p.b.clone();
        step.external_run_ref = Some("thread-1:turn-old".into());
        step.runtime_event_cursor = Some("turn.resume_poll:waiting_approval".into());
        step.resume_after_event_seq = Some(0);
        p.state.update_workflow_step_run(step).await.unwrap();
    }
    p.fail_b_once().await;
    let (entered, release) = p.client.create_gate.get_or_init(Default::default);
    let mut worker = Box::pin(p.execute(&p.b));
    tokio::select! {
        _=entered.notified()=>{},
        response=&mut worker=>panic!("missing create: {response}"),
    }
    p.cancel().await;
    release.notify_one();
    assert_eq!(worker.await["step"]["status"], "cancelled");
    p.cancel().await;
    p.cancel().await;
    let calls = p.interrupts().await;
    assert_eq!(
        calls.iter().filter(|s| s.as_str() == "turn-2").count(),
        2,
        "{calls:?}"
    );
    assert_eq!(calls.iter().filter(|s| s.as_str() == "turn-1").count(), 1);
    assert!(calls.iter().filter(|s| s.as_str() == "turn-old").count() <= 1);
    let logs = p
        .state
        .list_audit_logs(Some(p.run.primary_session_id))
        .await
        .unwrap();
    let attempt = p
        .state
        .get_workflow_step_run(p.b.id)
        .await
        .unwrap()
        .active_attempt_id
        .unwrap();
    assert!(logs.iter().any(|l| l.resource_id == Some(p.b.id)
        && l.details["attempt_id"] == json!(attempt)
        && l.details["external_run_ref"]
            == if resume {
                "thread-1:turn-2"
            } else {
                "thread-2:turn-2"
            }
        && l.details["confirmed"] == true));
}

async fn create_receipt_failure(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running"]).await;
    let (entered, release) = p.client.create_gate.get_or_init(Default::default);
    *p.client.fail_interrupt_once.lock().await = Some("turn-1".into());
    let mut worker =
        Box::pin(crate::codex_app_server::FAIL_TURN_RECEIPT.scope((), p.execute(&p.a)));
    tokio::select! {
        _=entered.notified()=>{},
        response=&mut worker=>panic!("missing create: {response}"),
    }
    p.cancel().await;
    release.notify_one();
    assert_eq!(worker.await["step"]["status"], "cancelled");
    p.cancel().await;
    assert_eq!(p.interrupts().await, ["turn-1", "turn-1"]);
    let logs = p.state.list_audit_logs(p.a.session_id).await.unwrap();
    assert!(logs.iter().any(|log| log.resource_id == Some(p.a.id)
        && log.details["external_run_ref"] == "thread-1:turn-1"
        && log.details["confirmed"] == true));
}
both_stores!(receipt_failure, create_receipt_failure);

async fn cancel_at_write(pg: bool, strategy: &str, takeover: bool) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running", "running"]).await;
    p.execute(&p.a).await;
    p.fail_b_once().await;
    {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut worker = Box::pin(DELEGATED_WRITES.scope(tx, p.execute(&p.b)));
        for expected in ["queued", "before_step", "step"] {
            let (write, resume) = tokio::select! {
                m=rx.recv()=>m.unwrap(),
                response=&mut worker=>panic!("missed {expected} in {response}"),
            };
            assert_eq!(write, expected);
            if write == "before_step" {
                p.cancel().await;
            }
            if takeover && write == "step" {
                break;
            }
            resume.send(()).unwrap();
        }
        if !takeover {
            drop(rx);
            worker.await;
        }
    }
    if takeover {
        let job = p
            .state
            .list_session_loop_jobs_for_session(p.run.primary_session_id)
            .await
            .unwrap()
            .pop()
            .unwrap();
        provider_harness_tests::expire_workflow_completion_claims(&p.state, job.id, p.b.id).await;
        let expired = p.state.get_session_loop_job(job.id).await.unwrap();
        recover_lost_delegated_worker(&p.state, &expired)
            .await
            .unwrap();
    }
    p.check_retry().await;
    assert!(workflow_step_status_terminal(
        &p.state.get_workflow_step_run(p.b.id).await.unwrap().status
    ));
}

async fn unconfirmed(pg: bool, strategy: &str, status: &'static str) {
    let p = Parallel::pending(pg, strategy).await;
    *p.client.invalid_interrupt.lock().await = Some(status);
    p.cancel().await;
    p.cancel().await;
    p.cancel().await;
    assert_eq!(p.interrupts().await, ["turn-1", "turn-2", "turn-1"]);
}

async fn overlap(pg: bool, strategy: &str, blocked: &str) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running"]).await;
    let (entered, _) = p.client.poll_gate.get_or_init(Default::default);
    let mut worker = Box::pin(p.execute(&p.a));
    tokio::select! {
        _=entered.notified()=>{},
        response=&mut worker=>panic!("missed poll: {response}"),
    }
    let f = p.bridge(&p.b).await;
    p.state
        .update_workflow_step_delegation_state(
            f.step_id,
            &f.worker_id,
            Some(f.attempt_id),
            Some("thread-2:turn-2".into()),
            Some("turn.created".into()),
            None,
        )
        .await
        .unwrap();
    let (_, started, release) = p.interrupt_gate(blocked);
    let mut cancel = Box::pin(p.cancel());
    tokio::select! {
        _=started.notified()=>{},
        _=&mut cancel=>panic!("missed interrupt"),
    }
    // A separate worker observes cancellation while the HTTP handler is still awaiting the remote.
    let response = tokio::time::timeout(std::time::Duration::from_secs(8), worker)
        .await
        .unwrap();
    assert_eq!(response["step"]["status"], "cancelled");
    release.notify_one();
    cancel.await;
    p.cancel().await;
    assert_eq!(p.interrupts().await, ["turn-1", "turn-2"]);
}

async fn mixed_admission(pg: bool) {
    let p = Parallel::pending(pg, "native_steps").await;
    let (_, started, release) = p.interrupt_gate("turn-1");
    let mut cancel = Box::pin(p.cancel());
    tokio::select! {
        _=started.notified()=>{},
        _=&mut cancel=>panic!("missed interrupt"),
    }
    let session = p.run.primary_session_id;
    assert!(
        !p.state
            .get_session(session)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
    let (status, body) = p.submit().await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        p.state
            .interaction_events(session, None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        p.state
            .list_session_loop_jobs_for_session(session)
            .await
            .unwrap()
            .iter()
            .all(|j| j.status == SessionLoopJobStatus::Completed)
    );
    release.notify_one();
    cancel.await;
}

async fn mixed_continuation(pg: bool) {
    let p = Parallel::new(
        pg,
        "native_steps",
        "codex_app_server",
        vec!["completed", "completed"],
    )
    .await;
    p.execute(&p.a).await;
    p.execute(&p.b).await;
    let (status, body) = p.submit().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        p.state
            .list_session_loop_jobs_for_session(p.run.primary_session_id)
            .await
            .unwrap()
            .iter()
            .any(|j| j.status == SessionLoopJobStatus::Queued)
    );
}

async fn poll_twice(pg: bool, strategy: &str, unknown: bool) {
    let p = Parallel::new(
        pg,
        strategy,
        "codex_app_server",
        vec![
            "running",
            "running",
            if unknown { "unrecognized" } else { "running" },
        ],
    )
    .await;
    for _ in 0..if unknown { 1 } else { 2 } {
        let response = p.execute(&p.a).await;
        assert_eq!(response["step"]["status"], "running", "{response}");
    }
    if unknown {
        p.client.poll_statuses.lock().await.remove(0);
    }
    p.execute(&p.b).await;
    if unknown {
        assert_eq!(
            p.summary().await.delegation_status.as_deref(),
            Some("outcome_unknown")
        );
        assert!(p.interrupts().await.contains(&"turn-1".to_string()));
        assert_eq!(
            p.summary().await.delegation_status.as_deref(),
            Some("outcome_unknown")
        );
    } else {
        p.cancel().await;
        assert_eq!(p.interrupts().await, ["turn-1", "turn-2"]);
        let calls = p.client.calls.lock().await;
        assert_eq!(
            calls.iter().filter(|s| s.as_str() == "poll:turn-1").count(),
            2
        );
        assert_eq!(calls.iter().filter(|s| s.starts_with("turn:")).count(), 2);
    }
}

fn claim(mut step: WorkflowStepRun) -> WorkflowStepRun {
    step.status = "running".into();
    step.claimed_by_worker = Some("delayed".into());
    step.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    step.lease_expires_at = Some(Utc::now() + chrono::Duration::minutes(1));
    step.active_attempt_id = Some(Uuid::new_v4());
    step
}
async fn stale_claim(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "claude_code", vec![]).await;
    let contender = claim(p.a.clone());
    let approval = p.park_a().await;
    p.approve(approval).await;
    let before = p.state.get_workflow_step_run(p.a.id).await.unwrap();
    assert!(!before.approval_ids.is_empty() && !before.tool_call_ids.is_empty());
    assert!(
        p.state
            .claim_workflow_step_run_if_available(contender, Utc::now())
            .await
            .is_err()
    );
    let after = p.state.get_workflow_step_run(p.a.id).await.unwrap();
    assert_eq!(after.approval_ids, before.approval_ids);
    assert_eq!(after.tool_call_ids, before.tool_call_ids);
    assert_eq!(after.resume_after_event_seq, before.resume_after_event_seq);
    assert_eq!(p.execute(&p.a).await["step"]["status"], "completed");
    assert_eq!(p.received(&p.a), "resume|alpha|cursor-a");
}

async fn expired_token(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec![]).await;
    let f = p.bridge(&p.a).await;
    let mut a = p.state.get_workflow_step_run(p.a.id).await.unwrap();
    a.lease_expires_at = Some(Utc::now() - chrono::Duration::seconds(1));
    p.state.update_workflow_step_run(a).await.unwrap();
    denied(&f).await;
    let current = p.state.get_workflow_step_run(p.a.id).await.unwrap();
    let mut reclaim = claim(current);
    reclaim.active_attempt_id = Some(f.attempt_id);
    reclaim.claimed_by_worker = Some(f.worker_id.clone());
    let replacement = p
        .state
        .claim_workflow_step_run_if_available(reclaim, Utc::now())
        .await
        .unwrap();
    assert_ne!(replacement.active_attempt_id, Some(f.attempt_id));
    denied(&f).await;
}

async fn shared_session(pg: bool, strategy: &str) {
    let p = Parallel::setup(pg, strategy, "claude_code", vec![], true).await;
    assert_eq!(
        p.submit().await.0,
        StatusCode::CONFLICT,
        "two fresh owners are ambiguous"
    );
    let approval = p.park_a().await;
    p.approve(approval).await;
    let (status, body) = p.submit().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let session = p.run.primary_session_id;
    let events = p.state.interaction_events(session, None, 10).await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload["workflow_step_run_id"], json!(p.a.id));
    let a = p.state.get_workflow_step_run(p.a.id).await.unwrap();
    let version = p.state.get_session(session).await.unwrap().agent_version_id;
    let call = a.tool_call_ids[0];
    for step in [&a, &p.b] {
        let delta = crate::workflow_step_execution::step_delta_events(
            &p.state,
            session,
            0,
            version,
            Some(step),
        )
        .await
        .unwrap();
        let owns = step.id == p.a.id;
        assert_eq!(delta.iter().any(|event|matches!(event,InboundRuntimeEvent::ApprovalDecision{approval_id,..} if *approval_id==approval)),owns);
        assert_eq!(delta.iter().any(|event|matches!(event,InboundRuntimeEvent::ToolResult{tool_call_id,..} if *tool_call_id==call)),owns);
        assert_eq!(delta.iter().any(|event|matches!(event,InboundRuntimeEvent::BusinessEvent{event_type,..} if event_type=="session.interaction.applied")),owns);
    }

    let result = p
        .state
        .claim_workflow_step_run_if_available(claim(p.b.clone()), Utc::now())
        .await;
    assert!(result.is_err(), "queued resume must reserve the session");
    assert_eq!(p.execute(&p.a).await["step"]["status"], "completed");
    assert_eq!(p.received(&p.a), "resume|alpha|cursor-a");
    assert_eq!(p.execute(&p.b).await["step"]["status"], "completed");
    assert_eq!(p.received(&p.b), "||");
}

async fn replay(pg: bool, strategy: &str) {
    let p = Parallel::setup(pg, strategy, "claude_code", vec![], true).await;
    let a = p.bridge(&p.a).await;
    let args = json!({"name":"forge_tool_file_read","_meta":{"idempotency_key":"explicit-key"},
            "arguments":{"path":"owner.txt"}});
    let workspace = p.state.workspace_root.join(a.session_id.to_string());
    fs::create_dir_all(&workspace).unwrap();
    fs::write(workspace.join("owner.txt"), "A only").unwrap();
    a.call(&a.raw_token, json!(1), &args).await;
    let cached = a.call(&a.raw_token, json!(2), &args).await;
    assert_eq!(cached["idempotent_replay"], true);
    let mut step = p.state.get_workflow_step_run(a.step_id).await.unwrap();
    step.status = "completed".into();
    step.lease_expires_at = None;
    p.state.update_workflow_step_run(step).await.unwrap();
    let b = p.bridge(&p.b).await;
    let (status, body) = request_value(
        p.app.clone(),
        BridgeFixture::tool_request(&b.raw_token, json!(3), &args),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(!body.to_string().contains("A only"));
}

both_stores!(repeat, repeat_cancel);
both_stores!(late_first, cancel_interrupted_create, false);
both_stores!(late_resume, cancel_interrupted_create, true);
both_stores!(before_step, cancel_at_write, false);
both_stores!(takeover, cancel_at_write, true);
both_stores!(missing_status, unconfirmed, "missing");
both_stores!(wrong_id, unconfirmed, "wrong");
both_stores!(running_status, unconfirmed, "running");
both_stores!(overlap_completed, overlap, "turn-2");
both_stores!(overlap_claimed, overlap, "turn-1");
both_stores!(pending_turn, poll_twice, false);
both_stores!(unknown_stop, poll_twice, true);
both_stores!(delayed_claim, stale_claim);
both_stores!(expired_lease, expired_token);
both_stores!(shared_primary, shared_session);
both_stores!(explicit_key, replay);

#[tokio::test]
async fn stopped_mixed() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    mixed_admission(false).await;
    mixed_continuation(false).await;
}
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_stopped_mixed() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    mixed_admission(true).await;
    mixed_continuation(true).await;
}
async fn scope_readers(p: &Parallel) {
    let org = p
        .state
        .create_organization(
            CreateOrganization {
                name: "Scopes".into(),
                slug: format!("scopes-{}", Uuid::new_v4()),
            },
            None,
        )
        .await
        .unwrap();
    let team = p
        .state
        .create_team(
            org.id,
            CreateTeam {
                name: "Team".into(),
                slug: "scope-team".into(),
            },
        )
        .await
        .unwrap();
    for (name, agent) in [
        ("primary", p.b.agent_id.unwrap()),
        ("child", p.a.agent_id.unwrap()),
    ] {
        let project = p
            .state
            .create_project(
                team.id,
                CreateProject {
                    name: name.into(),
                    slug: name.into(),
                },
            )
            .await
            .unwrap();
        p.state
            .create_membership(
                org.id,
                CreateMembership {
                    user_id: name.into(),
                    team_id: Some(team.id),
                    project_id: Some(project.id),
                    role: "operator".into(),
                },
            )
            .await
            .unwrap();
        match &p.state.store {
            StoreBackend::Memory(inner) => {
                let mut store = inner.write().await;
                let a = store.agents.get_mut(&agent).unwrap();
                a.team_id = Some(team.id);
                a.project_id = Some(project.id);
            }
            StoreBackend::Postgres(pool) => {
                sqlx::query(
                    "UPDATE agents SET team_id=$1, project_id=$2 WHERE tenant_id=$3 AND id=$4",
                )
                .bind(team.id)
                .bind(project.id)
                .bind(p.state.tenant_id)
                .bind(agent)
                .execute(pool)
                .await
                .unwrap();
            }
        }
    }
}
async fn check_scoped_readback(p: &Parallel) {
    let base = format!("/api/workflow-runs/{}", p.run.id);
    let full = p.summary().await;
    assert_eq!(full.external_run_ref.as_deref(), Some("thread-2:turn-2"));
    assert!(full.runtime_event_cursor.is_some());
    let unrestricted: WorkflowRun = request_json(
        p.app.clone(),
        Request::builder()
            .uri(&base)
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(unrestricted.external_run_ref, full.external_run_ref);
    assert_eq!(unrestricted.runtime_event_cursor, full.runtime_event_cursor);
    let mut leaked = Vec::new();
    for uri in [
        "/api/workflow-runs".to_string(),
        base.clone(),
        format!("{base}/delegation"),
        format!("{base}/cancel"),
    ] {
        let request = if uri.ends_with("/cancel") {
            json_request_with_headers(
                "POST",
                &uri,
                json!({}),
                &[
                    ("x-mdn-agents-subject", "primary"),
                    ("x-mdn-agents-roles", "operator"),
                ],
            )
        } else {
            Request::builder()
                .uri(&uri)
                .header("x-mdn-agents-subject", "primary")
                .header("x-mdn-agents-roles", "viewer")
                .body(Body::empty())
                .unwrap()
        };
        let (status, body) = request_value(p.app.clone(), request).await;
        assert_eq!(status, StatusCode::OK, "{uri} {body}");
        let row = if let Some(rows) = body.as_array() {
            rows.iter().find(|v| v["id"] == json!(p.run.id)).unwrap()
        } else {
            &body
        };
        if !row["external_run_ref"].is_null()
            || !row["runtime_event_cursor"].is_null()
            || row.to_string().contains("thread-2:turn-2")
        {
            leaked.push(uri);
        }
    }
    assert!(leaked.is_empty(), "hidden child summary on {leaked:?}");
}

async fn scoped_audit(pg: bool, strategy: &str) {
    let p = Parallel::new(pg, strategy, "codex_app_server", vec!["running", "running"]).await;
    p.execute(&p.b).await;
    let (entered, _) = p.client.poll_gate.get_or_init(Default::default);
    let mut worker = Box::pin(p.execute(&p.a));
    tokio::select! {
        _=entered.notified()=>{},
        response=&mut worker=>panic!("missed child poll: {response}"),
    }
    let child = p.state.get_workflow_step_run(p.a.id).await.unwrap();
    // The latest run summary contains a child identifier. It must not be echoed in the primary audit.
    p.fail_b_once().await;
    p.cancel().await;
    // The child worker, not a repeat request, must record the retry.
    assert_eq!(
        worker.await["step"]["output_payload"]["delegated_runtime"]["cancel_acknowledged"],
        true
    );
    p.check_retry().await;
    scope_readers(&p).await;
    check_scoped_readback(&p).await;
    let read = |name: &str| {
        request_json::<Vec<AuditLog>>(
            p.app.clone(),
            Request::builder()
                .uri("/api/audit-logs")
                .header("x-mdn-agents-subject", name)
                .header("x-mdn-agents-roles", "viewer")
                .body(Body::empty())
                .unwrap(),
        )
    };
    let primary = read("primary").await;
    assert!(primary.iter().any(|l| l.resource_id==Some(p.run.id)&&l.action.starts_with("workflow.run.cancel")));
    let primary_audit = serde_json::to_string(&primary).unwrap();
    for secret in [
        child.external_run_ref.unwrap(),
        "turn-2".into(),
        child.active_attempt_id.unwrap().to_string(),
    ] {
        assert!(
            !primary_audit.contains(&secret),
            "hidden child data in primary audit: {secret}"
        );
    }
    let child_logs = read("child").await;
    assert!(child_logs.iter().all(|l| l.session_id == child.session_id));
    for confirmed in [false, true] {
        assert!(child_logs.iter().any(|l| l.resource_id == Some(p.a.id)
            && l.details["workflow_run_id"] == json!(p.run.id)
            && l.details["attempt_id"] == json!(child.active_attempt_id)
            && l.details["external_run_ref"] == "thread-2:turn-2"
            && l.details["confirmed"] == confirmed));
    }
}
both_stores!(audit, scoped_audit);

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_migration_0117_populated_upgrade() {
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use std::str::FromStr;
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap();
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let db = format!("upgrade_0117_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE {db}"))
        .execute(&admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect_with(PgConnectOptions::from_str(&url).unwrap().database(&db))
        .await
        .unwrap();
    let check = std::panic::AssertUnwindSafe(check_upgrade(&pool));
    let result = futures_util::FutureExt::catch_unwind(check).await;
    pool.close().await;
    sqlx::query(&format!("DROP DATABASE {db}"))
        .execute(&admin)
        .await
        .unwrap();
    if let Err(e) = result {
        std::panic::resume_unwind(e);
    }
}

async fn check_upgrade(pool: &sqlx::PgPool) {
    let mut paths = migration_paths().await.unwrap();
    paths.retain(|p| p.file_name().unwrap().to_str().unwrap() < "0117");
    assert!(
        paths
            .last()
            .unwrap()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("0116")
    );
    run_migrations_from_paths(pool, paths).await.unwrap();
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(pool, state.tenant_id).await.unwrap();
    state.store = StoreBackend::Postgres(pool.clone());
    let make = || {
        Parallel::build(
            state.clone(),
            "native_steps",
            "codex_app_server",
            vec!["running", "running"],
            false,
        )
    };
    let mut stopped = Vec::new();
    for decision in ["cancel_requested", "cancelled", "outcome_unknown"] {
        let fixture = make().await;
        parallel_stop_tests::legacy_stop(&fixture, decision).await;
        stopped.push(fixture);
    }
    let p = make().await;
    let r = make().await;
    let missing = make().await;
    let single = make().await;
    sqlx::query("UPDATE workflow_step_runs SET step_type='agent' WHERE tenant_id=$1 AND id=$2")
        .bind(state.tenant_id)
        .bind(single.b.id)
        .execute(pool)
        .await
        .unwrap();
    let mut solo = single.a.clone();
    solo.active_attempt_id = Some(Uuid::new_v4());
    solo.external_run_ref = Some("sole:turn".into());
    solo.runtime_event_cursor = Some("sole-cursor".into());
    solo.resume_after_event_seq = Some(2);
    state.update_workflow_step_run(solo.clone()).await.unwrap();
    let mut good = p.b.clone();
    good.status = "running".into();
    good.active_attempt_id = Some(Uuid::new_v4());
    good.external_run_ref = Some("thread-7:turn-7".into());
    good.runtime_event_cursor = Some("turn.poll:running".into());
    good.claimed_by_worker = Some("worker".into());
    good.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    good.lease_expires_at = Some(Utc::now() - chrono::Duration::seconds(5));
    good.output_payload = json!({"poll_status":"running","delegated_runtime":{"poll":{"turn_id":"turn-7","status":"running"},"external_run_ref":"thread-7:turn-7","runtime_event_cursor":"turn.poll:running"}});
    state.update_workflow_step_run(good.clone()).await.unwrap();
    let mut copied = p.a.clone();
    copied.active_attempt_id = Some(Uuid::new_v4());
    copied.external_run_ref = good.external_run_ref.clone();
    copied.runtime_event_cursor = good.runtime_event_cursor.clone();
    copied.resume_after_event_seq = Some(9);
    state.update_workflow_step_run(copied).await.unwrap();
    let mut queued = r.a.clone();
    queued.active_attempt_id = Some(Uuid::new_v4());
    queued.external_run_ref = Some("thread-9:turn-9".into());
    // The thread and turn belong to this step, but the cursor came from a sibling.
    queued.runtime_event_cursor = good.runtime_event_cursor.clone();
    state
        .update_workflow_step_run(queued.clone())
        .await
        .unwrap();
    let mut absent = missing.a.clone();
    absent.active_attempt_id = Some(Uuid::new_v4());
    absent.resume_after_event_seq = Some(1);
    state.update_workflow_step_run(absent).await.unwrap();
    for (s, thread, turn) in [
        (&good, "thread-7", "turn-7"),
        (&queued, "thread-9", "turn-9"),
    ] {
        state.record_codex_app_server_run("delegated_runtime.turn.create",Some(thread.into()),Some(turn.into()),None,
            json!({"metadata":{"workflow_run_id":s.workflow_run_id,"workflow_step_run_id":s.id,"attempt_id":s.active_attempt_id}}),
            json!({"thread_id":thread,"turn_id":turn})).await.unwrap();
    }
    let session = queued.session_id.unwrap();
    state.append_event("worker",Some(queued.id),session,"workflow.delegated_runtime.dispatch_requested",
        json!({"workflow_run_id":r.run.id,"workflow_step_run_id":queued.id,"attempt_id":queued.active_attempt_id})).await.unwrap();
    state.append_event("worker",Some(queued.id),session,"workflow.delegated_runtime.waiting_approval",
        json!({"workflow_run_id":r.run.id,"workflow_step_run_id":queued.id,"resume_after_event_seq":1})).await.unwrap();
    run_migrations(pool).await.unwrap();
    for fixture in &stopped {
        parallel_stop_tests::check_legacy_stop(fixture).await;
    }
    let unchanged = state.get_workflow_step_run(solo.id).await.unwrap();
    assert_eq!(unchanged.external_run_ref, solo.external_run_ref);
    assert_eq!(unchanged.runtime_event_cursor, solo.runtime_event_cursor);
    assert_eq!(unchanged.status, solo.status);
    let recovered = state.get_workflow_step_run(queued.id).await.unwrap();
    assert_eq!(recovered.external_run_ref, queued.external_run_ref);
    assert!(recovered.runtime_event_cursor.is_none());
    let a = state.get_workflow_step_run(p.a.id).await.unwrap();
    assert_eq!(a.status, "requires_action");
    assert!(a.external_run_ref.is_none() && a.runtime_event_cursor.is_none());
    let held_session = a.session_id.unwrap();
    state
        .append_event(
            "user",
            None,
            held_session,
            "user.message",
            json!({"message":"continue"}),
        )
        .await
        .unwrap();
    assert!(
        state
            .list_session_loop_jobs_for_session(held_session)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        state.get_workflow_step_run(a.id).await.unwrap().status,
        "requires_action"
    );
    let valid = state.get_workflow_step_run(p.b.id).await.unwrap();
    assert_eq!(valid.external_run_ref, good.external_run_ref);
    assert_eq!(valid.runtime_event_cursor, good.runtime_event_cursor);
    p.cancel().await;
    assert_eq!(p.interrupts().await, ["turn-7"]);
    assert_eq!(
        state
            .get_workflow_step_run(missing.a.id)
            .await
            .unwrap()
            .status,
        "requires_action"
    );
    assert!(
        state
            .get_workflow_step_run(r.b.id)
            .await
            .unwrap()
            .resume_after_event_seq
            .is_none()
    );
    assert_eq!(
        state
            .get_workflow_step_run(r.a.id)
            .await
            .unwrap()
            .resume_after_event_seq,
        Some(1)
    );
    state
        .append_event(
            "user",
            None,
            session,
            "user.message",
            json!({"message":"continue"}),
        )
        .await
        .unwrap();
    assert!(
        state
            .list_session_loop_jobs_for_session(session)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(r.execute(&r.a).await["step"]["status"], "running");
    assert_eq!(r.execute(&r.b).await["step"]["status"], "running");
    let calls = r.client.calls.lock().await;
    assert_eq!(
        calls
            .iter()
            .filter(|s| s.starts_with("turn:"))
            .collect::<Vec<_>>(),
        ["turn:thread-9", "turn:thread-1"]
    );
}

#[path = "parallel_stop_tests.rs"]
mod parallel_stop_tests;
