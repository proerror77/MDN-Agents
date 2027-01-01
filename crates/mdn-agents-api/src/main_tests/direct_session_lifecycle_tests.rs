use super::session_creator_tests::{ADMIN, ALICE, create_agent, created, send};
use super::session_person_tests::{
    accepted_handoff, assign, delegation, id, legacy_session, review_plan, workflow,
};
use super::workflow_store_postgres_tests::{postgres_workflow_step, postgres_workflow_store_state};
use super::*;

macro_rules! both_stores {
    ($test:ident, $postgres:ident, $check:ident) => {
        #[tokio::test]
        async fn $test() {
            Box::pin($check(test_state_with_worker(Arc::new(
                InlineExecutionWorker,
            ))))
            .await;
        }

        #[tokio::test]
        #[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
        async fn $postgres() {
            Box::pin($check(postgres_workflow_store_state().await)).await;
        }
    };
}

async fn direct(app: &Router, agent: &Value) -> Uuid {
    id(&created(app, "/api/sessions", json!({"agent_id":agent["id"]}), ALICE).await["id"])
}

async fn active(state: &AppState, session: Uuid) -> (WorkflowRun, TaskGrant) {
    active_task_grant_for_session(state, session)
        .await
        .unwrap()
        .unwrap()
}

async fn check_interrupted_start(state: AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let (session, run) = state
        .insert_direct_session(
            &CreateSession {
                agent_id: id(&agent["id"]),
                environment_id: None,
                title: "Starting".into(),
                message: None,
            },
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    // This is the boundary between the two writes in POST /api/sessions.
    set_managed_session_status(&state, session.id, SessionStatus::Terminated, "interrupt")
        .await
        .unwrap();
    let issued = issue_direct_session_grant(&state, &run, &session).await;
    let run = workflow_run_for_session(&state, session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status, "cancelled");
    assert_eq!(issued.unwrap_err().status, StatusCode::FORBIDDEN);
    assert!(run.root_task_grant_id.is_none());
    assert!(
        state
            .list_task_grants_for_workflow_run(run.id)
            .await
            .unwrap()
            .is_empty()
    );
}

both_stores!(
    interrupt_before_root_grant,
    postgres_interrupt_before_root_grant,
    check_interrupted_start
);

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_run_insert_failure_leaves_no_session() {
    let state = postgres_workflow_store_state().await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    // Restrict the failure to this agent, even when other tests share the database.
    let tag = format!("refuse_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(&format!("CREATE FUNCTION {tag}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF EXISTS (SELECT FROM sessions WHERE id = NEW.primary_session_id AND agent_id = '{}') THEN
            RAISE EXCEPTION 'run insert refused';
          END IF;
          RETURN NEW;
        END $$;
        CREATE TRIGGER {tag} BEFORE INSERT ON workflow_runs FOR EACH ROW EXECUTE FUNCTION {tag}()", id(&agent["id"])))
        .execute(pool).await.unwrap();
    let (status, _) = send(
        &app,
        "POST",
        "/api/sessions",
        json!({"agent_id":agent["id"]}),
        ALICE,
    )
    .await;
    sqlx::raw_sql(&format!(
        "DROP TRIGGER {tag} ON workflow_runs; DROP FUNCTION {tag}()"
    ))
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        !state
            .list_sessions()
            .await
            .unwrap()
            .iter()
            .any(|s| json!(s.agent_id) == agent["id"])
    );
}

// Only a manager can open a plan via HTTP. Seed an approved plan for the nested handoff.
async fn nested_plan(state: &AppState, plan: Uuid, child: Uuid, target: &Value) -> Uuid {
    let mut next = state.get_manager_agent_plan(plan).await.unwrap();
    next.id = Uuid::new_v4();
    next.session_id = child;
    next.manager_agent_id = state.get_session(child).await.unwrap().agent_id;
    next.specialist_agent_id = Some(id(&target["id"]));
    next.audit_trace_id = None;
    state.create_manager_agent_plan(next).await.unwrap().id
}

async fn check_depth(state: AppState, defined: bool, send_message: bool) {
    state
        .policy
        .write()
        .await
        .baseline
        .defaults
        .max_delegation_depth = 1;
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let middle = create_agent(&app, delegation("specialist", &target)).await;
    let manager = create_agent(&app, delegation("manager", &middle)).await;
    let root = if defined {
        id(&created(
            &app,
            "/api/workflow-runs",
            workflow(&app, &manager).await,
            ALICE,
        )
        .await["primary_session_id"])
    } else {
        direct(&app, &manager).await
    };
    let plan = review_plan(&app, root, &middle).await;
    let (_, child) = assign(&app, root, &middle, plan, None).await;
    let second = nested_plan(&state, plan, child, &target).await;
    let handoff = accepted_handoff(&app, child, &target, second).await;
    let path = format!("/api/agent-handoffs/{handoff}/assignment");
    let body = json!({"message":"Review"});
    let (status, reason) = send(&app, "POST", &path, body.clone(), ALICE).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{reason}");
    assert!(
        reason["error"].as_str().unwrap().contains("depth 2"),
        "{reason}"
    );
    let pending = state
        .get_agent_handoff_assignment_for_handoff(handoff)
        .await
        .unwrap()
        .unwrap();
    let id = pending.specialist_session_id;
    let run = active(&state, root).await.0;
    assert_eq!(
        workflow_run_for_session(&state, id)
            .await
            .unwrap()
            .unwrap()
            .id,
        run.id
    );
    let base = format!("/api/agent-handoffs/{handoff}");
    for action in ["escalate", "fail"] {
        let (status, _) = send(&app, "POST", &format!("{base}/{action}"), json!({}), ADMIN).await;
        assert_eq!(status, StatusCode::CONFLICT);
    }

    if send_message {
        let (tool, error) = send(
            &app,
            "POST",
            "/api/tools/file.read/execute",
            json!({"session_id":id,"args":{"path":"README.md"}}),
            ALICE,
        )
        .await;
        created(
            &app,
            &format!("/api/sessions/{id}/messages"),
            json!({"message":"Hello"}),
            ALICE,
        )
        .await;
        let (turn, denied) = run_next_session_loop_job_value(app.clone(), id, "specialist").await;
        let requested = state
            .list_events(id)
            .await
            .unwrap()
            .iter()
            .any(|e| e.event_type == "llm.request");
        let calls = state.list_tool_calls(Some(id)).await.unwrap();
        assert_eq!(
            (tool, requested, calls.len()),
            (StatusCode::FORBIDDEN, false, 0),
            "{error}"
        );
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .contains("task grant is required")
        );
        assert_eq!(turn, StatusCode::FORBIDDEN, "{denied}");
        assert_eq!(
            denied["error"],
            "task grant is required for workflow session"
        );
        assert_eq!(
            state.get_session(id).await.unwrap().status,
            SessionStatus::Failed
        );
    }

    state
        .policy
        .write()
        .await
        .baseline
        .defaults
        .max_delegation_depth = 2;
    if send_message {
        let (status, reason) = send(&app, "POST", &path, body, ALICE).await;
        assert_eq!(status, StatusCode::CONFLICT, "{reason}");
        assert!(
            state
                .workflow_step_for_handoff(handoff)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            state
                .list_task_grants_for_workflow_run(run.id)
                .await
                .unwrap()
                .iter()
                .all(|g| g.session_id != Some(id) && g.source_handoff_id != Some(handoff))
        );
        let escalated = created(&app, &format!("{base}/escalate"), json!({}), ADMIN).await;
        assert_eq!(escalated["human_escalation_status"], "requested");
        let failed = created(
            &app,
            &format!("{base}/fail"),
            json!({"reason":"No grant"}),
            ADMIN,
        )
        .await;
        assert_eq!(failed["status"], "failed");
        set_managed_session_status(&state, child, SessionStatus::Terminated, "source ended")
            .await
            .unwrap();
        assert_eq!(
            state.get_session(id).await.unwrap().status,
            SessionStatus::Failed
        );
        assert_eq!(
            state.get_agent_handoff_event(handoff).await.unwrap().status,
            "failed"
        );
        assert_eq!(
            state
                .session_thread_for_handoff(handoff)
                .await
                .unwrap()
                .unwrap()
                .status,
            "failed"
        );
        return;
    }
    let resumed = created(&app, &path, body, ALICE).await;
    assert_eq!(resumed["id"], json!(pending.id));
    assert_eq!(resumed["specialist_session_id"], json!(id));
    let (_, grant) = active(&state, id).await;
    assert_eq!(
        grant.parent_grant_id,
        Some(active(&state, child).await.1.id)
    );
    let context = build_harness_context(&state, id, None, None).await.unwrap();
    assert_eq!(context.task_grant_id, Some(grant.id));
    let result = created(
        &app,
        "/api/tools/approval.request/execute",
        json!({"session_id":id,"task_grant_id":grant.id,"args":{"action":"manual.review"}}),
        ALICE,
    )
    .await;
    assert!(result.get("approval_id").is_some(), "{result}");
}

async fn direct_depth(state: AppState) {
    check_depth(state.clone(), false, false).await;
    check_depth(state, false, true).await;
}
async fn defined_depth(state: AppState) {
    check_depth(state.clone(), true, false).await;
    check_depth(state, true, true).await;
}

both_stores!(
    direct_depth_refusal_and_retry,
    postgres_direct_depth_refusal_and_retry,
    direct_depth
);
both_stores!(
    defined_depth_refusal_and_retry,
    postgres_defined_depth_refusal_and_retry,
    defined_depth
);

async fn check_abandoned(state: AppState) {
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let (run, parent) = active(&state, root).await;
    let mut grants = vec![];
    for (status, expected) in [
        (SessionStatus::Failed, "failed"),
        (SessionStatus::Terminated, "cancelled"),
    ] {
        let plan = review_plan(&app, root, &target).await;
        let (_, child) = assign(&app, root, &target, plan, None).await;
        let (_, grant) = active(&state, child).await;
        set_managed_session_status(&state, child, status, "stopped")
            .await
            .unwrap();
        let step = state
            .get_workflow_step_run(grant.workflow_step_run_id.unwrap())
            .await
            .unwrap();
        assert_eq!(step.status, expected);
        assert_eq!(
            state.get_task_grant(grant.id).await.unwrap().status,
            "cancelled"
        );
        grants.push(grant.id);
    }
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "running"
    );
    apply_provider_completion(&state, root, Some(parent.id), "completed", "Done")
        .await
        .unwrap();
    for id in grants {
        assert_eq!(state.get_task_grant(id).await.unwrap().status, "cancelled");
    }
}

both_stores!(
    abandoned_child_grant,
    postgres_abandoned_child_grant,
    check_abandoned
);

async fn check_patch(state: AppState) {
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let (_, child) = assign(
        &app,
        root,
        &target,
        review_plan(&app, root, &target).await,
        None,
    )
    .await;
    let step = active(&state, child).await.1.workflow_step_run_id.unwrap();
    let before = state.get_workflow_step_run(step).await.unwrap();
    let (status, error) = send(
        &app,
        "PATCH",
        &format!("/api/workflow-step-runs/{step}"),
        json!({"artifact_ids":[Uuid::new_v4()]}),
        ADMIN,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(
        json!(state.get_workflow_step_run(step).await.unwrap()),
        json!(before)
    );
    assert_eq!(
        state.get_session(root).await.unwrap().acts_for.as_deref(),
        Some("alice")
    );
}
both_stores!(direct_step_patch, postgres_direct_step_patch, check_patch);

async fn check_scopes(state: AppState) {
    let app = build_router(state.clone());
    let target = create_agent(&app,json!({"agent_role":"specialist","semantic_scopes":{"domain_scope":"finance","project_scope":"billing"}})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let plan = review_plan(&app, root, &target).await;
    let handoff = created(
        &app,
        &format!("/api/sessions/{root}/agent-handoffs"),
        json!({
            "target_agent_id":target["id"],"manager_plan_id":plan,"intent":"review","payload":{},
            "schema_version":"handoff.v1","risk_level":"low",
            "semantic_scopes":{"domain_scope":"finance","repo_scope":"other"}
        }),
        ALICE,
    )
    .await;
    let base = format!("/api/agent-handoffs/{}", id(&handoff["id"]));
    created(
        &app,
        &format!("{base}/accept"),
        json!({"reason":"ready"}),
        ADMIN,
    )
    .await;
    let assignment = created(&app, &format!("{base}/assignment"), json!({}), ALICE).await;
    let packet = build_context_packet(&state, id(&assignment["specialist_session_id"]))
        .await
        .unwrap();
    let allowed = json!({"domain_scope":"finance"});
    assert_eq!(assignment["semantic_scopes"], allowed);
    assert_eq!(packet.semantic_scopes, allowed);
}
both_stores!(
    direct_scope_intersection,
    postgres_direct_scope_intersection,
    check_scopes
);

async fn check_cost(state: AppState) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let _guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let calls = Arc::new(AtomicUsize::new(0));
    let (addr, server) = wave1_budgets_and_brakes_tests::spawn_mock_openai_server(
        Arc::default(),
        calls.clone(),
        json!({
            "choices":[{"message":{"content":"Ready","tool_calls":[]}}],
            "usage":{"prompt_tokens":50,"completion_tokens":20,"total_tokens":70}
        }),
    )
    .await;
    let _base = EnvVarGuard::set("MDN_AGENTS_PROVIDER_BASE_URL", &format!("http://{addr}"));
    let _key = EnvVarGuard::set("MDN_AGENTS_PROVIDER_API_KEY", "test-env-key");
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    created(
        &app,
        &format!("/api/sessions/{root}/messages"),
        json!({"message":"First"}),
        ALICE,
    )
    .await;
    run_next_session_loop_job(app.clone(), root, "manager").await;
    let (_, before) = active(&state, root).await;
    assert!(before.cost_usd_micros_used > 0);
    let (_, child) = assign(
        &app,
        root,
        &target,
        review_plan(&app, root, &target).await,
        None,
    )
    .await;
    let (_, grant) = active(&state, child).await;
    assert_eq!(
        grant.max_cost_usd_micros.unwrap(),
        before.max_cost_usd_micros.unwrap() - before.cost_usd_micros_used
    );
    let (status, body) = run_next_session_loop_job_value(app, child, "specialist").await;
    server.abort();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let charged = state
        .get_task_grant(grant.id)
        .await
        .unwrap()
        .cost_usd_micros_used;
    assert!(charged > 0);
    assert_eq!(
        state
            .get_task_grant(before.id)
            .await
            .unwrap()
            .cost_usd_micros_used,
        before.cost_usd_micros_used + charged
    );
}
both_stores!(
    inherited_cost_remainder,
    postgres_inherited_cost_remainder,
    check_cost
);

async fn check_descendants(mut state: AppState) {
    state.execution_worker = Arc::new(QueueBackedExecutionWorker);
    if let StoreBackend::Postgres(pool) = &state.store {
        state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    }
    let app = build_router(state.clone());
    let leaf = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let mut middle = delegation("specialist", &leaf);
    middle["tools"] = json!(["file.write", "approval.request"]);
    let target = create_agent(&app, middle).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let old = legacy_session(&state, &manager, "alice").await;
    let (_, untouched) = assign(
        &app,
        old,
        &target,
        review_plan(&app, old, &target).await,
        None,
    )
    .await;
    set_managed_session_status(&state, old, SessionStatus::Terminated, "old session")
        .await
        .unwrap();
    assert!(
        !state
            .get_session(untouched)
            .await
            .unwrap()
            .status
            .is_terminal()
    );

    for cause in [
        "interrupt",
        "failure",
        "complete",
        "cancel",
        "specialist",
        "result",
    ] {
        let root = direct(&app, &manager).await;
        let (run, grant) = active(&state, root).await;
        let plan = review_plan(&app, root, &target).await;
        let (handoff, idle) = assign(&app, root, &target, plan, None).await;
        set_managed_session_status(&state, idle, SessionStatus::Idle, "waiting")
            .await
            .unwrap();
        let (_, nested) = assign(
            &app,
            idle,
            &leaf,
            nested_plan(&state, plan, idle, &leaf).await,
            None,
        )
        .await;
        let (_, waiting) = assign(
            &app,
            root,
            &target,
            review_plan(&app, root, &target).await,
            None,
        )
        .await;
        let queued = session_end_tests::enqueue(&state, &app, waiting).await;
        let approval = session_end_tests::pending(&state, &app, waiting).await;
        let plan = review_plan(&app, root, &target).await;
        let remote_handoff = created(&app,&format!("/api/sessions/{root}/agent-handoffs"),json!({
            "target_agent_id":target["id"],"manager_plan_id":plan,"intent":"review","payload":{},
            "schema_version":"handoff.v1","risk_level":"low","remote_computer_required":true
        }),ALICE).await;
        let base = format!("/api/agent-handoffs/{}", id(&remote_handoff["id"]));
        created(
            &app,
            &format!("{base}/accept"),
            json!({"reason":"ready"}),
            ADMIN,
        )
        .await;
        let assignment = created(&app, &format!("{base}/assignment"), json!({}), ALICE).await;
        assert_eq!(assignment["status"], "waiting_remote_computer");
        let remote = id(&assignment["specialist_session_id"]);
        let computer = created(
            &app,
            "/api/remote-computers",
            json!({
                "name":format!("pooled-{remote}"), "profile":"workspace-write",
                "pod_name":format!("pod-{remote}"), "metadata":{"warm_pool":true}
            }),
            ADMIN,
        )
        .await;
        let lease = created(
            &app,
            &format!("/api/remote-computers/{}/leases", id(&computer["id"])),
            json!({"session_id":remote,"worker_id":"worker","lease_seconds":900,"metadata":{"on_demand":false}}),
            ADMIN,
        ).await;
        match cause {
            "interrupt" => {
                created(
                    &app,
                    &format!("/api/sessions/{root}/events"),
                    json!({"events":[{"type":"user.interrupt","payload":{}}]}),
                    ALICE,
                )
                .await;
            }
            "failure" => {
                set_managed_session_status(&state, root, SessionStatus::Failed, "failed")
                    .await
                    .unwrap();
            }
            "complete" => {
                apply_provider_completion(&state, root, Some(grant.id), "completed", "Done")
                    .await
                    .unwrap();
            }
            "cancel" => {
                created(
                    &app,
                    &format!("/api/workflow-runs/{}/cancel", run.id),
                    json!({}),
                    ALICE,
                )
                .await;
            }
            _ => {
                if cause == "result" {
                    created(
                        &app,
                        &format!("/api/agent-handoffs/{handoff}/complete"),
                        json!({"result":{"answer":"Ready"}}),
                        ADMIN,
                    )
                    .await;
                } else {
                    set_managed_session_status(
                        &state,
                        idle,
                        SessionStatus::Terminated,
                        "interrupted",
                    )
                    .await
                    .unwrap();
                }
                assert_eq!(
                    state.get_session(nested).await.unwrap().status,
                    SessionStatus::Terminated
                );
                assert!(
                    !state
                        .get_session(waiting)
                        .await
                        .unwrap()
                        .status
                        .is_terminal()
                );
                assert_eq!(
                    state.get_approval(approval.id).await.unwrap().status,
                    "pending"
                );
                set_managed_session_status(&state, root, SessionStatus::Terminated, "stop")
                    .await
                    .unwrap();
            }
        }
        let mut snapshots = vec![];
        for session in [root, idle, waiting, remote, nested] {
            let saved = state.get_session(session).await.unwrap();
            assert!(
                saved.status.is_terminal(),
                "{cause} left {session} {:?}",
                saved.status
            );
            snapshots.push((
                session,
                json!(saved),
                state.list_events(session).await.unwrap().len(),
            ));
        }
        assert_eq!(
            state.get_approval(approval.id).await.unwrap().status,
            "rejected"
        );
        assert_eq!(
            state
                .get_tool_call(approval.tool_call_id.unwrap())
                .await
                .unwrap()
                .status,
            "denied"
        );
        assert_eq!(
            state.execution_queue.get(queued.id).await.unwrap().status,
            ExecutionJobStatus::Canceled
        );
        assert_eq!(
            state
                .list_remote_computer_leases()
                .await
                .unwrap()
                .iter()
                .find(|l| json!(l.id) == lease["id"])
                .unwrap()
                .status,
            "released"
        );
        let steps = state.list_workflow_step_runs(run.id).await.unwrap();
        let grants = state
            .list_task_grants_for_workflow_run(run.id)
            .await
            .unwrap();
        assert!(
            steps
                .iter()
                .all(|s| workflow_step_status_terminal(&s.status))
        );
        assert!(grants.iter().all(|g| g.status != "active"));
        for step in &steps {
            let grant = grants
                .iter()
                .find(|g| Some(g.id) == step.task_grant_id)
                .unwrap();
            let expected = if step.status == "completed" {
                "completed"
            } else {
                "cancelled"
            };
            assert_eq!(grant.status, expected, "{cause}");
        }
        set_managed_session_status(&state, root, SessionStatus::Terminated, "retry")
            .await
            .unwrap();
        for (session, saved, count) in snapshots {
            assert_eq!(json!(state.get_session(session).await.unwrap()), saved);
            assert_eq!(
                state.list_events(session).await.unwrap().len(),
                count,
                "{cause}"
            );
        }
        assert_eq!(
            json!(state.list_workflow_step_runs(run.id).await.unwrap()),
            json!(steps)
        );
        assert_eq!(
            json!(
                state
                    .list_task_grants_for_workflow_run(run.id)
                    .await
                    .unwrap()
            ),
            json!(grants)
        );
    }
}
both_stores!(end_descendants, postgres_end_descendants, check_descendants);

async fn prepared_step(state: &AppState) -> (Uuid, WorkflowStepRun, TaskGrant) {
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let (run, parent) = active(state, root).await;
    let handoff =
        accepted_handoff(&app, root, &target, review_plan(&app, root, &target).await).await;
    let child = state
        .create_session_with_scope(
            CreateSession {
                agent_id: id(&target["id"]),
                environment_id: None,
                title: "Specialist".into(),
                message: None,
            },
            None,
            None,
            None,
            crate::types::session::SessionOrigin::handoff(root),
        )
        .await
        .unwrap();
    let mut step = postgres_workflow_step(run.id, "review", Utc::now());
    step.session_id = Some(child.id);
    step.step_type = "handoff".into();
    step.handoff_id = Some(handoff);
    let grant = TaskGrant {
        id: Uuid::new_v4(),
        parent_grant_id: Some(parent.id),
        workflow_step_run_id: Some(step.id),
        session_id: Some(child.id),
        grantee_session_id: Some(child.id),
        grantee_agent_id: Some(child.agent_id),
        source_handoff_id: Some(handoff),
        ..parent
    };
    (root, step, grant)
}

async fn check_ended_specialist(state: AppState) {
    let (_, step, grant) = prepared_step(&state).await;
    let child = step.session_id.unwrap();
    set_managed_session_status(&state, child, SessionStatus::Terminated, "interrupt")
        .await
        .unwrap();
    let error = state
        .create_workflow_step_run_with_task_grant(step, grant)
        .await
        .unwrap_err();
    assert!(error.message.contains("terminal"), "{error:?}");
}
both_stores!(
    ended_specialist_gets_no_step,
    postgres_ended_specialist_gets_no_step,
    check_ended_specialist
);

// Wait for the database lock graph, independent of wall-clock scheduling.
async fn blocked_by(pool: &sqlx::PgPool, blockers: &[i32], exclude: i32) -> i32 {
    tokio::time::timeout(std::time::Duration::from_secs(10),async {
        loop {
            if let Some(pid) = sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE pid <> $2 AND pg_blocking_pids(pid) && $1::int[] LIMIT 1")
                .bind(blockers).bind(exclude).fetch_optional(pool).await.unwrap() { return pid; }
        }
    }).await.expect("expected a blocked transaction")
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_end_sees_assignment_that_commits_while_waiting() {
    end_during_assignment(false).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_completion_during_assignment() {
    end_during_assignment(true).await;
}

async fn end_during_assignment(complete: bool) {
    let state = postgres_workflow_store_state().await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let (root, step, grant) = prepared_step(&state).await;
    let mut barrier = pool.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM agent_handoff_events WHERE id=$1 FOR UPDATE",
    )
    .bind(step.handoff_id)
    .fetch_one(&mut *barrier)
    .await
    .unwrap();
    let parent = grant.parent_grant_id.unwrap();
    let assignment = state.create_workflow_step_run_with_task_grant(step, grant);
    let interrupt = async {
        let writer = blocked_by(pool, &[pid], 0).await;
        let end = async {
            if complete {
                apply_provider_completion(&state, root, Some(parent), "completed", "Done").await
            } else {
                set_managed_session_status(&state, root, SessionStatus::Terminated, "interrupt")
                    .await
            }
        };
        let release = async {
            blocked_by(pool, &[writer], 0).await;
            barrier.commit().await.unwrap();
        };
        tokio::join!(end, release).0.unwrap();
    };
    let (created, ()) = tokio::join!(assignment, interrupt);
    let (step, grant) = created.unwrap();
    assert_eq!(
        state
            .get_workflow_run(step.workflow_run_id)
            .await
            .unwrap()
            .status,
        if complete { "completed" } else { "cancelled" }
    );
    let saved = state.get_workflow_step_run(step.id).await.unwrap();
    let issued = state.get_task_grant(grant.id).await.unwrap();
    assert_eq!(
        (saved.status.as_str(), issued.status.as_str()),
        ("cancelled", "cancelled")
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_grant_and_interrupt_lock_session_first() {
    let state = postgres_workflow_store_state().await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let app = build_router(state.clone());
    let root = direct(&app, &create_agent(&app, json!({})).await).await;
    let (run, parent) = active(&state, root).await;
    let mut barrier = pool.begin().await.unwrap();
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM workflow_runs WHERE id=$1 FOR UPDATE")
            .bind(run.id)
            .fetch_one(&mut *barrier)
            .await
            .unwrap();
    let insert = state.create_task_grant(TaskGrant {
        id: Uuid::new_v4(),
        parent_grant_id: Some(parent.id),
        ..parent
    });
    let interrupt = async {
        let writer = blocked_by(pool, &[pid], 0).await;
        let end = set_managed_session_status(&state, root, SessionStatus::Terminated, "interrupt");
        let release = async {
            blocked_by(pool, &[pid, writer], writer).await;
            barrier.commit().await.unwrap();
        };
        tokio::join!(end, release).0.unwrap();
    };
    let (issued, ()) = tokio::join!(insert, interrupt);
    let grant = issued.unwrap();
    assert_eq!(
        state.get_task_grant(grant.id).await.unwrap().status,
        "cancelled"
    );
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "cancelled"
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_documented_direct_run_rollback() {
    let sql = include_str!("../../../../docs/foundry-session-person.md")
        .split_once("### Roll back direct runs")
        .expect("document the rollback")
        .1
        .split_once("```sql\n")
        .unwrap()
        .1
        .split_once("```")
        .unwrap()
        .0;
    let mut state = postgres_workflow_store_state().await;
    let StoreBackend::Postgres(pool) = state.store.clone() else {
        unreachable!()
    };
    let tenants = [Uuid::new_v4(), Uuid::new_v4()];
    let mut direct_ids = vec![];
    let mut defined = vec![];
    for tenant in tenants {
        sqlx::query("INSERT INTO tenants (id,name,slug) VALUES ($1,'Rollback test',$2)")
            .bind(tenant)
            .bind(tenant.to_string())
            .execute(&pool)
            .await
            .unwrap();
        state.tenant_id = tenant;
        let app = build_router(state.clone());
        let agent = create_agent(&app, json!({})).await;
        for _ in 0..2 {
            let root = direct(&app, &agent).await;
            direct_ids.push(active(&state, root).await.0.id);
            set_managed_session_status(&state, root, SessionStatus::Terminated, "stop")
                .await
                .unwrap();
        }
        let run = created(
            &app,
            "/api/workflow-runs",
            workflow(&app, &agent).await,
            ALICE,
        )
        .await;
        defined.push((id(&run["id"]), id(&run["workflow_definition_id"])));
    }
    // Use the real tables and constraints, but expose only this test's tenants.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!("CREATE TEMP VIEW workflow_runs AS SELECT * FROM public.workflow_runs WHERE tenant_id IN ('{}','{}')",tenants[0],tenants[1]))
        .execute(&mut *tx).await.unwrap();
    for _ in 0..2 {
        sqlx::raw_sql(sql).execute(&mut *tx).await.unwrap();
        let rows: Vec<(Uuid,Uuid,Uuid)> = sqlx::query_as(
            "SELECT r.id, r.tenant_id, d.id FROM workflow_runs r JOIN workflow_definitions d ON d.id=r.workflow_definition_id AND d.tenant_id=r.tenant_id")
            .fetch_all(&mut *tx).await.unwrap();
        assert_eq!(rows.len(), 6);
        for (run, definition) in &defined {
            assert!(rows.iter().any(|(r, _, d)| r == run && d == definition));
        }
        for tenant in tenants {
            let ids: Vec<_> = rows
                .iter()
                .filter(|(r, t, _)| *t == tenant && direct_ids.contains(r))
                .map(|(_, _, d)| *d)
                .collect();
            assert_eq!(ids.len(), 2);
            assert_eq!(ids[0], ids[1]);
            let count: i64 =
                sqlx::query_scalar("SELECT count(*) FROM workflow_definitions WHERE tenant_id=$1")
                    .bind(tenant)
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
            assert_eq!(count, 2);
        }
    }
    tx.rollback().await.unwrap();
}

fn running_call(session: Uuid, grant: Uuid) -> ToolCall {
    ToolCall {
        event_id: Some(Uuid::new_v4()),
        tool_name: "file.read".into(),
        task_grant_id: Some(grant),
        status: "running".into(),
        risk_level: "low".into(),
        policy_decision: json!({"decision":"allowed"}),
        started_at: Some(Utc::now()),
        ..provider_harness_tests::waiting_approval_tool_call(session)
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_specialist_interrupt_during_nested_tool_start() {
    let state = postgres_workflow_store_state().await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let app = build_router(state.clone());
    let leaf = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let target = create_agent(&app, delegation("specialist", &leaf)).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let plan = review_plan(&app, root, &target).await;
    let (_, child) = assign(&app, root, &target, plan, None).await;
    let (_, nested) = assign(
        &app,
        child,
        &leaf,
        nested_plan(&state, plan, child, &leaf).await,
        None,
    )
    .await;
    let (_, grant) = active(&state, nested).await;
    let version = state.agent_version_for_session(nested).await.unwrap();

    // Pause the tool after it locks its grants, before checking the parent step.
    let mut barrier = pool.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM workflow_step_runs WHERE id=$1 FOR UPDATE",
    )
    .bind(grant.workflow_step_run_id)
    .fetch_one(&mut *barrier)
    .await
    .unwrap();
    let start = state.commit_tool_invocation_start(
        running_call(nested, grant.id),
        version.id,
        version.version,
    );
    let interrupt = async {
        let writer = blocked_by(pool, &[pid], 0).await;
        let end = set_managed_session_status(&state, child, SessionStatus::Terminated, "interrupt");
        let release = async {
            blocked_by(pool, &[writer], 0).await;
            barrier.commit().await.unwrap();
        };
        tokio::join!(end, release).0.unwrap();
    };
    let (started, ()) = tokio::join!(start, interrupt);
    started.unwrap();
    assert_eq!(
        state.get_session(child).await.unwrap().status,
        SessionStatus::Terminated
    );
    assert_eq!(
        state.get_session(nested).await.unwrap().status,
        SessionStatus::Terminated
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_root_completion_during_specialist_charge() {
    let state = postgres_workflow_store_state().await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let (_, child) = assign(
        &app,
        root,
        &target,
        review_plan(&app, root, &target).await,
        None,
    )
    .await;
    let (_, parent) = active(&state, root).await;
    let (_, grant) = active(&state, child).await;

    // Pause completion just after the tool call takes its grant reference.
    let mut barrier = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE audit_logs IN SHARE MODE")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *barrier)
        .await
        .unwrap();
    let complete = apply_provider_completion(&state, root, Some(parent.id), "completed", "Done");
    let charge = async {
        let writer = blocked_by(pool, &[pid], 0).await;
        let cost = state.add_task_grant_cost(grant.id, 1);
        let release = async {
            blocked_by(pool, &[writer], 0).await;
            barrier.commit().await.unwrap();
        };
        tokio::join!(cost, release).0.unwrap();
    };
    let (completed, ()) = tokio::join!(complete, charge);
    completed.unwrap();
    for previous in [parent, grant] {
        assert_eq!(
            state
                .get_task_grant(previous.id)
                .await
                .unwrap()
                .cost_usd_micros_used,
            previous.cost_usd_micros_used + 1
        );
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_specialist_completion_during_subgrant_charge() {
    let state = postgres_workflow_store_state().await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let specialist = async || {
        let plan = review_plan(&app, root, &target).await;
        assign(&app, root, &target, plan, None).await.1
    };
    let a = specialist().await;
    let b = specialist().await;
    let (run, step_grant) = active(&state, a).await;
    assert!(step_grant.workflow_step_run_id.is_some());

    // The step still points to P, but A now completes with X and B charges Y.
    let path = format!("/api/workflow-runs/{}/task-grants", run.id);
    let issue = async |parent: Uuid, session: Uuid| {
        let body = json!({
            "parent_grant_id": parent, "session_id": session,
            "memory_scope": step_grant.memory_scope, "tool_scope": step_grant.tool_scope,
            "connector_scope": step_grant.connector_scope, "approval_policy": step_grant.approval_policy,
            "external_effects": step_grant.external_effects
        });
        id(&created(&app, &path, body, ALICE).await["id"])
    };
    let x = issue(step_grant.id, a).await;
    let y = issue(x, b).await;
    assert_eq!(active(&state, a).await.1.id, x);
    assert_eq!(active(&state, b).await.1.id, y);

    // Pause completion after its grant locks and before the tool call takes its FK.
    let thread = ensure_primary_session_thread(&state, a).await.unwrap();
    let mut barrier = pool.begin().await.unwrap();
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM session_threads WHERE id=$1 FOR UPDATE")
            .bind(thread.id)
            .fetch_one(&mut *barrier)
            .await
            .unwrap();
    let complete = apply_provider_completion(&state, a, Some(x), "completed", "Done");
    let charge = async {
        let writer = blocked_by(pool, &[pid], 0).await;
        let cost = state.add_task_grant_cost(y, 1);
        let release = async {
            blocked_by(pool, &[writer], 0).await;
            barrier.commit().await.unwrap();
        };
        tokio::join!(cost, release).0.unwrap();
    };
    let (completed, ()) = tokio::join!(complete, charge);
    assert_eq!(completed.unwrap().status, SessionStatus::Terminated);
    for grant in [y, x, step_grant.id] {
        assert_eq!(
            state
                .get_task_grant(grant)
                .await
                .unwrap()
                .cost_usd_micros_used,
            1
        );
    }
}

async fn check_failed_step_grant(state: AppState) {
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let (_, child) = assign(
        &app,
        root,
        &target,
        review_plan(&app, root, &target).await,
        None,
    )
    .await;
    let (_, grant) = active(&state, child).await;
    let step = grant.workflow_step_run_id.unwrap();
    // /fail has written the failed step but has yet to cancel the grant.
    match &state.store {
        StoreBackend::Memory(inner) => {
            let mut store = inner.write().await;
            let step = store.workflow_step_runs.get_mut(&step).unwrap();
            step.status = "failed".into();
            step.completed_at = Some(Utc::now());
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query(
                "UPDATE workflow_step_runs SET status='failed',completed_at=now() WHERE id=$1",
            )
            .bind(step)
            .execute(pool)
            .await
            .unwrap();
        }
    }
    assert_eq!(
        state.get_task_grant(grant.id).await.unwrap().status,
        "active"
    );
    apply_provider_completion(&state, root, grant.parent_grant_id, "completed", "Done")
        .await
        .unwrap();
    assert_eq!(
        state.get_task_grant(grant.id).await.unwrap().status,
        "cancelled"
    );
}
both_stores!(
    failed_step_grant,
    postgres_failed_step_grant,
    check_failed_step_grant
);

async fn check_late_assignment(state: AppState) {
    let app = build_router(state.clone());
    let target = create_agent(&app, json!({"agent_role":"specialist"})).await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let handoff =
        accepted_handoff(&app, root, &target, review_plan(&app, root, &target).await).await;
    let count = state.list_sessions().await.unwrap().len();
    let base = format!("/api/agent-handoffs/{handoff}");
    let path = format!("{base}/assignment");
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let request = crate::store_agent_handoffs::BEFORE_ASSIGNMENT_WRITE
        .scope(gate.clone(), send(&app, "POST", &path, json!({}), ALICE));
    tokio::pin!(request);
    tokio::select! {
        early = &mut request => panic!("assignment did not reach store: {early:?}"),
        _ = gate.wait() => {}
    }
    set_managed_session_status(&state, root, SessionStatus::Terminated, "interrupt")
        .await
        .unwrap();
    let (_, (status, reason)) = tokio::join!(gate.wait(), request);
    assert_eq!(status, StatusCode::CONFLICT, "{reason}");
    assert_eq!(state.list_sessions().await.unwrap().len(), count);
    assert!(
        state
            .get_agent_handoff_assignment_for_handoff(handoff)
            .await
            .unwrap()
            .is_none()
    );
    let failed = created(
        &app,
        &format!("{base}/fail"),
        json!({"reason":"Source ended"}),
        ADMIN,
    )
    .await;
    assert_eq!(failed["status"], "failed");
}
both_stores!(
    late_assignment,
    postgres_late_assignment,
    check_late_assignment
);

async fn check_replayed_root_completion(mut state: AppState) {
    state.execution_worker = Arc::new(QueueBackedExecutionWorker);
    if let StoreBackend::Postgres(pool) = &state.store {
        state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    }
    let app = build_router(state.clone());
    let target = create_agent(
        &app,
        json!({"agent_role":"specialist","tools":["file.write","approval.request"]}),
    )
    .await;
    let manager = create_agent(&app, delegation("manager", &target)).await;
    let root = direct(&app, &manager).await;
    let (_, child) = assign(
        &app,
        root,
        &target,
        review_plan(&app, root, &target).await,
        None,
    )
    .await;
    let queued = session_end_tests::enqueue(&state, &app, child).await;
    let approval = session_end_tests::pending(&state, &app, child).await;
    let event = state
        .append_event(
            "user",
            None,
            root,
            "user.message",
            json!({"message":"Done"}),
        )
        .await
        .unwrap();
    let job = state
        .enqueue_session_loop_job(root, Some(event.id), "user.message")
        .await
        .unwrap();
    state.start_session_loop_job(job.id, "lost").await.unwrap();
    let (_, grant) = active(&state, root).await;
    let args = json!({"summary":"Done","status":"completed"});
    let call = ToolCall {
        tool_name: "complete_task".into(),
        args: args.clone(),
        result: Some(args),
        status: "completed".into(),
        completed_at: Some(Utc::now()),
        ..running_call(root, grant.id)
    };
    let thread = ensure_primary_session_thread(&state, root).await.unwrap();
    let status = SessionStatus::Terminated;
    let thread_status = managed_thread_status_for_session(&status);
    state
        .commit_provider_completion(call, thread.id, status, thread_status, "completed", "Done")
        .await
        .unwrap();
    assert_eq!(
        state.get_approval(approval.id).await.unwrap().status,
        "pending"
    );
    // Lose the worker after the transaction commits, before it closes child work.
    match &state.store {
        StoreBackend::Memory(inner) => {
            inner
                .write()
                .await
                .session_loop_jobs
                .get_mut(&job.id)
                .unwrap()
                .lease_expires_at = Some(Utc::now() - chrono::Duration::seconds(1));
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query("UPDATE session_loop_jobs SET lease_expires_at=now()-interval '1 second' WHERE id=$1").bind(job.id).execute(pool).await.unwrap();
        }
    }
    let settled = run_next_session_loop_job(app.clone(), root, "replacement").await;
    assert_eq!(settled.id, job.id);
    assert_eq!(settled.status, SessionLoopJobStatus::Completed);
    assert!(
        !state
            .list_events(root)
            .await
            .unwrap()
            .iter()
            .any(|e| e.event_type == "llm.request")
    );
    assert_eq!(
        state.get_session(child).await.unwrap().status,
        SessionStatus::Terminated
    );
    assert_eq!(
        state.get_approval(approval.id).await.unwrap().status,
        "rejected"
    );
    assert_eq!(
        state
            .get_tool_call(approval.tool_call_id.unwrap())
            .await
            .unwrap()
            .status,
        "denied"
    );
    assert_eq!(
        state.execution_queue.get(queued.id).await.unwrap().status,
        ExecutionJobStatus::Canceled
    );
}
both_stores!(
    replayed_root_completion,
    postgres_replayed_root_completion,
    check_replayed_root_completion
);
