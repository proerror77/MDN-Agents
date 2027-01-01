use super::*;

#[path = "interrupted_turn_tests.rs"]
mod interrupted_turn_tests;

struct HarnessTestProvider {
    fail: bool,
}

#[async_trait::async_trait]
impl ProviderClient for HarnessTestProvider {
    fn name(&self) -> &'static str {
        "harness-test-provider"
    }

    async fn complete(&self, _context: HarnessContext) -> Result<ProviderResponse, AppError> {
        if self.fail {
            return Err(AppError::bad_request("provider harness test failure"));
        }
        Ok(ProviderResponse {
            plan: vec!["return the governed response".to_string()],
            tool_calls: Vec::new(),
            final_message: Some("harness completed".to_string()),
            usage: None,
        })
    }
}

async fn harness_test_session() -> (AppState, Session) {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("list agents")
        .into_iter()
        .next()
        .expect("seeded agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "provider harness test".to_string(),
            message: None,
        })
        .await
        .expect("create session");
    (state, session)
}

async fn postgres_harness_test_session() -> (AppState, Session) {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .expect("connect test postgres");
    run_migrations(&pool).await.expect("run migrations");
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(&pool, state.tenant_id)
        .await
        .expect("seed tenant");
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool, state.tenant_id);
    state.seed_demo_agent().await.expect("seed demo agent");
    let agent = state
        .list_agents()
        .await
        .expect("list agents")
        .into_iter()
        .next()
        .expect("seeded agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "postgres provider harness test".to_string(),
            message: None,
        })
        .await
        .expect("create session");
    (state, session)
}

pub(super) fn waiting_approval_tool_call(session_id: Uuid) -> ToolCall {
    ToolCall {
        id: Uuid::new_v4(),
        session_id,
        event_id: None,
        tool_name: "file.write".to_string(),
        args: json!({}),
        task_grant_id: None,
        normalized_args_hash: None,
        target_binding: empty_json_object(),
        status: "waiting_approval".to_string(),
        risk_level: "medium".to_string(),
        policy_decision: json!({"decision": "requires_approval"}),
        result: None,
        error: None,
        started_at: None,
        completed_at: None,
        created_at: Utc::now(),
    }
}

fn harness_task_grant(session_id: Uuid, agent_id: Uuid) -> TaskGrant {
    let now = Utc::now();
    TaskGrant {
        id: Uuid::new_v4(),
        workflow_run_id: Uuid::new_v4(),
        workflow_step_run_id: None,
        session_id: Some(session_id),
        parent_grant_id: None,
        source_event_id: None,
        source_handoff_id: None,
        issuer_subject: "test".to_string(),
        grantee_agent_id: Some(agent_id),
        grantee_session_id: Some(session_id),
        agent_class: None,
        objective: "test atomic invocation".to_string(),
        risk_level: "low".to_string(),
        status: "active".to_string(),
        expires_at: None,
        max_turns: None,
        max_tool_calls: Some(1),
        max_runtime_seconds: None,
        max_cost_usd_micros: None,
        turns_used: 0,
        tool_calls_used: 0,
        cost_usd_micros_used: 0,
        semantic_scopes: empty_json_object(),
        memory_scope: empty_json_object(),
        tool_scope: json!({"read": ["file.read"]}),
        connector_scope: empty_json_object(),
        approval_policy: empty_json_object(),
        external_effects: empty_json_object(),
        context_packet_id: None,
        policy_revision_id: None,
        immutable_args_hash: None,
        audit_trace_id: None,
        created_at: now,
        updated_at: now,
    }
}

pub(super) async fn persisted_harness_task_grant(state: &AppState, session: &Session) -> TaskGrant {
    let now = Utc::now();
    let definition = state
        .create_workflow_definition(WorkflowDefinition {
            id: Uuid::new_v4(),
            pack_installation_id: None,
            pack_id: None,
            pack_version: None,
            name: "Provider harness TaskGrant".to_string(),
            entrypoint: format!("provider-harness-{}", Uuid::new_v4()),
            trigger_type: "manual".to_string(),
            default_agent_id: session.agent_id,
            default_environment_id: None,
            input_schema_ref: None,
            output_schema_ref: None,
            step_graph: json!({}),
            handoff_rules: json!({}),
            execution_strategy: "managed_graph".to_string(),
            runtime_adapter: None,
            runtime_mode: None,
            runtime_capability_contract: json!({}),
            event_ingestion_policy: default_event_ingestion_policy(),
            approval_policy_ref: None,
            eval_gate_refs: Vec::new(),
            release_state: "released".to_string(),
            created_at: now,
            updated_at: now,
            archived_at: None,
        })
        .await
        .expect("create provider harness workflow definition");
    let run = state
        .create_workflow_run(WorkflowRun {
            id: Uuid::new_v4(),
            workflow_definition_id: Some(definition.id),
            pack_installation_id: None,
            source_event_id: None,
            source_work_item_id: None,
            source_schedule_id: None,
            status: "running".to_string(),
            primary_session_id: session.id,
            root_task_grant_id: None,
            input_payload: json!({}),
            input_digest: format!("provider-harness-{}", Uuid::new_v4()),
            execution_strategy: "managed_graph".to_string(),
            runtime_adapter: None,
            runtime_mode: None,
            delegation_status: None,
            external_run_ref: None,
            runtime_event_cursor: None,
            runtime_envelope: json!({}),
            started_at: Some(now),
            completed_at: None,
            audit_trace_id: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("create provider harness workflow run");
    let mut grant = harness_task_grant(session.id, session.agent_id);
    grant.workflow_run_id = run.id;
    let step_id = Uuid::new_v4();
    grant.workflow_step_run_id = Some(step_id);
    grant.tool_scope = json!({"write": ["file.write"]});
    let step = WorkflowStepRun {
        id: step_id,
        workflow_run_id: run.id,
        step_key: format!("provider-harness-{}", Uuid::new_v4()),
        step_type: "agent".to_string(),
        agent_id: Some(session.agent_id),
        agent_version_id: None,
        session_id: Some(session.id),
        thread_id: None,
        handoff_id: None,
        task_grant_id: Some(grant.id),
        environment_id: None,
        status: "running".to_string(),
        input_payload: empty_json_object(),
        output_payload: empty_json_object(),
        artifact_ids: Vec::new(),
        approval_ids: Vec::new(),
        tool_call_ids: Vec::new(),
        claimed_by_worker: None,
        claim_owner_version: 0,
        lease_expires_at: None,
        context_packet_id: None,
        external_run_ref: None,
        runtime_event_cursor: None,
        resume_after_event_seq: None,
        active_attempt_id: None,
        started_at: Some(now),
        completed_at: None,
        scheduled_at: None,
        created_at: now,
        updated_at: now,
    };
    state
        .create_workflow_step_run_with_task_grant(step, grant)
        .await
        .expect("create provider harness step and TaskGrant")
        .1
}

async fn set_harness_workflow_run_status(state: &AppState, grant: &TaskGrant, status: &str) {
    match &state.store {
        StoreBackend::Memory(store) => {
            let mut store = store.write().await;
            let run = store
                .workflow_runs
                .get_mut(&grant.workflow_run_id)
                .expect("provider harness workflow run");
            run.status = status.to_string();
            run.updated_at = Utc::now();
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query(
                "UPDATE workflow_runs SET status = $1, updated_at = now() WHERE tenant_id = $2 AND id = $3",
            )
            .bind(status)
            .bind(state.tenant_id)
            .bind(grant.workflow_run_id)
            .execute(pool)
            .await
            .expect("update provider harness workflow run status");
        }
    }
}

pub(super) async fn set_harness_workflow_step_status(
    state: &AppState,
    grant: &TaskGrant,
    status: &str,
) {
    let step_id = grant
        .workflow_step_run_id
        .expect("provider harness workflow step");
    match &state.store {
        StoreBackend::Memory(store) => {
            let mut store = store.write().await;
            let step = store
                .workflow_step_runs
                .get_mut(&step_id)
                .expect("provider harness workflow step");
            step.status = status.to_string();
            step.updated_at = Utc::now();
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query(
                "UPDATE workflow_step_runs SET status = $1, updated_at = now() WHERE tenant_id = $2 AND id = $3",
            )
            .bind(status)
            .bind(state.tenant_id)
            .bind(step_id)
            .execute(pool)
            .await
            .expect("update provider harness workflow step status");
        }
    }
}

fn pending_tool_approval(tool_call: &ToolCall, expires_at: Option<DateTime<Utc>>) -> Approval {
    Approval {
        id: Uuid::new_v4(),
        session_id: tool_call.session_id,
        tool_call_id: Some(tool_call.id),
        action: tool_call.tool_name.clone(),
        risk_level: tool_call.risk_level.clone(),
        reason: "test pending approval".to_string(),
        evidence: empty_json_object(),
        decision_payload: empty_json_object(),
        status: "pending".to_string(),
        expires_at,
        created_at: Utc::now(),
        decided_at: None,
    }
}

async fn record_legacy_expiry_evidence(state: &AppState, approval: &Approval) {
    let expired = state
        .decide_approval(approval.id, "expired")
        .await
        .expect("simulate legacy approval expiry");
    state
        .append_event(
            "system",
            Some(expired.id),
            expired.session_id,
            "approval.expired",
            json!({
                "approval_id": expired.id,
                "decision": "expired",
                "expires_at": expired.expires_at,
            }),
        )
        .await
        .expect("legacy approval expiry event");
    state
        .append_audit_log(new_audit_log(
            Some(expired.session_id),
            "system",
            Some(expired.id),
            "approval.expired",
            "approval",
            Some(expired.id),
            json!({
                "tool_call_id": expired.tool_call_id,
                "decision": "expired",
                "expires_at": expired.expires_at,
            }),
        ))
        .await
        .expect("legacy approval expiry audit");
}

#[tokio::test]
async fn provider_harness_records_one_authoritative_success_response() {
    let (state, session) = harness_test_session().await;
    let provider = HarnessTestProvider { fail: false };

    run_provider_harness(
        &state,
        session.id,
        &provider,
        "harness-test",
        None,
        None,
        None,
    )
    .await
    .expect("provider response");

    let events = state.list_events(session.id).await.expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == "llm.request")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == "llm.response")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == "span.model_request_start")
            .count(),
        1
    );
    let end = events
        .iter()
        .find(|event| event.event_type == "span.model_request_end")
        .expect("completed span end");
    assert_eq!(end.payload["status"], json!("completed"));
    assert!(!events.iter().any(|event| event.event_type == "llm.error"));
    assert!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .expect("audit logs")
            .iter()
            .all(|audit| audit.action != "provider.request_failed")
    );
}

#[tokio::test]
async fn provider_harness_failure_is_audited_and_cannot_execute_tools() {
    let (state, session) = harness_test_session().await;
    let provider = HarnessTestProvider { fail: true };

    let error = run_provider_harness(
        &state,
        session.id,
        &provider,
        "harness-test",
        None,
        None,
        None,
    )
    .await
    .expect_err("provider failure");
    assert_eq!(error.message, "provider harness test failure");

    let events = state.list_events(session.id).await.expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == "llm.request")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == "llm.error")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == "llm.response")
            .count(),
        0
    );
    let end = events
        .iter()
        .find(|event| event.event_type == "span.model_request_end")
        .expect("failed span end");
    assert_eq!(end.payload["status"], json!("failed"));
    let audits = state
        .list_audit_logs(Some(session.id))
        .await
        .expect("audit logs");
    assert_eq!(
        audits
            .iter()
            .filter(|audit| audit.action == "provider.request_failed")
            .count(),
        1
    );
    assert!(
        state
            .list_tool_calls(Some(session.id))
            .await
            .expect("tool calls")
            .is_empty()
    );
}

#[test]
fn provider_tool_names_require_agent_and_task_grant_for_mcp() {
    let agent_version = AgentVersion {
        id: Uuid::new_v4(),
        agent_id: Uuid::new_v4(),
        version: 1,
        provider: "mock".to_string(),
        model: "test".to_string(),
        system_prompt: String::new(),
        tools: vec![
            "file.read".to_string(),
            "mcp.call".to_string(),
            "native.connector.call".to_string(),
            "custom.unknown".to_string(),
        ],
        tool_names: Vec::new(),
        runtime_config: json!({}),
        approval_policy: json!({}),
        runtime_profile_id: None,
        runtime_profile_snapshot: json!({}),
        mcp_server_ids: Vec::new(),
        skill_ids: Vec::new(),
        workflow_pack_ids: Vec::new(),
        remote_computer_profile: json!({}),
        semantic_scopes: json!({}),
        created_at: Utc::now(),
    };
    let grant = TaskGrant {
        id: Uuid::new_v4(),
        workflow_run_id: Uuid::new_v4(),
        workflow_step_run_id: None,
        session_id: None,
        parent_grant_id: None,
        source_event_id: None,
        source_handoff_id: None,
        issuer_subject: "test".to_string(),
        grantee_agent_id: Some(agent_version.agent_id),
        grantee_session_id: None,
        agent_class: None,
        objective: "test".to_string(),
        risk_level: "low".to_string(),
        status: "active".to_string(),
        expires_at: None,
        max_turns: None,
        max_tool_calls: None,
        max_runtime_seconds: None,
        max_cost_usd_micros: None,
        turns_used: 0,
        tool_calls_used: 0,
        cost_usd_micros_used: 0,
        semantic_scopes: json!({}),
        memory_scope: json!({}),
        tool_scope: json!({"read": ["file.read", "mcp.call", "native.connector.call", "custom.unknown"]}),
        connector_scope: json!({}),
        approval_policy: json!({}),
        external_effects: json!({}),
        context_packet_id: None,
        policy_revision_id: None,
        immutable_args_hash: None,
        audit_trace_id: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };

    let with_grant = provider_tool_names_for_grant_and_agent_version(Some(&grant), &agent_version);
    assert!(with_grant.iter().any(|tool| tool == "file.read"));
    assert!(with_grant.iter().any(|tool| tool == "mcp.call"));
    assert!(
        !with_grant
            .iter()
            .any(|tool| tool == "native.connector.call")
    );
    assert!(!with_grant.iter().any(|tool| tool == "custom.unknown"));

    let without_grant = provider_tool_names_for_grant_and_agent_version(None, &agent_version);
    assert!(without_grant.iter().any(|tool| tool == "file.read"));
    assert!(without_grant.iter().any(|tool| tool == "complete_task"));
    assert!(!without_grant.iter().any(|tool| tool == "mcp.call"));
    assert!(
        !without_grant
            .iter()
            .any(|tool| tool == "native.connector.call")
    );
}

#[tokio::test]
async fn complete_task_is_explicit_validated_and_terminal() {
    assert!(
        provider_completion_request(&[ProviderToolCall {
            tool_name: "complete_task".to_string(),
            args: json!({"status": "completed", "summary": "objective satisfied"}),
        }])
        .expect("valid completion")
        .is_some()
    );
    assert!(
        provider_completion_request(&[
            ProviderToolCall {
                tool_name: "complete_task".to_string(),
                args: json!({"status": "completed", "summary": "too early"}),
            },
            ProviderToolCall {
                tool_name: "file.read".to_string(),
                args: json!({"paths": ["README.md"]}),
            },
        ])
        .is_err()
    );

    let (state, session) = harness_test_session().await;
    let completed =
        apply_provider_completion(&state, session.id, None, "completed", "objective satisfied")
            .await
            .expect("complete session");
    assert!(matches!(completed.status, SessionStatus::Terminated));
    let events = state.list_events(session.id).await.expect("events");
    assert!(
        events
            .iter()
            .any(|event| event.event_type == "session.goal.completed")
    );
    assert!(events.iter().any(|event| {
        event.event_type == "tool.result" && event.payload["tool"] == "complete_task"
    }));
    assert!(
        events
            .iter()
            .any(|event| event.event_type == "session.status_terminated")
    );
    let tool_calls = state
        .list_tool_calls(Some(session.id))
        .await
        .expect("tool calls");
    let completion_call = tool_calls
        .iter()
        .find(|call| call.tool_name == "complete_task")
        .expect("durable completion tool call");
    assert_eq!(completion_call.status, "completed");
    assert_eq!(
        completion_call.result.as_ref(),
        Some(&json!({
            "status": "completed",
            "summary": "objective satisfied",
        }))
    );
    assert!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .expect("audit logs")
            .iter()
            .any(|audit| audit.action == "session.goal.completed")
    );

    let event_count = events.len();
    let error = execute_tool_invocation(
        &state,
        "file.read",
        ExecuteTool {
            session_id: session.id,
            task_grant_id: None,
            args: json!({"paths": ["README.md"]}),
        },
        ToolInvocationOrigin::ManualRoute,
    )
    .await
    .expect_err("terminal session must reject new tools");
    assert!(error.message.contains("terminal session"));
    assert_eq!(
        state.list_events(session.id).await.expect("events").len(),
        event_count
    );
}

#[tokio::test]
async fn complete_task_defers_while_durable_actions_are_unresolved() {
    let (state, session) = harness_test_session().await;
    let tool_call = waiting_approval_tool_call(session.id);
    let tool_call = state
        .insert_tool_call(tool_call)
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(&tool_call, None))
        .await
        .expect("pending approval");

    let deferred = apply_provider_completion(&state, session.id, None, "completed", "too early")
        .await
        .expect("pending approval must defer completion without failing the session");
    assert!(matches!(deferred.status, SessionStatus::RequiresAction));

    state
        .decide_approval(approval.id, "rejected")
        .await
        .expect("resolve approval only");
    let deferred =
        apply_provider_completion(&state, session.id, None, "completed", "still too early")
            .await
            .expect("waiting tool call must independently defer completion");
    assert!(matches!(deferred.status, SessionStatus::RequiresAction));
    assert!(!matches!(
        state.get_session(session.id).await.expect("session").status,
        SessionStatus::Terminated
    ));
    assert!(
        state
            .list_tool_calls(Some(session.id))
            .await
            .expect("tool calls")
            .iter()
            .all(|call| call.tool_name != "complete_task")
    );
    assert!(
        state
            .list_events(session.id)
            .await
            .expect("events")
            .iter()
            .all(|event| event.payload["tool"] != "complete_task")
    );
}

#[tokio::test]
async fn a_declined_approval_is_not_a_successful_tool_result_on_resume() {
    let (state, session) = harness_test_session().await;
    let mut decisions = Vec::new();
    for decision in ["rejected", "expired"] {
        let call = state
            .insert_tool_call(waiting_approval_tool_call(session.id))
            .await
            .unwrap();
        let approval = state
            .insert_approval(pending_tool_approval(&call, None))
            .await
            .unwrap();
        state
            .decline_approval_and_tool_call(approval.id, decision, "system")
            .await
            .unwrap();
        decisions.push((call.id, decision, approval.reason));
    }
    let delta = collect_inbound_delta_events(&state, session.id, 0, None)
        .await
        .unwrap();
    let results: Vec<_> = delta
        .iter()
        .filter_map(|event| match event {
            InboundRuntimeEvent::ToolResult {
                tool_call_id,
                succeeded,
                content,
                ..
            } => Some((*tool_call_id, *succeeded, content)),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), decisions.len());
    for ((id, success, receipt), (expected_id, decision, reason)) in
        results.into_iter().zip(decisions)
    {
        assert_eq!(id, expected_id);
        assert_eq!(receipt["approval"], decision);
        assert_eq!(receipt["reason"], reason);
        assert!(!success, "{decision}");
    }
}

#[tokio::test]
async fn workflow_resume_prefers_the_top_level_status_and_preserves_success() {
    let (state, session) = harness_test_session().await;
    for payload in [
        json!({"status":"failed","content":{"status":"called"}}),
        json!({"status":"completed","content":{"status":"denied"}}),
        json!({"content":{"status":"called"}}),
        json!({"content":{"result":"ok"}}),
    ] {
        state
            .append_event(
                "tool",
                Some(Uuid::new_v4()),
                session.id,
                "tool.result",
                payload,
            )
            .await
            .unwrap();
    }
    let results = collect_inbound_delta_events(&state, session.id, 0, None)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|event| match event {
            InboundRuntimeEvent::ToolResult { succeeded, .. } => Some(succeeded),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(results, [false, true, true, true]);
}

#[tokio::test]
async fn expired_approval_resolves_waiting_tool_before_completion() {
    let (state, session) = harness_test_session().await;
    let tool_call = state
        .insert_tool_call(waiting_approval_tool_call(session.id))
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(
            &tool_call,
            Some(Utc::now() - ChronoDuration::seconds(1)),
        ))
        .await
        .expect("expired pending approval");

    expire_approval_record(&state, approval.id)
        .await
        .expect("expire approval");
    assert_eq!(
        state
            .get_tool_call(tool_call.id)
            .await
            .expect("resolved tool call")
            .status,
        "denied"
    );
    assert_eq!(
        build_harness_context(&state, session.id, None, None)
            .await
            .expect("expired approval context")
            .rejected_tool_result_count,
        1
    );
    let completed = apply_provider_completion(
        &state,
        session.id,
        None,
        "completed",
        "expired work resolved",
    )
    .await
    .expect("resolved expiration must not wedge completion");
    assert!(matches!(completed.status, SessionStatus::Terminated));
}

#[tokio::test]
async fn due_run_repairs_legacy_expiry_without_duplicate_evidence() {
    let (state, session) = harness_test_session().await;
    let tool_call = state
        .insert_tool_call(waiting_approval_tool_call(session.id))
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(
            &tool_call,
            Some(Utc::now() - ChronoDuration::seconds(1)),
        ))
        .await
        .expect("expired pending approval");
    record_legacy_expiry_evidence(&state, &approval).await;
    assert_eq!(
        state
            .get_tool_call(tool_call.id)
            .await
            .expect("waiting tool call")
            .status,
        "waiting_approval"
    );

    let first_run = execute_due_approval_escalations(&state)
        .await
        .expect("scheduled legacy expiry repair");
    assert_eq!(first_run.expired_count, 1);
    let second_run = execute_due_approval_escalations(&state)
        .await
        .expect("idempotent scheduled expiry repair");
    assert_eq!(second_run.expired_count, 0);
    assert_eq!(
        state
            .get_tool_call(tool_call.id)
            .await
            .expect("resolved tool call")
            .status,
        "denied"
    );
    let events = state.list_events(session.id).await.expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == "approval.expired")
            .count(),
        1
    );
    assert_eq!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .expect("audits")
            .iter()
            .filter(|audit| audit.action == "approval.expired")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.event_type == "tool.result" && event.actor_id == Some(tool_call.id)
            })
            .count(),
        1
    );
}

#[tokio::test]
async fn completion_and_tool_invocation_start_are_session_atomic() {
    let (state, session) = harness_test_session().await;
    let agent_version = state
        .agent_version_for_session(session.id)
        .await
        .expect("agent version");
    let grant = persisted_harness_task_grant(&state, &session).await;
    let mut running_call = waiting_approval_tool_call(session.id);
    running_call.event_id = Some(Uuid::new_v4());
    running_call.tool_name = "file.read".to_string();
    running_call.task_grant_id = Some(grant.id);
    running_call.status = "running".to_string();
    running_call.policy_decision = json!({"decision": "allowed"});
    running_call.started_at = Some(Utc::now());
    let tool_call_id = running_call.id;
    let call_event_id = running_call.event_id.expect("call event id");
    let completion_state = state.clone();
    let insertion_state = state.clone();
    let (completion, insertion) = tokio::join!(
        apply_provider_completion(
            &completion_state,
            session.id,
            None,
            "completed",
            "atomic completion"
        ),
        insertion_state.commit_tool_invocation_start(
            running_call,
            agent_version.id,
            agent_version.version,
        ),
    );

    let completion = completion.expect("completion must terminate or defer");
    let reserved = state
        .get_task_grant(grant.id)
        .await
        .expect("task grant after race");
    let events = state.list_events(session.id).await.expect("events");
    if insertion.is_ok() {
        assert!(matches!(completion.status, SessionStatus::RequiresAction));
        assert_eq!(reserved.tool_calls_used, 1);
        assert!(
            events
                .iter()
                .any(|event| { event.event_type == "tool.call" && event.id == call_event_id })
        );
        assert!(events.iter().any(|event| {
            event.event_type == "task_grant.checked" && event.actor_id == Some(grant.id)
        }));
    } else {
        assert!(matches!(completion.status, SessionStatus::Terminated));
        assert_eq!(reserved.tool_calls_used, 0);
        assert!(events.iter().all(|event| {
            event.id != call_event_id
                && !(event.event_type == "task_grant.checked" && event.actor_id == Some(grant.id))
        }));
        assert!(state.get_tool_call(tool_call_id).await.is_err());
    }
    let session = state.get_session(session.id).await.expect("session");
    let unresolved = state
        .list_tool_calls(Some(session.id))
        .await
        .expect("tool calls")
        .iter()
        .any(|call| matches!(call.status.as_str(), "running" | "waiting_approval"));
    assert!(!matches!(session.status, SessionStatus::Terminated) || !unresolved);
}

async fn assert_terminal_workflow_blocks_tool_invocation_start(
    state: &AppState,
    session: &Session,
) {
    let agent_version = state
        .agent_version_for_session(session.id)
        .await
        .expect("agent version");
    let grant = persisted_harness_task_grant(state, session).await;
    let candidate = || {
        let mut tool_call = waiting_approval_tool_call(session.id);
        tool_call.event_id = Some(Uuid::new_v4());
        tool_call.task_grant_id = Some(grant.id);
        tool_call.status = "running".to_string();
        tool_call.policy_decision = json!({"decision": "allowed"});
        tool_call.started_at = Some(Utc::now());
        tool_call
    };

    set_harness_workflow_run_status(state, &grant, "canceled").await;
    let run_denied = candidate();
    let error = state
        .commit_tool_invocation_start(run_denied.clone(), agent_version.id, agent_version.version)
        .await
        .expect_err("terminal workflow run must block tool invocation commit");
    assert!(error.message.contains("workflow run is not active"));
    set_harness_workflow_run_status(state, &grant, "running").await;

    set_harness_workflow_step_status(state, &grant, "canceled").await;
    let step_denied = candidate();
    let error = state
        .commit_tool_invocation_start(step_denied.clone(), agent_version.id, agent_version.version)
        .await
        .expect_err("terminal workflow step must block tool invocation commit");
    assert!(error.message.contains("workflow step run is terminal"));
    set_harness_workflow_step_status(state, &grant, "running").await;

    assert_eq!(
        state
            .get_task_grant(grant.id)
            .await
            .expect("TaskGrant after denied invocation commits")
            .tool_calls_used,
        0
    );
    assert!(state.get_tool_call(run_denied.id).await.is_err());
    assert!(state.get_tool_call(step_denied.id).await.is_err());
    let events = state.list_events(session.id).await.expect("session events");
    assert!(events.iter().all(|event| {
        event.id != run_denied.event_id.expect("run denial event id")
            && event.id != step_denied.event_id.expect("step denial event id")
    }));
}

#[tokio::test]
async fn terminal_workflow_blocks_tool_invocation_start_in_memory() {
    let (state, session) = harness_test_session().await;
    assert_terminal_workflow_blocks_tool_invocation_start(&state, &session).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn terminal_workflow_blocks_tool_invocation_start_in_postgres() {
    let (state, session) = postgres_harness_test_session().await;
    assert_terminal_workflow_blocks_tool_invocation_start(&state, &session).await;
}

#[tokio::test]
async fn deferred_context_refresh_survives_consumed_user_message() {
    let (state, session) = harness_test_session().await;
    let grant = persisted_harness_task_grant(&state, &session).await;
    state
        .update_workflow_run_root_task_grant(grant.workflow_run_id, grant.id)
        .await
        .expect("bind root TaskGrant");
    let original = generate_and_persist_context_packet(&state, session.id)
        .await
        .expect("original context packet");
    state
        .update_task_grant_context_packet(grant.id, original.id)
        .await
        .expect("bind original context packet");
    let message = state
        .append_event(
            "user",
            None,
            session.id,
            "user.message",
            json!({"message": "refresh after current work resolves"}),
        )
        .await
        .expect("user message");

    let blocked = build_harness_context(&state, session.id, Some(message.seq), Some(message.seq))
        .await
        .expect("blocked context refresh");
    assert_eq!(blocked.context_packet_id, Some(original.id));
    assert!(
        state
            .list_events(session.id)
            .await
            .expect("events")
            .iter()
            .any(|event| {
                event.event_type == CONTEXT_PACKET_REFRESH_DEFERRED_EVENT
                    && event.payload["blockers"] == json!(["workflow_step_running"])
            })
    );

    set_harness_workflow_step_status(&state, &grant, "queued").await;
    let refreshed = build_harness_context(&state, session.id, None, None)
        .await
        .expect("deferred context refresh");
    let refreshed_id = refreshed.context_packet_id.expect("refreshed packet id");
    assert_ne!(refreshed_id, original.id);
    let reused = build_harness_context(&state, session.id, None, None)
        .await
        .expect("reuse completed refresh");
    assert_eq!(reused.context_packet_id, Some(refreshed_id));

    let events = state.list_events(session.id).await.expect("refresh events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == CONTEXT_PACKET_REFRESH_DEFERRED_EVENT)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type == CONTEXT_PACKET_REFRESH_COMPLETED_EVENT)
            .count(),
        1
    );
    assert!(events.iter().any(|event| {
        event.event_type == CONTEXT_PACKET_REFRESH_COMPLETED_EVENT
            && event.payload["context_packet_id"] == json!(refreshed_id)
    }));
}

async fn assert_tool_result_publishes_after_terminal_status(state: &AppState, session: &Session) {
    let mut running_call = waiting_approval_tool_call(session.id);
    running_call.status = "running".to_string();
    running_call.started_at = Some(Utc::now());
    let tool_call = state
        .insert_tool_call(running_call)
        .await
        .expect("running tool call");
    let mut changes = crate::store_events::subscribe_session_events(state)
        .await
        .expect("subscribe to tool result");
    let tool_call_id = tool_call.id;
    let commit_state = state.clone();
    let commit = tokio::spawn(async move {
        commit_state
            .commit_tool_invocation_result(
                tool_call_id,
                "completed",
                json!({"status": "ok"}),
                "manual",
            )
            .await
    });

    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            changes.wait_for_session_change(session.id),
        )
        .await
        .expect("tool result notification")
        .expect("tool result change")
    );
    assert_eq!(
        state
            .get_tool_call(tool_call_id)
            .await
            .expect("tool call visible with result")
            .status,
        "completed"
    );
    commit
        .await
        .expect("tool result commit task")
        .expect("tool result commit");
}

async fn assert_decline_publishes_after_resolved_state(state: &AppState, session: &Session) {
    let tool_call = state
        .insert_tool_call(waiting_approval_tool_call(session.id))
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(&tool_call, None))
        .await
        .expect("pending approval");
    let mut changes = crate::store_events::subscribe_session_events(state)
        .await
        .expect("subscribe to approval decline");
    let approval_id = approval.id;
    let commit_state = state.clone();
    let commit = tokio::spawn(async move {
        commit_state
            .decline_approval_and_tool_call(approval_id, "rejected", "user")
            .await
    });

    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            changes.wait_for_session_change(session.id),
        )
        .await
        .expect("approval decline notification")
        .expect("approval decline change")
    );
    assert_eq!(
        state
            .get_approval(approval_id)
            .await
            .expect("declined approval visible with evidence")
            .status,
        "rejected"
    );
    assert_eq!(
        state
            .get_tool_call(tool_call.id)
            .await
            .expect("denied tool visible with evidence")
            .status,
        "denied"
    );
    commit
        .await
        .expect("approval decline commit task")
        .expect("approval decline commit");
}

async fn assert_concurrent_approval_decision_has_one_winner(state: &AppState, session: &Session) {
    let tool_call = state
        .insert_tool_call(waiting_approval_tool_call(session.id))
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(&tool_call, None))
        .await
        .expect("pending approval");
    let approve_state = state.clone();
    let reject_state = state.clone();
    let (approved, rejected) = tokio::join!(
        approve_state.decide_approval(approval.id, "approved"),
        reject_state.decline_approval_and_tool_call(approval.id, "rejected", "user"),
    );

    assert_ne!(approved.is_ok(), rejected.is_ok());
    let final_approval = state
        .get_approval(approval.id)
        .await
        .expect("final approval");
    let final_tool_call = state
        .get_tool_call(tool_call.id)
        .await
        .expect("final tool call");
    let has_rejection_evidence = state
        .list_events(session.id)
        .await
        .expect("decision events")
        .iter()
        .any(|event| {
            event.event_type == "approval.rejected" && event.actor_id == Some(approval.id)
        });
    if approved.is_ok() {
        assert_eq!(final_approval.status, "approved");
        assert_eq!(final_tool_call.status, "waiting_approval");
        assert!(!has_rejection_evidence);
    } else {
        assert_eq!(final_approval.status, "rejected");
        assert_eq!(final_tool_call.status, "denied");
        assert!(has_rejection_evidence);
    }
}

async fn assert_approval_modification_is_atomic_with_decision(state: &AppState, session: &Session) {
    let mut tool_call = waiting_approval_tool_call(session.id);
    tool_call.tool_name = "file.write".to_string();
    tool_call.args = json!({"path": "before.md", "content": "before"});
    let tool_call = state
        .insert_tool_call(tool_call)
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(&tool_call, None))
        .await
        .expect("pending approval");
    let modified_args = json!({"path": "after.md", "content": "after"});
    let modify_state = state.clone();
    let approve_state = state.clone();
    let (modified, approved) = tokio::join!(
        modify_state.modify_approval(
            approval.id,
            modified_args.clone(),
            Some("authorized edit".to_string()),
        ),
        approve_state.decide_approval(approval.id, "approved"),
    );

    assert!(approved.is_ok());
    let final_approval = state
        .get_approval(approval.id)
        .await
        .expect("final approval");
    let final_tool_call = state
        .get_tool_call(tool_call.id)
        .await
        .expect("final tool call");
    assert_eq!(final_approval.status, "approved");
    if modified.is_ok() {
        assert_eq!(final_tool_call.args, modified_args);
        assert_eq!(
            final_approval.decision_payload["modified_args"],
            final_tool_call.args
        );
    } else {
        assert_eq!(final_tool_call.args, tool_call.args);
        assert_eq!(final_approval.decision_payload, empty_json_object());
    }
}

async fn assert_expiry_losing_a_decision_race_is_a_noop(state: &AppState, session: &Session) {
    let tool_call = state
        .insert_tool_call(waiting_approval_tool_call(session.id))
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(&tool_call, None))
        .await
        .expect("pending approval");
    state
        .decide_approval(approval.id, "approved")
        .await
        .expect("approve before stale expiry attempt");

    let (unchanged, unchanged_tool, events) = state
        .decline_approval_and_tool_call(approval.id, "expired", "system")
        .await
        .expect("stale expiry must not abort a batch");
    assert_eq!(unchanged.status, "approved");
    assert!(unchanged_tool.is_none());
    assert!(events.is_empty());
    assert_eq!(
        state
            .get_tool_call(tool_call.id)
            .await
            .expect("unchanged approved tool")
            .status,
        "waiting_approval"
    );
}

#[tokio::test]
async fn atomic_runtime_transitions_publish_only_after_commit() {
    let (state, session) = harness_test_session().await;
    assert_tool_result_publishes_after_terminal_status(&state, &session).await;
    assert_decline_publishes_after_resolved_state(&state, &session).await;
    assert_concurrent_approval_decision_has_one_winner(&state, &session).await;
    assert_approval_modification_is_atomic_with_decision(&state, &session).await;
    assert_expiry_losing_a_decision_race_is_a_noop(&state, &session).await;
}

#[tokio::test]
async fn idempotent_decline_replay_does_not_publish_again() {
    let (state, session) = harness_test_session().await;
    let tool_call = state
        .insert_tool_call(waiting_approval_tool_call(session.id))
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(&tool_call, None))
        .await
        .expect("pending approval");
    state
        .decline_approval_and_tool_call(approval.id, "rejected", "user")
        .await
        .expect("initial approval decline");

    let mut changes = crate::store_events::subscribe_session_events(&state)
        .await
        .expect("subscribe after initial decline");
    state
        .decline_approval_and_tool_call(approval.id, "rejected", "user")
        .await
        .expect("idempotent approval decline replay");

    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(50),
            changes.wait_for_session_change(session.id),
        )
        .await
        .is_err(),
        "idempotent replay must not publish duplicate session changes"
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_completion_and_tool_invocation_start_are_session_atomic() {
    let (state, session) = postgres_harness_test_session().await;
    let agent_version = state
        .agent_version_for_session(session.id)
        .await
        .expect("agent version");
    let mut running_call = waiting_approval_tool_call(session.id);
    running_call.event_id = Some(Uuid::new_v4());
    running_call.tool_name = "file.read".to_string();
    running_call.status = "running".to_string();
    running_call.policy_decision = json!({"decision": "allowed"});
    running_call.started_at = Some(Utc::now());
    let completion_state = state.clone();
    let insertion_state = state.clone();
    let (completion, insertion) = tokio::join!(
        apply_provider_completion(
            &completion_state,
            session.id,
            None,
            "completed",
            "atomic postgres completion"
        ),
        insertion_state.commit_tool_invocation_start(
            running_call,
            agent_version.id,
            agent_version.version,
        ),
    );

    let completion = completion.expect("completion must terminate or defer");
    if insertion.is_ok() {
        assert!(matches!(completion.status, SessionStatus::RequiresAction));
    } else {
        assert!(matches!(completion.status, SessionStatus::Terminated));
    }
    if let Ok((inserted, _)) = insertion {
        state
            .update_tool_call_status(inserted.id, "denied", Some(json!({"resolved": true})), None)
            .await
            .expect("resolve inserted tool call");
        apply_provider_completion(
            &state,
            session.id,
            None,
            "completed",
            "completed after resolving race",
        )
        .await
        .expect("complete after resolving inserted tool");
    }
    let session = state.get_session(session.id).await.expect("session");
    let unresolved = state
        .list_tool_calls(Some(session.id))
        .await
        .expect("tool calls")
        .iter()
        .any(|call| matches!(call.status.as_str(), "running" | "waiting_approval"));
    assert!(!matches!(session.status, SessionStatus::Terminated) || !unresolved);
    assert!(matches!(session.status, SessionStatus::Terminated));
    assert!(
        state
            .list_events(session.id)
            .await
            .expect("events")
            .iter()
            .any(|event| event.event_type == "session.status_terminated")
    );
    assert!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .expect("audit logs")
            .iter()
            .any(|audit| audit.action == "session.goal.completed")
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_runtime_transitions_publish_only_after_commit() {
    let (state, session) = postgres_harness_test_session().await;
    assert_tool_result_publishes_after_terminal_status(&state, &session).await;
    assert_decline_publishes_after_resolved_state(&state, &session).await;
    assert_concurrent_approval_decision_has_one_winner(&state, &session).await;
    assert_approval_modification_is_atomic_with_decision(&state, &session).await;
    assert_expiry_losing_a_decision_race_is_a_noop(&state, &session).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_due_run_repairs_legacy_expiry_without_duplicate_evidence() {
    let (state, session) = postgres_harness_test_session().await;
    let tool_call = state
        .insert_tool_call(waiting_approval_tool_call(session.id))
        .await
        .expect("waiting tool call");
    let approval = state
        .insert_approval(pending_tool_approval(
            &tool_call,
            Some(Utc::now() - ChronoDuration::seconds(1)),
        ))
        .await
        .expect("expired pending approval");
    record_legacy_expiry_evidence(&state, &approval).await;

    let first_run = execute_due_approval_escalations(&state)
        .await
        .expect("scheduled legacy expiry repair");
    assert_eq!(first_run.expired_count, 1);
    let second_run = execute_due_approval_escalations(&state)
        .await
        .expect("idempotent scheduled expiry repair");
    assert_eq!(second_run.expired_count, 0);
    assert_eq!(
        state
            .get_tool_call(tool_call.id)
            .await
            .expect("resolved tool call")
            .status,
        "denied"
    );
    assert_eq!(
        state
            .list_events(session.id)
            .await
            .expect("events")
            .iter()
            .filter(|event| event.event_type == "approval.expired")
            .count(),
        1
    );
    assert_eq!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .expect("audits")
            .iter()
            .filter(|audit| audit.action == "approval.expired")
            .count(),
        1
    );
}

#[tokio::test]
async fn workflow_turn_end_does_not_complete_an_unfinished_task() {
    let (state, session) = harness_test_session().await;
    let grant = persisted_harness_task_grant(&state, &session).await;
    let run = state
        .update_workflow_run_root_task_grant(grant.workflow_run_id, grant.id)
        .await
        .unwrap();
    let mut step = state
        .get_workflow_step_run(grant.workflow_step_run_id.unwrap())
        .await
        .unwrap();
    step.claimed_by_worker = Some("worker-turn-test".to_string());
    step.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    let step = state.update_workflow_step_run(step).await.unwrap();
    let job = state
        .enqueue_session_loop_job(session.id, None, "test turn")
        .await
        .unwrap();
    let running = state
        .start_session_loop_job(job.id, "worker-turn-test")
        .await
        .unwrap();
    let completed = state
        .complete_session_loop_job(running.id, "worker-turn-test", running.attempt_count)
        .await
        .unwrap();
    let refs = collect_session_runtime_refs(&state, session.id)
        .await
        .unwrap();
    let updated = update_workflow_step_after_worker_session(
        &state,
        &run,
        &step,
        &session,
        &completed,
        "worker-turn-test",
        refs,
        None,
        false,
    )
    .await
    .unwrap();
    assert_ne!(
        updated.status, "completed",
        "finishing one idle turn must not close the business task"
    );
    assert!(updated.completed_at.is_none());
    assert_eq!(
        state.get_task_grant(grant.id).await.unwrap().status,
        "active"
    );
}

#[tokio::test]
async fn long_history_context_retains_goal_and_current_result() {
    let (state, session) = harness_test_session().await;
    let user = state
        .append_event(
            "user",
            None,
            session.id,
            "user.message",
            json!({"message": "Check the order status"}),
        )
        .await
        .unwrap();
    state
        .append_event(
            "user",
            None,
            session.id,
            "session.goal.created",
            json!({"objective": "Check the order status"}),
        )
        .await
        .unwrap();
    for _ in 0..2000 {
        state
            .append_event(
                "agent",
                None,
                session.id,
                "llm.request",
                json!({"context": "x".repeat(4096)}),
            )
            .await
            .unwrap();
    }
    let result = state
        .append_event(
            "user",
            None,
            session.id,
            "user.custom_tool_result",
            json!({"order_status": "shipped"}),
        )
        .await
        .unwrap();
    let start = std::time::Instant::now();
    let mut has_goal = false;
    for _ in 0..10 {
        let context = build_harness_context(&state, session.id, Some(result.seq), Some(result.seq))
            .await
            .unwrap();
        assert_eq!(
            context.last_user_message.as_deref(),
            Some("Check the order status")
        );
        assert_eq!(context.event_count, 2003);
        assert_eq!(context.pending_event_count, 1);
        assert_eq!(context.recent_custom_tool_results.len(), 1);
        has_goal = context.latest_goal_event.is_some();
    }
    eprintln!(
        "long-history context, 2000 diagnostic payloads, 10 reads: {:?}; initial event {}",
        start.elapsed(),
        user.seq
    );
    assert!(has_goal, "tool-result-only turns must retain the task goal");
}
async fn assert_context_reads_are_session_scoped(state: &AppState, session: &Session) {
    let other = state
        .create_session(CreateSession {
            agent_id: session.agent_id,
            environment_id: None,
            title: "unrelated session".into(),
            message: None,
        })
        .await
        .unwrap();
    let mut job_ids = Vec::new();
    for target in [session, &other] {
        let call = state
            .insert_tool_call(waiting_approval_tool_call(target.id))
            .await
            .unwrap();
        let approval = state
            .insert_approval(pending_tool_approval(&call, None))
            .await
            .unwrap();
        let job = state
            .execution_queue
            .enqueue(ExecutionJobRequest {
                session_id: target.id,
                environment_id: None,
                approval_id: approval.id,
                tool_call_id: call.id,
                tool_name: call.tool_name.clone(),
                max_attempts: None,
            })
            .await
            .unwrap();
        job_ids.push(job.id);
    }
    let relevant = state
        .execution_queue
        .list_for_session(session.id)
        .await
        .unwrap();
    assert_eq!(relevant.len(), 1);
    assert_eq!(relevant[0].id, job_ids[0]);
    let user = state
        .append_event(
            "user",
            None,
            session.id,
            "user.message",
            json!({"message":"original task"}),
        )
        .await
        .unwrap();
    state
        .append_event(
            "user",
            None,
            session.id,
            "session.goal.created",
            json!({"objective":"original task"}),
        )
        .await
        .unwrap();
    for _ in 0..30 {
        state
            .append_event(
                "agent",
                None,
                session.id,
                "llm.request",
                json!({"context":"diagnostic only"}),
            )
            .await
            .unwrap();
    }
    let result = state
        .append_event(
            "user",
            None,
            session.id,
            "user.custom_tool_result",
            json!({"answer":42}),
        )
        .await
        .unwrap();
    state
        .append_event(
            "user",
            None,
            other.id,
            "user.message",
            json!({"message":"must not enter the current task"}),
        )
        .await
        .unwrap();
    state
        .append_event(
            "user",
            None,
            session.id,
            "user.message",
            json!({"message":"future task change"}),
        )
        .await
        .unwrap();
    state
        .append_event(
            "user",
            None,
            session.id,
            "session.goal.updated",
            json!({"objective":"future objective"}),
        )
        .await
        .unwrap();
    let history = state
        .load_harness_events(session.id, Some(result.seq), Some(result.seq))
        .await
        .unwrap();
    assert_eq!(history.event_count, 35);
    assert_eq!(history.pending_event_count, 1);
    assert_eq!(
        history.events.len(),
        3,
        "only current input and durable task markers are read"
    );
    assert_eq!(history.events[0].id, user.id);
    let context = build_harness_context(state, session.id, Some(result.seq), Some(result.seq))
        .await
        .unwrap();
    assert_eq!(context.last_user_message.as_deref(), Some("original task"));
    assert_eq!(
        context.latest_goal_event.as_ref().unwrap()["payload"]["objective"],
        "original task"
    );

    let reconciliation_session = state
        .create_session(CreateSession {
            agent_id: session.agent_id,
            environment_id: None,
            title: "reconciliation only".into(),
            message: None,
        })
        .await
        .unwrap();
    let session = &reconciliation_session;
    let grant = persisted_harness_task_grant(state, session).await;
    state
        .update_workflow_run_root_task_grant(grant.workflow_run_id, grant.id)
        .await
        .unwrap();
    let mut primary = state
        .get_workflow_step_run(grant.workflow_step_run_id.unwrap())
        .await
        .unwrap();
    primary.claimed_by_worker = Some("primary-worker".into());
    primary.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    let primary = state.update_workflow_step_run(primary).await.unwrap();
    let mut child = primary.clone();
    child.id = Uuid::new_v4();
    child.step_key = "other-session-step".into();
    child.session_id = Some(other.id);
    child.claimed_by_worker = Some("other-worker".into());
    state.create_workflow_step_run(child.clone()).await.unwrap();
    assert_eq!(
        state
            .list_active_workflow_steps_for_session(session.id)
            .await
            .unwrap()
            .iter()
            .map(|step| step.id)
            .collect::<Vec<_>>(),
        vec![primary.id]
    );
    let job = state
        .enqueue_session_loop_job(session.id, None, "context test")
        .await
        .unwrap();
    let running = state
        .start_session_loop_job(job.id, "primary-worker")
        .await
        .unwrap();
    let job = state
        .complete_session_loop_job(running.id, "primary-worker", running.attempt_count)
        .await
        .unwrap();
    let updated =
        reconcile_workflow_steps_after_session_loop_job(state, session, &job, "primary-worker")
            .await
            .unwrap();
    assert_eq!(updated.len(), 1);
    assert_eq!(updated[0].status, "requires_action");
    assert_eq!(
        state
            .get_workflow_step_run(child.id)
            .await
            .unwrap()
            .claimed_by_worker
            .as_deref(),
        Some("other-worker")
    );
    assert_eq!(
        state.get_workflow_step_run(child.id).await.unwrap().status,
        "running"
    );
}

#[tokio::test]
async fn context_queries_read_only_current_session_and_preserve_task_markers() {
    let (state, session) = harness_test_session().await;
    assert_context_reads_are_session_scoped(&state, &session).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_context_queries_preserve_session_and_tenant_boundaries() {
    let (state, session) = postgres_harness_test_session().await;
    assert_context_reads_are_session_scoped(&state, &session).await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let other_tenant = Uuid::new_v4();
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, 'Context isolation test', $2)")
        .bind(other_tenant)
        .bind(format!("context-isolation-{other_tenant}"))
        .execute(pool)
        .await
        .unwrap();
    let mut isolated = state.clone();
    isolated.tenant_id = other_tenant;
    isolated.execution_queue = ExecutionQueue::postgres(pool.clone(), other_tenant);
    assert!(
        isolated
            .execution_queue
            .list_for_session(session.id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        isolated
            .load_harness_events(session.id, None, None)
            .await
            .unwrap()
            .event_count,
        0
    );
    assert!(
        isolated
            .list_active_workflow_steps_for_session(session.id)
            .await
            .unwrap()
            .is_empty()
    );
}

async fn shared_workflow_completion_fixture(
    state: &AppState,
    session: &Session,
) -> (WorkflowRun, TaskGrant, WorkflowStepRun) {
    let grant = persisted_harness_task_grant(state, session).await;
    let run = state
        .update_workflow_run_root_task_grant(grant.workflow_run_id, grant.id)
        .await
        .unwrap();
    let mut step = state
        .get_workflow_step_run(grant.workflow_step_run_id.unwrap())
        .await
        .unwrap();
    step.claimed_by_worker = Some("workflow-worker".into());
    step.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    let step = state.update_workflow_step_run(step).await.unwrap();
    let mut definition = state
        .get_workflow_definition(run.workflow_definition_id.unwrap())
        .await
        .unwrap();
    definition.step_graph = json!({"steps": [
        {"key": step.step_key, "type": "agent", "start": true},
        {"key": "followup", "type": "agent", "depends_on": [step.step_key]}
    ]});
    state.update_workflow_definition(definition).await.unwrap();
    (run, grant, step)
}

#[tokio::test]
async fn managed_step_branches_on_validated_provider_output() {
    let _env = env_lock().lock().unwrap();
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_TYPED_STEP_KEY", "local-test-only");
    for (output, branch_status) in [
        (Some(json!({"ready":true})), Some("queued")),
        (Some(json!({"ready":false})), Some("skipped")),
        (None, None),
        (Some(json!({})), None),
        (Some(json!({"ready":"true"})), None),
    ] {
        assert_managed_step_output(output, branch_status).await;
    }
}

async fn assert_managed_step_output(output: Option<Value>, branch_status: Option<&str>) {
    let (state, seed) = harness_test_session().await;
    let (template, _, _) = shared_workflow_completion_fixture(&state, &seed).await;
    let mut definition = state
        .get_workflow_definition(template.workflow_definition_id.unwrap())
        .await
        .unwrap();
    let schema =
        json!({"type":"object", "required":["ready"], "properties":{"ready":{"type":"boolean"}}});
    definition.step_graph = json!({"steps":[
        {"key":"review", "type":"agent", "start":true, "output_schema":schema},
        {"key":"draft", "type":"agent", "depends_on":["review"],
         "condition":{"source_step":"review","path":"ready","equals":true}}
    ]});
    let definition = state.update_workflow_definition(definition).await.unwrap();

    let mut arguments = json!({"status":"completed","summary":"Review finished"});
    if let Some(value) = &output {
        arguments["output"] = value.clone();
    }
    let (request_tx, mut requests) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let respond = move |Json(body): Json<Value>| {
        let sender = request_tx.clone();
        let completion = json!({
            "id": "finish-review",
            "type": "function",
            "function": {"name":"complete_task", "arguments":arguments.to_string()}
        });
        async move {
            sender.send(body).unwrap();
            Json(
                json!({"choices": [{"message": {"role":"assistant", "tool_calls":[completion]}}], "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}),
            )
        }
    };
    let provider = Router::new().route("/v1/chat/completions", axum::routing::post(respond));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    state
        .create_provider(CreateProviderRecord {
            name: "openai-compatible".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{address}")),
            default_model: None,
            config: json!({"api_key_env":"MDN_AGENTS_TEST_TYPED_STEP_KEY"}),
        })
        .await
        .unwrap();

    let app = build_router(state.clone());
    let headers = [("x-mdn-agents-roles", "operator")];
    let run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id":definition.id}),
            &headers,
        ),
    )
    .await;
    let steps = state.list_workflow_step_runs(run.id).await.unwrap();
    assert_eq!(steps.len(), 1);
    let first = &steps[0];
    assert_eq!(first.input_payload["graph_step"]["output_schema"], schema);
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{}/run", first.id),
            json!({"agent_id":first.agent_id,"lease_seconds":300}),
            &headers,
        ),
    )
    .await;
    server.abort();
    let request = requests.try_recv().unwrap_or_else(|_| {
        panic!("the managed worker did not call the provider: HTTP {status} {body}")
    });
    let tool = request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["function"]["name"] == "complete_task")
        .unwrap();
    assert!(
        tool["function"]["parameters"]["properties"]
            .get("output")
            .is_some()
    );

    let step = state.get_workflow_step_run(first.id).await.unwrap();
    let steps = state.list_workflow_step_runs(run.id).await.unwrap();
    let branch = steps.iter().find(|step| step.step_key == "draft");
    let run = state.get_workflow_run(run.id).await.unwrap();
    let calls = state
        .list_tool_calls(Some(run.primary_session_id))
        .await
        .unwrap();
    let witness = calls.iter().find(|c| {
        c.tool_name == "complete_task"
            && c.status == "completed"
            && c.result
                .as_ref()
                .is_some_and(|r| r["status"] == "completed")
    });
    if let Some(branch_status) = branch_status {
        assert!(status.is_success(), "worker response: {body}");
        let output = output.unwrap();
        assert_eq!(step.status, "completed");
        assert_eq!(step.output_payload["result"], output);
        assert_eq!(
            step.output_payload["worker_execution"]["status"],
            "completed"
        );
        assert_eq!(
            branch.expect("materialized draft branch").status,
            branch_status
        );
        assert_eq!(run.status == "completed", branch_status == "skipped");
        let step_url = format!("/api/workflow-step-runs/{}", step.id);
        let patch = |payload| json_request_with_headers("PATCH", &step_url, payload, &headers);
        let (patch_status, _) = request_value(
            app.clone(),
            patch(json!({"output_payload":{"result": output}})),
        )
        .await;
        assert!(patch_status.is_success());
        let (invalid, _) = request_value(
            app,
            patch(json!({"output_payload":{"result": output,
            "worker_execution":{"session_loop_job_id":Uuid::new_v4()}}})),
        )
        .await;
        assert!(invalid.is_client_error());
        let reloaded = state.get_workflow_step_run(step.id).await.unwrap();
        assert_eq!(
            reloaded.output_payload["worker_execution"],
            step.output_payload["worker_execution"]
        );

        assert_eq!(
            witness
                .expect("durable business completion")
                .result
                .as_ref()
                .unwrap()["output"],
            output
        );
    } else {
        assert_ne!(step.status, "completed", "invalid output {output:?}");
        assert!(step.output_payload.get("result").is_none());
        assert_ne!(run.status, "completed");
        assert!(witness.is_none());
        if let Some(branch) = branch {
            assert_eq!(branch.status, "skipped");
            assert_eq!(branch.output_payload["skip_reason"], "dependency_failed");
        }
    }
}

#[tokio::test]
async fn workflow_step_completion_keeps_shared_session_open_until_last_step() {
    let (state, session) = harness_test_session().await;
    let (run, grant, mut step) = shared_workflow_completion_fixture(&state, &session).await;
    for turn in 0..2 {
        let event = state
            .append_event(
                "user",
                None,
                session.id,
                "user.message",
                json!({"message": format!("step {turn}")}),
            )
            .await
            .unwrap();
        let job = state
            .enqueue_session_loop_job(session.id, Some(event.id), "workflow.step.run")
            .await
            .unwrap();
        let job = state
            .start_session_loop_job(job.id, "workflow-worker")
            .await
            .unwrap();
        let completed_session = apply_provider_completion(
            &state,
            session.id,
            Some(grant.id),
            "completed",
            "step objective satisfied",
        )
        .await
        .unwrap();
        assert_eq!(
            completed_session.status,
            SessionStatus::Idle,
            "step completion must leave shared conversation available for graph continuation"
        );
        let completed_job = state
            .complete_session_loop_job(job.id, "workflow-worker", job.attempt_count)
            .await
            .unwrap();
        let updated = update_workflow_step_after_worker_session(
            &state,
            &run,
            &step,
            &completed_session,
            &completed_job,
            "workflow-worker",
            collect_session_runtime_refs(&state, session.id)
                .await
                .unwrap(),
            None,
            false,
        )
        .await
        .unwrap();
        assert_eq!(updated.status, "completed");
        if turn == 0 {
            assert_ne!(
                state.get_workflow_run(run.id).await.unwrap().status,
                "completed"
            );
            assert_eq!(
                state.get_task_grant(grant.id).await.unwrap().status,
                "active"
            );
            step = state
                .list_workflow_step_runs(run.id)
                .await
                .unwrap()
                .into_iter()
                .find(|step| step.step_key == "followup")
                .unwrap();
            step.status = "running".into();
            step.claimed_by_worker = Some("workflow-worker".into());
            step.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
            state
                .claim_workflow_step_run_if_available(step.clone(), Utc::now())
                .await
                .unwrap();
        }
    }
    assert_eq!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "completed"
    );
    assert_eq!(
        state.get_session(session.id).await.unwrap().status,
        SessionStatus::Terminated
    );
}

#[tokio::test]
async fn workflow_completion_records_evidence_before_session_finalization() {
    let (state, session) = harness_test_session().await;
    let (run, _, _) = shared_workflow_completion_fixture(&state, &session).await;
    let completed = update_workflow_run_status_and_record(&state, &run, "completed")
        .await
        .unwrap();
    let events = state.list_events(session.id).await.unwrap();
    let completion = events
        .iter()
        .find(|e| e.event_type == "workflow.run.completed")
        .unwrap();
    let terminal = events
        .iter()
        .find(|e| e.event_type == "session.status_terminated")
        .unwrap();
    assert!(
        completion.seq < terminal.seq,
        "completion evidence must precede fallible finalization"
    );
    update_workflow_run_status_and_record(&state, &completed, "completed")
        .await
        .unwrap();
    assert_eq!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .filter(|e| e.event_type == "workflow.run.completed")
            .count(),
        1
    );
}

#[tokio::test]
async fn workflow_continuation_preserves_attempt_failure() {
    let (state, session) = harness_test_session().await;
    let (_, _, step) = shared_workflow_completion_fixture(&state, &session).await;
    let job = state
        .enqueue_session_loop_job(session.id, None, "continuation")
        .await
        .unwrap();
    let job = state
        .start_session_loop_job(job.id, "workflow-worker")
        .await
        .unwrap();
    let result = Err(AppError::bad_request("provider continuation unavailable"));
    settle_session_loop_attempt(&state, &job, "workflow-worker", &result, None)
        .await
        .unwrap();
    let step = state.get_workflow_step_run(step.id).await.unwrap();
    assert_eq!(step.status, "failed");
    assert_eq!(
        step.output_payload["worker_execution"]["error"],
        "provider continuation unavailable"
    );
}

#[tokio::test]
async fn workflow_completion_retries_cleanup_for_terminal_sessions() {
    let (state, session) = harness_test_session().await;
    let (run, _, _) = shared_workflow_completion_fixture(&state, &session).await;
    let computer = state
        .create_remote_computer(CreateRemoteComputer {
            id: None,
            name: "workflow-cleanup".into(),
            profile: Some("workspace-write".into()),
            namespace: None,
            pod_name: Some("workflow-cleanup-pod".into()),
            workspace_path: None,
            state_mount_path: None,
            metadata: Some(json!({"warm_pool":true})),
        })
        .await
        .unwrap();
    let lease = state
        .create_remote_computer_lease(
            computer.id,
            CreateRemoteComputerLease {
                session_id: Some(session.id),
                worker_id: Some("workflow-worker".into()),
                lease_seconds: Some(60),
                metadata: Some(json!({"on_demand":false})),
            },
        )
        .await
        .unwrap();
    // Reproduce an interrupted finalization: terminal status persisted, lease still active.
    let StoreBackend::Memory(inner) = &state.store else {
        unreachable!()
    };
    inner
        .write()
        .await
        .sessions
        .get_mut(&session.id)
        .unwrap()
        .status = SessionStatus::Terminated;
    let completed = state
        .update_workflow_run_status(run.id, "completed".into(), run.started_at, Some(Utc::now()))
        .await
        .unwrap();
    update_workflow_run_status_and_record(&state, &completed, "completed")
        .await
        .unwrap();
    let leases = state.list_remote_computer_leases().await.unwrap();
    assert_eq!(
        leases.iter().find(|l| l.id == lease.id).unwrap().status,
        "released"
    );
}

pub(super) async fn expire_workflow_completion_claims(
    state: &AppState,
    job_id: Uuid,
    step_id: Uuid,
) {
    let expired = Utc::now() - chrono::Duration::seconds(1);
    match &state.store {
        StoreBackend::Memory(inner) => {
            let mut store = inner.write().await;
            store
                .session_loop_jobs
                .get_mut(&job_id)
                .unwrap()
                .lease_expires_at = Some(expired);
            store
                .workflow_step_runs
                .get_mut(&step_id)
                .unwrap()
                .lease_expires_at = Some(expired);
        }
        StoreBackend::Postgres(pool) => {
            sqlx::query("UPDATE session_loop_jobs SET lease_expires_at = $2 WHERE id = $1")
                .bind(job_id)
                .bind(expired)
                .execute(pool)
                .await
                .unwrap();
            sqlx::query("UPDATE workflow_step_runs SET lease_expires_at = $2 WHERE id = $1")
                .bind(step_id)
                .bind(expired)
                .execute(pool)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn terminal_typed_completion_recovers_through_the_replacement_worker() {
    let _env = env_lock().lock().unwrap();
    let _token = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "typed-recovery-local");
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        "Bearer typed-recovery-local".parse().unwrap(),
    );
    headers.insert(
        "x-mdn-agents-worker-id",
        "replacement-worker".parse().unwrap(),
    );
    for child in [false, true] {
        for saved in [false, true] {
            assert_terminal_typed_recovery(&headers, child, saved, false).await;
        }
    }
    assert_terminal_typed_recovery(&headers, false, false, true).await;
}

async fn assert_terminal_typed_recovery(
    headers: &HeaderMap,
    child: bool,
    saved: bool,
    interrupted: bool,
) {
    let (state, primary) = harness_test_session().await;
    let (run, root, mut parent_step) = shared_workflow_completion_fixture(&state, &primary).await;
    let schema = json!({"type":"boolean"});
    let mut definition = state
        .get_workflow_definition(run.workflow_definition_id.unwrap())
        .await
        .unwrap();
    let (session, grant, mut step) = if child {
        let child_session = state
            .create_session(CreateSession {
                agent_id: primary.agent_id,
                environment_id: None,
                title: "Isolated review session".into(),
                message: None,
            })
            .await
            .unwrap();
        let mut child_step = parent_step.clone();
        child_step.id = Uuid::new_v4();
        child_step.step_key = "isolated-review".into();
        child_step.session_id = Some(child_session.id);
        child_step.task_grant_id = None;
        let graph_step = json!({"key":child_step.step_key, "type":"agent",
            "depends_on":[parent_step.step_key], "output_schema":schema});
        definition.step_graph =
            json!({"steps":[{"key":parent_step.step_key,"type":"agent","start":true}, graph_step]});
        child_step.input_payload["graph_step"] = graph_step;
        parent_step.status = "completed".into();
        state
            .update_claimed_workflow_step_run(parent_step, "workflow-worker")
            .await
            .unwrap();
        let mut child_grant = root.clone();
        child_grant.id = Uuid::new_v4();
        child_grant.parent_grant_id = Some(root.id);
        child_grant.workflow_step_run_id = Some(child_step.id);
        child_grant.session_id = Some(child_session.id);
        child_grant.grantee_session_id = Some(child_session.id);
        let (step, grant) = state
            .create_workflow_step_run_with_task_grant(child_step, child_grant)
            .await
            .unwrap();
        (child_session, grant, step)
    } else {
        let graph_step = json!({"key":parent_step.step_key, "start":true, "type":"agent", "output_schema":schema});
        definition.step_graph = json!({"steps":[graph_step]});
        parent_step.input_payload["graph_step"] = graph_step;
        let step = state.update_workflow_step_run(parent_step).await.unwrap();
        (primary, root, step)
    };
    state.update_workflow_definition(definition).await.unwrap();
    let event = state
        .append_event(
            "user",
            None,
            session.id,
            "user.message",
            json!({"message":"Check review"}),
        )
        .await
        .unwrap();
    let job = state
        .enqueue_session_loop_job(session.id, Some(event.id), "workflow.step.run")
        .await
        .unwrap();
    let job = state
        .start_session_loop_job(job.id, "workflow-worker")
        .await
        .unwrap();
    let contract = crate::provider::StepOutputContract {
        step_id: step.id,
        schema,
    };
    let session = apply_provider_completion_with_step(
        &state,
        session.id,
        Some(grant.id),
        "completed",
        "Ready",
        Some((&contract, job.id, Some(&json!(true)))),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(session.status, SessionStatus::Terminated);
    let mut different_job = job.clone();
    different_job.id = Uuid::new_v4();
    assert!(
        successful_provider_completion_for_job(&state, &different_job)
            .await
            .unwrap()
            .is_none()
    );

    // Interrupt between the committed provider witness, step storage, and graph advancement.
    if saved {
        step.status = "completed".into();
        step.output_payload =
            json!({"result":true,"worker_execution":{"session_loop_job_id":job.id}});
        state
            .update_claimed_workflow_step_run(step.clone(), "workflow-worker")
            .await
            .unwrap();
    }
    if interrupted {
        append_incoming_session_event(
            &state,
            session.id,
            serde_json::from_value(
                json!({"type":"user.interrupt","payload":{"reason":"Cancel review"}}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    }
    expire_workflow_completion_claims(&state, job.id, step.id).await;
    let visible = crate::handlers::execution_jobs::worker_list_session_loop_jobs(&state, headers)
        .await
        .unwrap();
    assert!(visible.iter().any(|candidate| candidate.id == job.id));
    let handled =
        crate::handlers::execution_jobs::worker_run_session_loop_job(&state, job.id, headers)
            .await
            .unwrap();
    let stored = state.get_workflow_step_run(step.id).await.unwrap();
    let run = state.get_workflow_run(run.id).await.unwrap();
    assert_eq!(
        state.get_session(session.id).await.unwrap().status,
        SessionStatus::Terminated
    );
    if interrupted {
        assert_eq!(handled.status, SessionLoopJobStatus::Failed);
        assert_ne!(stored.status, "completed");
        assert_ne!(run.status, "completed");
    } else {
        assert_eq!(handled.status, SessionLoopJobStatus::Completed);
        assert_eq!(stored.status, "completed");
        assert_eq!(stored.output_payload["result"], true);
        assert_eq!(
            stored.output_payload["worker_execution"]["session_loop_job_id"],
            json!(job.id)
        );
        assert_eq!(run.status, "completed");
    }
    assert_eq!(
        state.list_tool_calls(Some(session.id)).await.unwrap().len(),
        1
    );
    assert!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .all(|e| e.event_type != "llm.request")
    );
}

async fn assert_workflow_completion_recovers_before_queue_ack(
    state: &AppState,
    session: &Session,
    step_was_saved: bool,
) {
    let (run, grant, mut step) = shared_workflow_completion_fixture(state, session).await;
    let event = state
        .append_event(
            "user",
            None,
            session.id,
            "user.message",
            json!({"message":"complete first step"}),
        )
        .await
        .unwrap();
    let job = state
        .enqueue_session_loop_job(session.id, Some(event.id), "workflow.step.run")
        .await
        .unwrap();
    state
        .start_session_loop_job(job.id, "workflow-worker")
        .await
        .unwrap();
    apply_provider_completion(
        state,
        session.id,
        Some(grant.id),
        "completed",
        "first step done",
    )
    .await
    .unwrap();
    if step_was_saved {
        step.status = "completed".into();
        step.output_payload = json!({"worker_execution": {"session_loop_job_id": job.id}});
        state
            .update_claimed_workflow_step_run(step.clone(), "workflow-worker")
            .await
            .unwrap();
    }
    expire_workflow_completion_claims(state, job.id, step.id).await;
    let claimed = state
        .start_session_loop_job(job.id, "replacement-worker")
        .await
        .unwrap();
    let result = run_session_loop(state, &claimed).await;
    assert!(
        result.is_ok(),
        "recorded completion must bypass the model: {result:?}"
    );
    let settled = settle_session_loop_attempt(state, &claimed, "replacement-worker", &result, None)
        .await
        .unwrap();
    assert_eq!(settled.job.status, SessionLoopJobStatus::Completed);
    assert_eq!(
        state.get_workflow_step_run(step.id).await.unwrap().status,
        "completed"
    );
    assert_eq!(
        state.list_workflow_step_runs(run.id).await.unwrap().len(),
        2
    );
    assert_eq!(
        state.list_tool_calls(Some(session.id)).await.unwrap().len(),
        1
    );
    assert!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .all(|event| event.event_type != "llm.request")
    );
}

#[tokio::test]
async fn workflow_completion_recovers_without_reexecuting_model_or_tools() {
    for step_was_saved in [false, true] {
        let (state, session) = harness_test_session().await;
        assert_workflow_completion_recovers_before_queue_ack(&state, &session, step_was_saved)
            .await;
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_workflow_completion_recovers_without_reexecuting_effects() {
    for step_was_saved in [false, true] {
        let (state, session) = postgres_harness_test_session().await;
        assert_workflow_completion_recovers_before_queue_ack(&state, &session, step_was_saved)
            .await;
    }
}

async fn assert_workflow_session_claims_are_exclusive(state: &AppState, session: &Session) {
    let (_, _, mut first) = shared_workflow_completion_fixture(state, session).await;
    first.status = "queued".into();
    first.claimed_by_worker = None;
    first.claim_owner_version = 0;
    state.update_workflow_step_run(first.clone()).await.unwrap();
    let mut second = first.clone();
    second.id = Uuid::new_v4();
    second.step_key = "parallel-same-session".into();
    state
        .create_workflow_step_run(second.clone())
        .await
        .unwrap();
    let now = Utc::now();
    first.status = "running".into();
    first.claimed_by_worker = Some("worker-a".into());
    first.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    first.lease_expires_at = Some(now + chrono::Duration::minutes(5));
    second.status = "running".into();
    second.claimed_by_worker = Some("worker-b".into());
    second.claim_owner_version = WORKFLOW_STEP_CLAIM_OWNER_VERSION;
    second.lease_expires_at = first.lease_expires_at;
    let (a, b) = tokio::join!(
        state.claim_workflow_step_run_if_available(first, now),
        state.claim_workflow_step_run_if_available(second, now)
    );
    assert_ne!(
        a.is_ok(),
        b.is_ok(),
        "only one step may own a shared conversation"
    );
    let winner = a.or(b).unwrap();
    let job = state
        .enqueue_session_loop_job(session.id, None, "claim test")
        .await
        .unwrap();
    assert!(
        state
            .start_session_loop_job(job.id, "unrelated-worker")
            .await
            .is_err()
    );
    assert!(
        state
            .start_session_loop_job(job.id, winner.claimed_by_worker.as_deref().unwrap())
            .await
            .is_ok()
    );
    let running_job = state.get_session_loop_job(job.id).await.unwrap();
    let mut legacy = winner.clone();
    legacy.claim_owner_version = 0;
    legacy.claimed_by_worker = None;
    legacy.lease_expires_at = Some(now - chrono::Duration::seconds(1));
    state.update_workflow_step_run(legacy).await.unwrap();
    assert!(
        state
            .adopt_workflow_step_for_loop(
                winner.id,
                &running_job,
                winner.claimed_by_worker.as_deref().unwrap()
            )
            .await
            .is_err(),
        "a valid loop claim must not upgrade an unversioned legacy workflow claim"
    );
}

#[tokio::test]
async fn workflow_and_loop_claims_share_the_session_execution_boundary() {
    let (state, session) = harness_test_session().await;
    assert_workflow_session_claims_are_exclusive(&state, &session).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_workflow_and_loop_claims_share_the_session_execution_boundary() {
    let (state, session) = postgres_harness_test_session().await;
    assert_workflow_session_claims_are_exclusive(&state, &session).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_native_worker_runs_independent_sessions_concurrently() {
    let _env = env_lock().lock().unwrap();
    let (state, seed_session) = postgres_harness_test_session().await;
    let environment = state.create_environment(serde_json::from_value(json!({"name":format!("native worker {}", Uuid::new_v4()), "release_state":"active"})).unwrap()).await.unwrap();
    let mut sessions = Vec::new();
    for title in ["long", "short"] {
        let session = state
            .create_session(CreateSession {
                agent_id: seed_session.agent_id,
                environment_id: Some(environment.id),
                title: title.into(),
                message: None,
            })
            .await
            .unwrap();
        let event = state
            .append_event(
                "user",
                None,
                session.id,
                "user.message",
                json!({"message":title}),
            )
            .await
            .unwrap();
        state
            .enqueue_session_loop_job(session.id, Some(event.id), "native worker benchmark")
            .await
            .unwrap();
        sessions.push(session);
    }
    let finished = Arc::new(tokio::sync::Notify::new());
    let order = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let observed = order.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/v1/chat/completions", axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
            let finished = finished.clone(); let order = order.clone();
            async move {
                let context: Value = serde_json::from_str(body["messages"][1]["content"].as_str().unwrap()).unwrap();
                let task = context["last_user_message"].as_str().unwrap();
                if task == "long" { tokio::time::timeout(std::time::Duration::from_secs(5), finished.notified()).await.unwrap(); }
                order.lock().await.push(task.to_string());
                if task == "short" { finished.notify_one(); }
                axum::Json(json!({"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"complete", "type":"function", "function":{"name":"complete_task","arguments":"{\"status\":\"completed\",\"summary\":\"task done\"}"}}]}}],"usage":{"prompt_tokens":5,"completion_tokens":5,"total_tokens":10}}))
            }
        }))).await.unwrap();
    });
    let _database = EnvVarGuard::set(
        "DATABASE_URL",
        &std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap(),
    );
    let _worker_token = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "native-worker-test-token");
    let _worker_id = EnvVarGuard::set("WORKER_ID", "native-worker-test");
    let _environment = EnvVarGuard::set("WORKER_ENVIRONMENT_ID", &environment.id.to_string());
    let _pool = EnvVarGuard::remove("WORKER_POOL");
    let _queue = EnvVarGuard::remove("WORKER_QUEUE");
    let _concurrency = EnvVarGuard::set("WORKER_CONCURRENCY", "2");
    let _once = EnvVarGuard::set("RUN_ONCE", "1");
    let _max_jobs = EnvVarGuard::set("MAX_JOBS", "2");
    let _provider = EnvVarGuard::set("MDN_AGENTS_PROVIDER_BASE_URL", &format!("http://{address}"));
    let _key = EnvVarGuard::set("MDN_AGENTS_PROVIDER_API_KEY", "local-test-only");
    let result = crate::worker_daemon::run_worker_daemon(state.clone()).await;
    server.abort();
    result.unwrap();
    assert_eq!(*observed.lock().await, vec!["short", "long"]);
    for session in sessions {
        assert_eq!(
            state.get_session(session.id).await.unwrap().status,
            SessionStatus::Terminated
        );
    }
}

#[tokio::test]
async fn operator_task_catalog_exposes_only_visible_published_capabilities() {
    let (state, session) = harness_test_session().await;
    let grant = persisted_harness_task_grant(&state, &session).await;
    let run = state.get_workflow_run(grant.workflow_run_id).await.unwrap();
    let visible = state
        .get_workflow_definition(run.workflow_definition_id.unwrap())
        .await
        .unwrap();
    let mut draft = visible.clone();
    draft.id = Uuid::new_v4();
    draft.name = "draft capability".into();
    draft.release_state = "draft".into();
    state
        .create_workflow_definition(draft.clone())
        .await
        .unwrap();
    let mut hidden_agent = state.get_agent(session.agent_id).await.unwrap();
    hidden_agent.id = Uuid::new_v4();
    hidden_agent.team_id = Some(Uuid::new_v4());
    let StoreBackend::Memory(inner) = &state.store else {
        unreachable!()
    };
    inner
        .write()
        .await
        .agents
        .insert(hidden_agent.id, hidden_agent.clone());
    let mut hidden = visible.clone();
    hidden.id = Uuid::new_v4();
    hidden.name = "private team capability".into();
    hidden.default_agent_id = hidden_agent.id;
    state
        .create_workflow_definition(hidden.clone())
        .await
        .unwrap();
    let app = build_router(state.clone());
    let operator_headers = [
        ("x-mdn-agents-subject", "catalog-operator"),
        ("x-mdn-agents-roles", "operator"),
    ];
    let catalog: Vec<Value> = request_json(
        app.clone(),
        json_request_with_headers(
            "GET",
            "/api/workflow-definitions",
            json!({}),
            &operator_headers,
        ),
    )
    .await;
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog[0]["id"], json!(visible.id));
    assert!(catalog[0].get("step_graph").is_none());
    assert!(catalog[0].get("handoff_rules").is_none());
    let admin: Vec<WorkflowDefinition> = request_json(
        app.clone(),
        json_request_with_headers(
            "GET",
            "/api/workflow-definitions",
            json!({}),
            &[
                ("x-mdn-agents-subject", "admin"),
                ("x-mdn-agents-roles", "admin"),
            ],
        ),
    )
    .await;
    assert_eq!(admin.len(), 3);
    let before = state.list_sessions().await.unwrap().len();
    let response = app
        .clone()
        .oneshot(json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id":hidden.id}),
            &operator_headers,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(state.list_sessions().await.unwrap().len(), before);
    let response = app
        .oneshot(json_request_with_headers(
            "GET",
            &format!("/api/workflow-definitions/{}", visible.id),
            json!({}),
            &operator_headers,
        ))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "full workflow configuration remains admin-only"
    );
}

#[tokio::test]
async fn cancellation_after_model_completion_does_not_advance_the_workflow() {
    let (state, session) = harness_test_session().await;
    let (run, grant, _) = shared_workflow_completion_fixture(&state, &session).await;
    let event = state
        .append_event(
            "user",
            None,
            session.id,
            "user.message",
            json!({"message":"first step"}),
        )
        .await
        .unwrap();
    let job = state
        .enqueue_session_loop_job(session.id, Some(event.id), "workflow.step.run")
        .await
        .unwrap();
    let job = state
        .start_session_loop_job(job.id, "workflow-worker")
        .await
        .unwrap();
    apply_provider_completion(
        &state,
        session.id,
        Some(grant.id),
        "completed",
        "first step done",
    )
    .await
    .unwrap();
    append_incoming_session_event(
        &state,
        session.id,
        serde_json::from_value(
            json!({"type":"user.interrupt","payload":{"reason":"stop before next step"}}),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert!(
        successful_provider_completion_for_job(&state, &job)
            .await
            .unwrap()
            .is_none()
    );
    let stopped = state.get_session(session.id).await.unwrap();
    settle_session_loop_attempt(&state, &job, "workflow-worker", &Ok(stopped), None)
        .await
        .unwrap();
    assert_ne!(
        state.get_workflow_run(run.id).await.unwrap().status,
        "completed"
    );
    assert!(
        state
            .list_workflow_step_runs(run.id)
            .await
            .unwrap()
            .iter()
            .all(|step| step.step_key != "followup"
                || !matches!(step.status.as_str(), "queued" | "running"))
    );
}

async fn assert_pending_approval_preserves_the_queued_model_window(
    state: &AppState,
    session: &Session,
) {
    let call = state
        .insert_tool_call(waiting_approval_tool_call(session.id))
        .await
        .unwrap();
    let approval = state
        .insert_approval(pending_tool_approval(&call, None))
        .await
        .unwrap();
    let event = state
        .append_event(
            "tool",
            None,
            session.id,
            "tool.result",
            json!({"tool":"file.read","content":{"summary":"read before approval"}}),
        )
        .await
        .unwrap();
    let queued = state
        .enqueue_session_loop_job(session.id, Some(event.id), "tool.result")
        .await
        .unwrap();
    for _ in 0..3 {
        assert!(
            state
                .start_session_loop_job(queued.id, "waiting-worker")
                .await
                .is_err(),
            "pending approval must not invoke another model turn"
        );
    }
    let waiting = state.get_session_loop_job(queued.id).await.unwrap();
    assert_eq!(waiting.status, SessionLoopJobStatus::Queued);
    assert_eq!(waiting.attempt_count, 0);
    assert_eq!(
        waiting.pending_event_seq_start,
        queued.pending_event_seq_start
    );
    assert_eq!(
        state
            .list_approvals()
            .await
            .unwrap()
            .iter()
            .filter(|approval| approval.session_id == session.id)
            .count(),
        1
    );
    let (_, _, events) = state
        .decline_approval_and_tool_call(approval.id, "rejected", "user")
        .await
        .unwrap();
    state
        .enqueue_session_loop_job(
            session.id,
            events.last().map(|event| event.id),
            "approval.rejected",
        )
        .await
        .unwrap();
    let resumed = state
        .start_session_loop_job(queued.id, "waiting-worker")
        .await
        .unwrap();
    assert_eq!(resumed.attempt_count, 1);
    assert_eq!(
        resumed.pending_event_seq_start,
        queued.pending_event_seq_start
    );
    assert!(resumed.pending_event_seq_end > queued.pending_event_seq_end);
}

#[tokio::test]
async fn pending_approval_does_not_repeat_model_work_or_consume_the_cursor() {
    let (state, session) = harness_test_session().await;
    assert_pending_approval_preserves_the_queued_model_window(&state, &session).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_pending_approval_does_not_repeat_model_work_or_consume_the_cursor() {
    let (state, session) = postgres_harness_test_session().await;
    assert_pending_approval_preserves_the_queued_model_window(&state, &session).await;
}

#[tokio::test]
async fn workflow_task_details_reach_both_runtime_paths_and_provider_context() {
    let (state, session) = harness_test_session().await;
    let grant = persisted_harness_task_grant(&state, &session).await;
    let mut run = state
        .update_workflow_run_root_task_grant(grant.workflow_run_id, grant.id)
        .await
        .unwrap();
    let detail = format!(
        "{} important details after the short display title",
        "task detail ".repeat(30)
    );
    run.input_payload =
        json!({"objective":detail,"order_id":"order-35","items":["first","last-item"]});
    run.runtime_envelope = json!({"private_note":"INTERNAL-CONTROL-ONLY"});
    let mut step = state
        .get_workflow_step_run(grant.workflow_step_run_id.unwrap())
        .await
        .unwrap();
    step.input_payload = workflow_graph_step_input_payload(
        &run,
        &json!({"key":"inspect","type":"agent","input":{"objective":"Inspect the order","limit":3}}),
        json!({}),
    );
    let message = workflow_step_worker_message(&step, &grant);
    let delegated = delegated_runtime_turn_message(&state, &run, &step)
        .await
        .unwrap();
    for text in [&message, &delegated] {
        assert!(
            text.contains(&detail),
            "full user instructions must survive the display summary"
        );
        assert!(text.contains("order-35") && text.contains("last-item"));
        assert!(text.contains("not execution authority"));
        assert!(!text.contains("INTERNAL-CONTROL-ONLY"));
    }
    let event = append_user_message_event(&state, session.id, message.clone())
        .await
        .unwrap();
    run_provider_harness(
        &state,
        session.id,
        &HarnessTestProvider { fail: false },
        "input-test",
        Some(event.seq),
        Some(event.seq),
        None,
    )
    .await
    .unwrap();
    let events = state.list_events(session.id).await.unwrap();
    let request = events
        .iter()
        .find(|event| event.event_type == "llm.request")
        .unwrap();
    assert_eq!(
        request.payload["context"]["last_user_message"],
        json!(message)
    );
}

async fn create_harness_test_team(app: Router, name: &str, slug: &str) -> Team {
    let org: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({"name": format!("{name} Org"), "slug": format!("{slug}-org")}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "harness-test-admin"),
            ],
        ),
    )
    .await;
    let team: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org.id),
            json!({"name": name, "slug": slug}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "harness-test-admin"),
            ],
        ),
    )
    .await;
    for (user_id, role) in [
        ("demo-operator", "operator"),
        ("requester-alice", "operator"),
        ("approver-bob", "approver"),
        ("mdn-agents-test-worker", "admin"),
    ] {
        let (status, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/organizations/{}/memberships", org.id),
                json!({
                    "user_id": user_id,
                    "team_id": (role != "admin").then_some(team.id),
                    "role": role
                }),
                &[
                    ("x-mdn-agents-roles", "admin"),
                    ("x-mdn-agents-subject", "harness-test-admin"),
                ],
            ),
        )
        .await;
        assert!(
            status.is_success(),
            "failed to add membership {user_id}: HTTP {status} {body}"
        );
    }
    team
}

#[derive(Clone)]
struct MockActionChainMcpState {
    generated_object_id: String,
    initial_revision: i64,
    observed_calls: Arc<tokio::sync::Mutex<Vec<(String, Value)>>>,
}

async fn spawn_mock_action_chain_mcp_server(
    generated_object_id: String,
    initial_revision: i64,
) -> (
    std::net::SocketAddr,
    Arc<tokio::sync::Mutex<Vec<(String, Value)>>>,
    tokio::task::JoinHandle<()>,
) {
    use axum::response::IntoResponse;

    let observed_calls = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let state = MockActionChainMcpState {
        generated_object_id,
        initial_revision,
        observed_calls: observed_calls.clone(),
    };
    let mcp_handler = |State(state): State<MockActionChainMcpState>, Json(body): Json<Value>| async move {
        let method = body
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let id = body.get("id").cloned().unwrap_or(json!(1));
        match method {
            "initialize" => {
                let mut response = Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": { "tools": { "listChanged": false } },
                        "serverInfo": { "name": "mock-foundry-action-chain", "version": "1.0.0" }
                    }
                }))
                .into_response();
                response.headers_mut().insert(
                    axum::http::HeaderName::from_static("mcp-session-id"),
                    axum::http::HeaderValue::from_static("mock-mcp-sess-1"),
                );
                response
            }
            "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
            "tools/call" => {
                let tool_name = body
                    .pointer("/params/name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let args = body
                    .pointer("/params/arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                state
                    .observed_calls
                    .lock()
                    .await
                    .push((tool_name.clone(), args.clone()));
                let action = args
                    .get("action")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let payload = match action {
                    "CreateDraftOrder" => json!({
                        "applied": true,
                        "action": "CreateDraftOrder",
                        "object_id": state.generated_object_id,
                        "revision": state.initial_revision,
                        "ontology": args.get("ontology").cloned().unwrap_or(Value::Null),
                    }),
                    "CommitDraftOrder" => {
                        let received_id = args
                            .pointer("/input/object_id")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let received_rev = args
                            .pointer("/input/expected_revision")
                            .and_then(Value::as_i64)
                            .unwrap_or(-1);
                        if received_id != state.generated_object_id
                            || received_rev != state.initial_revision
                        {
                            return Json(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "isError": true,
                                    "content": [{
                                        "type": "text",
                                        "text": format!(
                                            "revision/id mismatch: expected ({}, {}), got ({received_id}, {received_rev})",
                                            state.generated_object_id, state.initial_revision
                                        )
                                    }]
                                }
                            }))
                            .into_response();
                        }
                        json!({
                            "applied": true,
                            "action": "CommitDraftOrder",
                            "object_id": received_id,
                            "revision": received_rev + 1,
                            "status": "committed",
                        })
                    }
                    other => json!({
                        "applied": false,
                        "error": format!("unexpected action {other}"),
                    }),
                };
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{ "type": "text", "text": payload.to_string() }]
                    }
                }))
                .into_response()
            }
            _ => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("unsupported method {method}") }
            }))
            .into_response(),
        }
    };
    let app = Router::new()
        .route(
            "/mcp",
            axum::routing::post(mcp_handler).delete(|| async { StatusCode::NO_CONTENT }),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock action-chain MCP server");
    let addr = listener.local_addr().expect("mock MCP addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, observed_calls, handle)
}

#[tokio::test]
async fn managed_openai_provider_reads_action_a_tool_result_and_passes_runtime_ids_to_action_b() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _provider_key = EnvVarGuard::set("MDN_AGENTS_TEST_TOOL_READBACK_KEY", "local-test-only");
    let _allowed_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let generated_object_id = format!("obj-rt-{}", Uuid::new_v4().simple());
    let initial_revision = 7i64;
    let (mcp_addr, mcp_calls, mcp_handle) =
        spawn_mock_action_chain_mcp_server(generated_object_id.clone(), initial_revision).await;

    let observed_contexts = Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
    let contexts_for_srv = observed_contexts.clone();
    let provider_turn = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let turn_for_srv = provider_turn.clone();
    let provider_app = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |Json(body): Json<Value>| {
            let contexts = contexts_for_srv.clone();
            let turn_counter = turn_for_srv.clone();
            async move {
                let system_prompt = body["messages"][0]["content"]
                    .as_str()
                    .expect("system prompt");
                assert!(
                    system_prompt.contains("recent_tool_results"),
                    "managed harness contract must direct the model to recent_tool_results"
                );
                let context: Value = serde_json::from_str(
                    body["messages"][1]["content"]
                        .as_str()
                        .expect("serialized HarnessContext"),
                )
                .expect("valid HarnessContext JSON");
                contexts.lock().await.push(context.clone());

                let turn = turn_counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let tool_call = match turn {
                    0 => {
                        assert_eq!(
                            context["recent_tool_results"]
                                .as_array()
                                .map(Vec::len),
                            Some(0)
                        );
                        json!({
                            "id": "call-action-a",
                            "type": "function",
                            "function": {
                                "name": "mcp.call",
                                "arguments": json!({
                                    "server": "foundry-crm",
                                    "tool": "apply_ontology_action",
                                    "args": {
                                        "action": "CreateDraftOrder",
                                        "requestId": "req-action-a",
                                        "input": { "title": "Q4 Renewal" }
                                    }
                                }).to_string()
                            }
                        })
                    }
                    1 => {
                        // Dynamically read Action A's runtime-generated object_id and revision
                        // from the serialized HarnessContext.recent_tool_results payload.
                        let results = context["recent_tool_results"]
                            .as_array()
                            .expect("recent_tool_results array on turn 2");
                        assert_eq!(results.len(), 1);
                        assert_eq!(results[0]["tool"], json!("mcp.call"));
                        assert_eq!(results[0]["in_pending_window"], json!(true));
                        assert_eq!(context["approved_tool_result_count"], json!(1));
                        let action_a_id = results[0]["content"]["result"]["object_id"]
                            .as_str()
                            .expect("Action A runtime object_id in recent_tool_results");
                        let action_a_rev = results[0]["content"]["result"]["revision"]
                            .as_i64()
                            .expect("Action A runtime revision in recent_tool_results");
                        json!({
                            "id": "call-action-b",
                            "type": "function",
                            "function": {
                                "name": "mcp.call",
                                "arguments": json!({
                                    "server": "foundry-crm",
                                    "tool": "apply_ontology_action",
                                    "args": {
                                        "action": "CommitDraftOrder",
                                        "requestId": "req-action-b",
                                        "input": {
                                            "object_id": action_a_id,
                                            "expected_revision": action_a_rev
                                        }
                                    }
                                }).to_string()
                            }
                        })
                    }
                    _ => {
                        let results = context["recent_tool_results"]
                            .as_array()
                            .expect("recent_tool_results array on turn 3");
                        assert_eq!(
                            results.len(),
                            2,
                            "turn 3 must retain both Action B and earlier Action A results: {results:?}"
                        );
                        assert_eq!(results[0]["in_pending_window"], json!(true));
                        assert_eq!(results[0]["content"]["result"]["action"], json!("CommitDraftOrder"));
                        assert_eq!(results[1]["in_pending_window"], json!(false));
                        assert_eq!(results[1]["content"]["result"]["action"], json!("CreateDraftOrder"));
                        assert_eq!(
                            context["approved_tool_result_count"],
                            json!(1),
                            "pending-window counter must count only turn 3's pending window"
                        );
                        let committed_id = results[0]["content"]["result"]["object_id"]
                            .as_str()
                            .expect("committed object_id");
                        let committed_rev = results[0]["content"]["result"]["revision"]
                            .as_i64()
                            .expect("committed revision");
                        json!({
                            "id": "call-complete",
                            "type": "function",
                            "function": {
                                "name": "complete_task",
                                "arguments": json!({
                                    "status": "completed",
                                    "summary": format!("Committed {committed_id} at revision {committed_rev}")
                                }).to_string()
                            }
                        })
                    }
                };

                Json(json!({
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "content": null,
                            "tool_calls": [tool_call]
                        }
                    }],
                    "usage": {
                        "prompt_tokens": 50,
                        "completion_tokens": 20,
                        "total_tokens": 70
                    }
                }))
            }
        }),
    );
    let provider_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock openai provider");
    let provider_addr = provider_listener.local_addr().expect("provider addr");
    let provider_handle = tokio::spawn(async move {
        let _ = axum::serve(provider_listener, provider_app).await;
    });

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    state
        .create_provider(CreateProviderRecord {
            name: "openai-action-chain".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{provider_addr}")),
            default_model: Some("gpt-5.5-mini".into()),
            config: json!({"api_key_env": "MDN_AGENTS_TEST_TOOL_READBACK_KEY"}),
        })
        .await
        .expect("create openai_compatible provider");

    let team = create_harness_test_team(
        app.clone(),
        "Action Chain Team",
        &format!("action-chain-{}", Uuid::new_v4().simple()),
    )
    .await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "openai-action-chain".to_string(),
                model_allowlist: vec!["gpt-5.5-mini".to_string()],
            },
        )
        .await
        .expect("grant openai provider access");
    let _: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "foundry-crm",
                "transport": "streamable-http",
                "config": {
                    "endpoint": format!("http://{mcp_addr}/mcp"),
                    "timeout_seconds": 10,
                    "discovery_mode": "all",
                    "pinned_ontology": "OperationFront"
                },
                "tool_allowlist": ["apply_ontology_action"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Action Chain Agent",
                "team_id": team.id,
                "kind": "worker",
                "provider": "openai-action-chain",
                "model": "gpt-5.5-mini",
                "tools": ["mcp.call"],
                "system_prompt": "Create a draft order and commit it using the returned object_id and revision."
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
                "name": "Action Chain Workflow",
                "entrypoint": format!("action-chain-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": [],
                            "write": [],
                            "external_write": ["mcp.call"]
                        },
                        "connector_scope": {
                            "mode": "commit_write",
                            "allowed_connector_ids": ["foundry-crm"],
                            "allowed_tool_names": ["apply_ontology_action"],
                            "tenant_scope": {},
                            "side_effect_classes": ["account_mutation"]
                        },
                        "approval_policy": {
                            "ontology_read_before_action_override": {
                                "enabled": true,
                                "reason": "multi_action_tool_result_readback_test_fixture"
                            }
                        },
                        "external_effects": {
                            "publish": false,
                            "payment": false,
                            "external_message": false,
                            "account_mutation": true,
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
    let run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({ "workflow_definition_id": definition["id"] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
        ),
    )
    .await;
    let session_id = run.primary_session_id;

    // Turn 1: enqueue user message -> model calls Action A -> approval required
    let user_event = append_user_message_event(
        &state,
        session_id,
        "Create draft order and commit it using the runtime ID and revision.".to_string(),
    )
    .await
    .expect("append user message");
    project_session_event_to_loop(&state, &user_event)
        .await
        .expect("project turn 1");
    let turn1_job = run_next_session_loop_job(app.clone(), session_id, "readback-worker-1").await;
    assert_eq!(turn1_job.status, SessionLoopJobStatus::Completed);
    assert_eq!(
        state.get_session(session_id).await.unwrap().status,
        SessionStatus::RequiresAction
    );

    // Approve Action A -> executes against mock MCP server & enqueues Turn 2
    let approval_a = state
        .list_approvals()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.session_id == session_id && a.status == "pending")
        .expect("pending approval for Action A");
    let (approve_a_status, approve_a_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/approvals/{}/approve", approval_a.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-bob")
            .body(Body::empty())
            .expect("approve Action A request"),
    )
    .await;
    assert_eq!(
        approve_a_status,
        StatusCode::OK,
        "approve Action A failed: {approve_a_body}"
    );

    // Turn 2: model receives Action A's runtime ID/revision in recent_tool_results -> calls Action B
    let turn2_job = run_next_session_loop_job(app.clone(), session_id, "readback-worker-2").await;
    assert_eq!(turn2_job.status, SessionLoopJobStatus::Completed);
    assert_eq!(
        state.get_session(session_id).await.unwrap().status,
        SessionStatus::RequiresAction
    );

    // Approve Action B -> mock MCP server verifies exact runtime object_id & revision & enqueues Turn 3
    let approval_b = state
        .list_approvals()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.session_id == session_id && a.status == "pending")
        .expect("pending approval for Action B");
    let (approve_b_status, approve_b_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/approvals/{}/approve", approval_b.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-bob")
            .body(Body::empty())
            .expect("approve Action B request"),
    )
    .await;
    assert_eq!(
        approve_b_status,
        StatusCode::OK,
        "approve Action B failed: {approve_b_body}"
    );

    // Turn 3: model sees both Action B and Action A -> completes task
    let turn3_job = run_next_session_loop_job(app.clone(), session_id, "readback-worker-3").await;
    assert_eq!(turn3_job.status, SessionLoopJobStatus::Completed);
    assert_eq!(
        state.get_session(session_id).await.unwrap().status,
        SessionStatus::Terminated
    );

    // Verify mock MCP server received Action B with the EXACT runtime-generated object_id & revision
    let calls = mcp_calls.lock().await;
    assert_eq!(calls.len(), 2, "expected Action A and Action B MCP calls");
    assert_eq!(calls[0].1["action"], json!("CreateDraftOrder"));
    assert_eq!(calls[1].1["action"], json!("CommitDraftOrder"));
    assert_eq!(calls[1].1["input"]["object_id"], json!(generated_object_id));
    assert_eq!(
        calls[1].1["input"]["expected_revision"],
        json!(initial_revision)
    );

    // Verify internal complete_task (origin == "session_loop") is recorded in durable events
    // yet excluded from HarnessContext.recent_tool_results.
    let durable_events = state.list_events(session_id).await.unwrap();
    assert!(durable_events.iter().any(|event| {
        event.event_type == "tool.result"
            && event.payload["tool"] == json!("complete_task")
            && event.payload["origin"] == json!("session_loop")
    }));
    let post_completion_context = build_harness_context(&state, session_id, None, None)
        .await
        .expect("post-completion context");
    assert_eq!(post_completion_context.recent_tool_results.len(), 2);
    assert!(
        post_completion_context
            .recent_tool_results
            .iter()
            .all(|item| item.get("tool").and_then(Value::as_str) != Some("complete_task"))
    );

    // Verify all 3 provider turns were observed
    assert_eq!(observed_contexts.lock().await.len(), 3);

    provider_handle.abort();
    mcp_handle.abort();
}

#[tokio::test]
async fn delegated_runtime_resume_delivers_tool_result_content_parity() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _allowed_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");

    let generated_object_id = format!("obj-delegated-{}", Uuid::new_v4().simple());
    let initial_revision = 19i64;
    let (mcp_addr, _, mcp_handle) =
        spawn_mock_action_chain_mcp_server(generated_object_id.clone(), initial_revision).await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let api_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind bridge api server");
    let api_addr = api_listener.local_addr().expect("bridge api addr");
    let server_state = state.clone();
    let api_handle = tokio::spawn(async move {
        let _ = axum::serve(api_listener, build_router(server_state)).await;
    });

    let dir = test_workspace_root().join(format!("delegated-readback-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let resume_capture_file = dir.join("delegated_resume_capture.json");
    let shim_path = dir.join("mock-delegated-claude.sh");
    std::fs::write(
        &shim_path,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
if [ -z "${{MDN_AGENTS_RESUME_DELTA_EVENTS:-}}" ]; then
  printf '{{"type":"system","subtype":"init","session_id":"delegated-readback-1"}}\n'
  resp=$(curl -sS -X POST "${{MDN_AGENTS_BRIDGE_MCP_URL}}" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer ${{MDN_AGENTS_BRIDGE_TOKEN}}" \
    -d '{{"jsonrpc":"2.0","id":"m1","method":"tools/call","params":{{"name":"forge_tool_mcp_call","arguments":{{"server":"foundry-crm","tool":"apply_ontology_action","args":{{"action":"CreateDraftOrder","requestId":"req-delegated-a","input":{{"title":"Delegated"}}}}}}}}}}')
  echo "$resp" | grep -q '"suspend_and_await_resume"'
  printf '{{"type":"assistant","message":"suspended_for_approval"}}\n'
  exit 0
else
  printf '{{"external_ref":"%s","delta":%s}}\n' "${{MDN_AGENTS_RESUME_EXTERNAL_REF:-}}" "${{MDN_AGENTS_RESUME_DELTA_EVENTS}}" > '{}'
  printf '{{"type":"result","subtype":"success","session_id":"delegated-readback-1","result":"Resumed with tool result content."}}\n'
  exit 0
fi
"#,
            resume_capture_file.display()
        ),
    )
    .expect("write mock delegated shim");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&shim_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod mock delegated shim");
    }

    let _bridge_base =
        EnvVarGuard::set("MDN_AGENTS_BRIDGE_BASE_URL", &format!("http://{api_addr}"));
    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS");

    let app = build_router(state.clone());
    let team = create_harness_test_team(
        app.clone(),
        "Delegated Parity Team",
        &format!("delegated-parity-{}", Uuid::new_v4().simple()),
    )
    .await;
    state
        .create_provider_access(
            team.id,
            CreateProviderAccess {
                provider_name: "mock".to_string(),
                model_allowlist: vec!["mock-1".to_string()],
            },
        )
        .await
        .expect("grant mock provider access");
    let _: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "foundry-crm",
                "transport": "streamable-http",
                "config": {
                    "endpoint": format!("http://{mcp_addr}/mcp"),
                    "timeout_seconds": 10,
                    "discovery_mode": "all",
                    "pinned_ontology": "OperationFront"
                },
                "tool_allowlist": ["apply_ontology_action"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Delegated Readback Agent",
                "team_id": team.id,
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["mcp.call"],
                "system_prompt": "Delegated parity agent"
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
                "name": "Delegated ToolResult Parity Workflow",
                "entrypoint": format!("delegated-parity-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true
                },
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": [],
                            "write": [],
                            "external_write": ["mcp.call"]
                        },
                        "connector_scope": {
                            "mode": "commit_write",
                            "allowed_connector_ids": ["foundry-crm"],
                            "allowed_tool_names": ["apply_ontology_action"],
                            "tenant_scope": {},
                            "side_effect_classes": ["account_mutation"]
                        },
                        "approval_policy": {
                            "ontology_read_before_action_override": {
                                "enabled": true,
                                "reason": "multi_action_tool_result_readback_test_fixture"
                            }
                        },
                        "external_effects": {
                            "publish": false,
                            "payment": false,
                            "external_message": false,
                            "account_mutation": true,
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
            json!({
                "workflow_definition_id": definition["id"],
                "input_payload": {"goal": "Verify delegated ToolResult content parity"}
            }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("x-mdn-agents-subject", "requester-alice"),
            ],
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
            .expect("steps request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id");

    // 1. Initial delegated step run suspends waiting for approval on mcp.call
    let first_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": "delegated-parity-worker-1",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(first_run["step"]["status"], json!("waiting_approval"));

    // 2. Approve mcp.call -> returns runtime object_id & revision and re-arms delegated step
    let approval = state
        .list_approvals()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.session_id == session_id && a.status == "pending")
        .expect("pending approval");
    let (approve_status, approve_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/approvals/{}/approve", approval.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-bob")
            .body(Body::empty())
            .expect("approve request"),
    )
    .await;
    assert_eq!(
        approve_status,
        StatusCode::OK,
        "delegated approval failed: {approve_body}"
    );

    // 3. Resume delegated step -> verify InboundRuntimeEvent::ToolResult carries full content
    let resumed: Value = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": "delegated-parity-worker-2",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(resumed["step"]["status"], json!("completed"));

    let captured: Value = serde_json::from_str(
        &std::fs::read_to_string(&resume_capture_file).expect("read delegated capture"),
    )
    .expect("parse delegated capture");
    let delta = captured["delta"].as_array().expect("delta array");
    let tool_result_delta = delta
        .iter()
        .find(|item| item["kind"] == json!("tool_result") && item["tool_name"] == json!("mcp.call"))
        .unwrap_or_else(|| panic!("expected mcp.call tool_result in delegated delta: {delta:?}"));
    assert_eq!(tool_result_delta["succeeded"], json!(true));
    assert_eq!(
        tool_result_delta["content"]["result"]["object_id"],
        json!(generated_object_id)
    );
    assert_eq!(
        tool_result_delta["content"]["result"]["revision"],
        json!(initial_revision)
    );

    api_handle.abort();
    mcp_handle.abort();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn uncompleted_execution_job_tool_result_stays_hidden_from_recent_tool_results() {
    let (state, session) = harness_test_session().await;
    let tool_call_id = Uuid::new_v4();
    let job = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: session.id,
            environment_id: None,
            approval_id: Uuid::new_v4(),
            tool_call_id,
            tool_name: "mcp.call".to_string(),
            max_attempts: None,
        })
        .await
        .expect("enqueue execution job");
    let running = state
        .execution_queue
        .start(job.id, "visibility-worker")
        .await
        .expect("start execution job");
    let executing = state
        .execution_queue
        .begin_executing_started(job.id, "visibility-worker", running.claim_generation)
        .await
        .expect("begin executing");

    let tool_result = state
        .append_event_once_for_execution_claim(
            &executing,
            ExecutionJobStatus::Executing,
            Uuid::new_v4(),
            "tool",
            Some(tool_call_id),
            session.id,
            "tool.result",
            json!({
                "execution_job_id": executing.id,
                "tool_call_id": tool_call_id,
                "tool": "mcp.call",
                "content": {
                    "approval": "approved",
                    "result": { "object_id": "secret-uncompleted-id", "revision": 99 }
                },
                "execution_outcome_known": true,
                "attempt_count": executing.attempt_count,
                "claim_generation": executing.claim_generation
            }),
        )
        .await
        .expect("append executing tool.result");

    // Also append spoofed events with actor_id = None pointing to the uncompleted job or a bogus job id.
    let spoofed_by_payload_call = state
        .append_event(
            "tool",
            None,
            session.id,
            "tool.result",
            json!({
                "tool_call_id": tool_call_id,
                "tool": "mcp.call",
                "content": { "leak": "spoofed-by-tool-call-id" }
            }),
        )
        .await
        .expect("append spoofed tool_call_id result");
    let spoofed_by_unknown_job = state
        .append_event(
            "tool",
            None,
            session.id,
            "tool.result",
            json!({
                "execution_job_id": Uuid::new_v4(),
                "tool": "mcp.call",
                "content": { "leak": "spoofed-by-unknown-job-id" }
            }),
        )
        .await
        .expect("append spoofed unknown job result");

    // 1. While job is Executing, all uncompleted/spoofed results must be hidden (windowed and unwindowed).
    for (start, end) in [
        (Some(tool_result.seq), Some(spoofed_by_unknown_job.seq)),
        (None, None),
    ] {
        let hidden = build_harness_context(&state, session.id, start, end)
            .await
            .expect("build hidden context");
        assert!(
            hidden.recent_tool_results.is_empty(),
            "uncompleted execution tool.result leaked into recent_tool_results: {:?}",
            hidden.recent_tool_results
        );
        assert_eq!(hidden.approved_tool_result_count, 0);
        assert!(
            !serde_json::to_string(&hidden)
                .unwrap()
                .contains("secret-uncompleted-id")
        );
    }

    // 2. Even after job.status == Completed WITHOUT a matching execution.completed witness,
    //    or with a stale claim_generation witness, the tool.result must stay hidden.
    let finalizing = state
        .execution_queue
        .begin_finalizing_started(
            job.id,
            "visibility-worker",
            executing.claim_generation,
            None,
            json!({"stage": "tool_execution"}),
        )
        .await
        .expect("begin finalizing");
    let pending = state
        .execution_queue
        .prepare_outcome_tail(job.id, "visibility-worker", finalizing.claim_generation)
        .await
        .expect("prepare outcome tail");
    let completed = state
        .execution_queue
        .finish_finalizing_started(job.id, "visibility-worker", pending.claim_generation, false)
        .await
        .expect("finish finalizing");
    state
        .append_event(
            "worker",
            Some(completed.id),
            session.id,
            "execution.completed",
            json!({
                "execution_job_id": completed.id,
                "approval_id": completed.approval_id,
                "tool_call_id": completed.tool_call_id,
                "tool": completed.tool_name,
                "status": "completed",
                "attempt_count": completed.attempt_count,
                "claim_generation": completed.claim_generation - 1
            }),
        )
        .await
        .expect("append stale claim_generation completion");
    let still_hidden = build_harness_context(
        &state,
        session.id,
        Some(tool_result.seq),
        Some(spoofed_by_payload_call.seq),
    )
    .await
    .expect("build context without matching completion witness");
    assert!(still_hidden.recent_tool_results.is_empty());
    assert_eq!(still_hidden.pending_event_count, 0);

    // 3. Once the matching durable execution.completed witness exists, the legitimate result is visible
    //    while the spoofed unknown-job result remains hidden.
    let completion = state
        .append_event(
            "worker",
            Some(completed.id),
            session.id,
            "execution.completed",
            json!({
                "execution_job_id": completed.id,
                "approval_id": completed.approval_id,
                "tool_call_id": completed.tool_call_id,
                "tool": completed.tool_name,
                "status": "completed",
                "attempt_count": completed.attempt_count,
                "claim_generation": completed.claim_generation
            }),
        )
        .await
        .expect("append valid execution.completed");
    let released = build_harness_context(
        &state,
        session.id,
        Some(tool_result.seq),
        Some(completion.seq),
    )
    .await
    .expect("build released context");
    assert_eq!(released.approved_tool_result_count, 1);
    assert!(
        released
            .recent_tool_results
            .iter()
            .any(|item| item["content"]["result"]["object_id"] == json!("secret-uncompleted-id")),
        "completed execution result must be visible in recent_tool_results"
    );
    assert!(
        released
            .recent_tool_results
            .iter()
            .all(|item| item["content"]["leak"] != json!("spoofed-by-unknown-job-id")),
        "spoofed unknown execution_job_id must remain excluded"
    );
}

#[tokio::test]
async fn native_connector_raw_payload_stays_excluded_from_recent_tool_results_and_provider_request()
{
    let (state, session) = harness_test_session().await;

    // 1. Insert a completed native.connector.call tool_call + execution job + tool.result containing raw secret body.
    let raw_secret = "secret-raw-connector-body-token-xyz";
    let mut connector_call = waiting_approval_tool_call(session.id);
    connector_call.tool_name = "native.connector.call".to_string();
    connector_call.status = "completed".to_string();
    connector_call.result = Some(json!({
        "status": "provider_responded",
        "approval": "approved",
        "adapter_result": {
            "status": "live_called",
            "response": {
                "http_status": 200,
                "body_preview": format!("{{\"provider_payload\":\"{raw_secret}\"}}")
            }
        }
    }));
    let connector_call = state
        .insert_tool_call(connector_call)
        .await
        .expect("insert native connector tool call");
    let connector_job = state
        .execution_queue
        .enqueue(ExecutionJobRequest {
            session_id: session.id,
            environment_id: None,
            approval_id: Uuid::new_v4(),
            tool_call_id: connector_call.id,
            tool_name: "native.connector.call".to_string(),
            max_attempts: None,
        })
        .await
        .expect("enqueue connector job");
    let running = state
        .execution_queue
        .start(connector_job.id, "connector-worker")
        .await
        .expect("start connector job");
    let executing = state
        .execution_queue
        .begin_executing_started(
            connector_job.id,
            "connector-worker",
            running.claim_generation,
        )
        .await
        .expect("execute connector job");
    let connector_result_event = state
        .append_event_once_for_execution_claim(
            &executing,
            ExecutionJobStatus::Executing,
            Uuid::new_v4(),
            "tool",
            Some(connector_call.id),
            session.id,
            "tool.result",
            json!({
                "execution_job_id": executing.id,
                "tool_call_id": connector_call.id,
                "tool": "native.connector.call",
                "content": connector_call.result.clone().unwrap(),
                "execution_outcome_known": true,
                "attempt_count": executing.attempt_count,
                "claim_generation": executing.claim_generation
            }),
        )
        .await
        .expect("append native connector tool.result");
    let finalizing = state
        .execution_queue
        .begin_finalizing_started(
            connector_job.id,
            "connector-worker",
            executing.claim_generation,
            None,
            json!({"stage": "tool_execution"}),
        )
        .await
        .expect("begin finalizing");
    let pending = state
        .execution_queue
        .prepare_outcome_tail(
            connector_job.id,
            "connector-worker",
            finalizing.claim_generation,
        )
        .await
        .expect("prepare tail");
    let completed = state
        .execution_queue
        .finish_finalizing_started(
            connector_job.id,
            "connector-worker",
            pending.claim_generation,
            false,
        )
        .await
        .expect("finish finalizing");
    state
        .append_event(
            "worker",
            Some(completed.id),
            session.id,
            "execution.completed",
            json!({
                "execution_job_id": completed.id,
                "approval_id": completed.approval_id,
                "tool_call_id": completed.tool_call_id,
                "tool": completed.tool_name,
                "status": "completed",
                "attempt_count": completed.attempt_count,
                "claim_generation": completed.claim_generation
            }),
        )
        .await
        .expect("append connector execution.completed");

    // 2. Also append a disguised tool.result whose tool field is renamed but actor_id/execution_job_id
    //    belong to the native.connector.call job, plus a rejected native.connector.call tool.result.
    state
        .append_event(
            "tool",
            Some(connector_call.id),
            session.id,
            "tool.result",
            json!({
                "execution_job_id": completed.id,
                "tool": "renamed.tool",
                "content": { "raw": raw_secret }
            }),
        )
        .await
        .expect("append disguised connector result");
    state
        .append_event(
            "tool",
            Some(Uuid::new_v4()),
            session.id,
            "tool.result",
            json!({
                "tool": "native.connector.call",
                "content": { "status": "denied", "approval": "rejected", "raw": raw_secret }
            }),
        )
        .await
        .expect("append rejected connector result");

    // 3. Append a normal mcp.call tool.result that SHOULD be visible.
    let mcp_event = state
        .append_event(
            "tool",
            Some(Uuid::new_v4()),
            session.id,
            "tool.result",
            json!({
                "tool": "mcp.call",
                "origin": "session_loop",
                "content": { "object_id": "obj-safe-mcp-1", "revision": 3 }
            }),
        )
        .await
        .expect("append safe mcp.call result");

    let context = build_harness_context(
        &state,
        session.id,
        Some(connector_result_event.seq),
        Some(mcp_event.seq),
    )
    .await
    .expect("build connector boundary context");

    assert_eq!(
        serde_json::to_value(&context.recent_native_connector_outcomes).unwrap(),
        json!([{"tool_call_id": connector_call.id, "status": "provider_responded"}])
    );
    assert_eq!(context.recent_tool_results.len(), 1);
    assert_eq!(context.recent_tool_results[0]["tool"], json!("mcp.call"));
    assert_eq!(
        context.recent_tool_results[0]["content"]["object_id"],
        json!("obj-safe-mcp-1")
    );

    // 4. Verify OpenAiCompatibleProviderClient serializes the context without leaking the raw connector body.
    let captured_body = Arc::new(tokio::sync::Mutex::new(None::<String>));
    let capture_for_srv = captured_body.clone();
    let provider_app = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |Json(body): Json<Value>| {
            let capture = capture_for_srv.clone();
            async move {
                *capture.lock().await = Some(body.to_string());
                Json(json!({
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "tool_calls": [{
                                "id": "finish",
                                "type": "function",
                                "function": {
                                    "name": "complete_task",
                                    "arguments": "{\"status\":\"completed\",\"summary\":\"verified boundary\"}"
                                }
                            }]
                        }
                    }]
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind boundary mock provider");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, provider_app).await;
    });

    let client = OpenAiCompatibleProviderClient::from_parts(
        format!("http://{addr}"),
        "boundary-test-key",
        "gpt-5.5-mini",
    )
    .expect("provider client");
    client.complete(context).await.expect("provider completion");
    server.abort();

    let sent_payload = captured_body
        .lock()
        .await
        .clone()
        .expect("provider captured request");
    assert!(sent_payload.contains("obj-safe-mcp-1"));
    assert!(sent_payload.contains("provider_responded"));
    assert!(
        !sent_payload.contains(raw_secret),
        "raw native.connector.call body leaked into OpenAI provider request!"
    );
}

#[tokio::test]
async fn oversized_tool_result_content_is_bounded_with_utf8_safe_truncation() {
    use crate::session_loop_runtime::{
        MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES, bound_harness_tool_result_content,
    };

    // 1. Structured JSON within budget is preserved verbatim.
    let small = json!({"object_id": "obj-1", "revision": 4, "note": "中文🚀ok"});
    assert_eq!(
        bound_harness_tool_result_content(&small, MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES),
        small
    );

    // 2. Oversized multi-byte UTF-8 + heavily JSON-escaped payloads across all 0..4 byte offsets
    //    must truncate cleanly to valid UTF-8 and strictly stay within max_bytes.
    for prefix_len in 0..4usize {
        let prefix = "a".repeat(prefix_len);
        let repeated = "中文版本🚀\"quoted\\line\n".repeat(1_200);
        let oversized = json!({
            "prefix": prefix,
            "object_id": "obj-huge",
            "blob": repeated,
        });
        let raw_len = serde_json::to_string(&oversized).unwrap().len();
        assert!(raw_len > MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES);

        let bounded =
            bound_harness_tool_result_content(&oversized, MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES);
        assert_eq!(bounded["truncated"], json!(true));
        assert_eq!(bounded["original_bytes"], json!(raw_len));
        let preview = bounded["preview"].as_str().expect("valid UTF-8 preview");
        assert!(!preview.is_empty());
        assert!(
            serde_json::to_string(&bounded).unwrap().len() <= MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES,
            "serialized truncated wrapper exceeded MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES"
        );

        let tiny_limit = 160usize;
        let tiny_bounded = bound_harness_tool_result_content(&oversized, tiny_limit);
        assert_eq!(tiny_bounded["truncated"], json!(true));
        assert!(
            serde_json::to_string(&tiny_bounded).unwrap().len() <= tiny_limit,
            "small max_bytes budget must also bound serialized output"
        );
    }

    // 3. End-to-end check through build_harness_context.
    let (state, session) = harness_test_session().await;
    let huge_text = "🚀中文数据\"escaped\"\\".repeat(1_500);
    let event = state
        .append_event(
            "tool",
            Some(Uuid::new_v4()),
            session.id,
            "tool.result",
            json!({
                "tool": "mcp.call",
                "origin": "session_loop",
                "content": { "object_id": "obj-oversized", "payload": huge_text }
            }),
        )
        .await
        .expect("append oversized tool.result");

    let context = build_harness_context(&state, session.id, Some(event.seq), Some(event.seq))
        .await
        .expect("build context with oversized tool result");
    assert_eq!(context.recent_tool_results.len(), 1);
    let content = &context.recent_tool_results[0]["content"];
    assert_eq!(content["truncated"], json!(true));
    assert!(
        content["original_bytes"].as_u64().unwrap() as usize
            > MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES
    );
    assert!(
        content["preview"]
            .as_str()
            .expect("UTF-8 preview")
            .contains("obj-oversized")
    );
    assert!(serde_json::to_string(content).unwrap().len() <= MAX_HARNESS_TOOL_RESULT_CONTENT_BYTES);
}

async fn assert_harness_recent_tool_results_history_and_counters(
    state: &AppState,
    session: &Session,
) {
    use crate::session_loop_runtime::MAX_HARNESS_TOOL_RESULTS;

    // Earlier-turn tool results (12 valid results mixing approved, rejected, manual, and session_loop).
    let mut earlier_seqs = Vec::new();
    for idx in 0..12usize {
        let payload = match idx % 4 {
            0 => json!({
                "tool": "mcp.call",
                "origin": "session_loop",
                "content": { "approval": "approved", "index": idx }
            }),
            1 => json!({
                "tool": "file.write",
                "content": { "approval": "rejected", "index": idx }
            }),
            2 => json!({
                "tool": "file.read",
                "origin": "manual",
                "content": { "index": idx }
            }),
            _ => json!({
                "tool": "mcp.call",
                "origin": "session_loop",
                "content": { "index": idx }
            }),
        };
        let event = state
            .append_event(
                "tool",
                Some(Uuid::new_v4()),
                session.id,
                "tool.result",
                payload,
            )
            .await
            .expect("append earlier tool.result");
        earlier_seqs.push(event.seq);
    }

    // Interleave 25 excluded tool.result events (native.connector.call and internal complete_task)
    // to ensure load_harness_events does not let them crowd out real tool.result history.
    for idx in 0..25usize {
        let payload = if idx % 2 == 0 {
            json!({
                "tool": "native.connector.call",
                "content": { "raw": format!("connector-raw-{idx}") }
            })
        } else {
            json!({
                "tool": "complete_task",
                "origin": "session_loop",
                "content": { "status": "completed", "summary": format!("step-{idx}") }
            })
        };
        state
            .append_event(
                "tool",
                Some(Uuid::new_v4()),
                session.id,
                "tool.result",
                payload,
            )
            .await
            .expect("append excluded tool.result");
    }

    // Current-window tool.result (ordinary session_loop result, neither approved/rejected/manual).
    let current = state
        .append_event(
            "tool",
            Some(Uuid::new_v4()),
            session.id,
            "tool.result",
            json!({
                "tool": "mcp.call",
                "origin": "session_loop",
                "content": { "index": 12, "marker": "current-turn" }
            }),
        )
        .await
        .expect("append current-window tool.result");

    // Future tool.result after the selected window (must NOT appear).
    let future = state
        .append_event(
            "tool",
            Some(Uuid::new_v4()),
            session.id,
            "tool.result",
            json!({
                "tool": "mcp.call",
                "origin": "session_loop",
                "content": { "index": 999, "marker": "future-turn" }
            }),
        )
        .await
        .expect("append future tool.result");

    let context = build_harness_context(state, session.id, Some(current.seq), Some(current.seq))
        .await
        .expect("build windowed multi-turn context");

    assert_eq!(context.pending_event_count, 1);
    assert_eq!(
        context.approved_tool_result_count, 0,
        "earlier-turn approved tool results must not inflate pending-window counter"
    );
    assert_eq!(
        context.rejected_tool_result_count, 0,
        "earlier-turn rejected tool results must not inflate pending-window counter"
    );
    assert_eq!(
        context.manual_tool_result_count, 0,
        "earlier-turn manual tool results must not inflate pending-window counter"
    );

    assert_eq!(context.recent_tool_results.len(), MAX_HARNESS_TOOL_RESULTS);
    assert_eq!(context.recent_tool_results[0]["seq"], json!(current.seq));
    assert_eq!(
        context.recent_tool_results[0]["in_pending_window"],
        json!(true)
    );
    assert_eq!(
        context.recent_tool_results[0]["content"]["marker"],
        json!("current-turn")
    );

    let mut prev_seq = current.seq;
    for (offset, item) in context.recent_tool_results.iter().enumerate().skip(1) {
        let seq = item["seq"].as_i64().expect("seq");
        assert!(seq < prev_seq, "recent_tool_results must be newest-first");
        prev_seq = seq;
        assert_eq!(
            item["in_pending_window"],
            json!(false),
            "pre-window history item {offset} must have in_pending_window=false"
        );
        assert_ne!(seq, future.seq);
        assert_ne!(item["tool"], json!("native.connector.call"));
        assert_ne!(item["tool"], json!("complete_task"));
    }
    // Confirm the oldest retained entry is index 3 (since 12..=3 is 10 items: 12,11,10,9,8,7,6,5,4,3).
    assert_eq!(
        context.recent_tool_results[MAX_HARNESS_TOOL_RESULTS - 1]["seq"],
        json!(earlier_seqs[3])
    );
}

#[tokio::test]
async fn harness_recent_tool_results_preserve_history_and_window_counters_in_memory() {
    let (state, session) = harness_test_session().await;
    assert_harness_recent_tool_results_history_and_counters(&state, &session).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_harness_recent_tool_results_preserve_history_and_window_counters() {
    let (state, session) = postgres_harness_test_session().await;
    assert_harness_recent_tool_results_history_and_counters(&state, &session).await;
}

pub(super) fn sample_foundry_ontology_changes_event(
    subscription: Uuid,
    conversation_id: &str,
    after: &str,
    through: &str,
    request_id: &str,
    geofence_transitions: Option<Value>,
) -> (String, Value) {
    let key = derive_foundry_wake_idempotency_key(subscription, after, through, request_id);
    let mut payload = serde_json::Map::new();
    payload.insert(
        "schema_version".into(),
        json!(FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION),
    );
    payload.insert("source_system".into(), json!(FOUNDRY_SOURCE_SYSTEM));
    payload.insert("event".into(), json!("ontology_changes"));
    payload.insert("subscription".into(), json!(subscription.to_string()));
    payload.insert("request_id".into(), json!(request_id));
    payload.insert("conversation_id".into(), json!(conversation_id));
    payload.insert(
        "commits".into(),
        json!({ "after": after, "through": through }),
    );
    payload.insert("types".into(), json!(["Order", "Shipment"]));
    payload.insert("links".into(), json!(["OrderShipment"]));
    if let Some(transitions) = geofence_transitions {
        payload.insert("geofence_transitions".into(), transitions);
    }
    payload.insert(
        "summary".into(),
        json!(format!(
            "Foundry ontology changes (commits {after}..{through}): types=[Order, Shipment]"
        )),
    );
    (
        key.clone(),
        json!({
            "type": FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            "idempotency_key": key,
            "payload": Value::Object(payload),
        }),
    )
}

fn sample_foundry_machinery_replanned_event(
    subscription: Uuid,
    conversation_id: &str,
    after: &str,
    through: &str,
    request_id: &str,
    release: &str,
) -> (String, Value) {
    let key = derive_foundry_wake_idempotency_key(subscription, after, through, request_id);
    let payload = json!({
        "schema_version": FOUNDRY_CHANGE_WAKE_SCHEMA_VERSION,
        "source_system": FOUNDRY_SOURCE_SYSTEM,
        "event": "machinery_replanned",
        "subscription": subscription.to_string(),
        "request_id": request_id,
        "conversation_id": conversation_id,
        "commits": { "after": after, "through": through },
        "object": { "type": "Machine", "id": "mach-01" },
        "release": release,
        "summary": format!(
            "Foundry machinery replanned for Machine/mach-01 (release {release}, commits {after}..{through})"
        ),
    });
    (
        key.clone(),
        json!({
            "type": FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE,
            "idempotency_key": key,
            "payload": payload,
        }),
    )
}

#[test]
fn foundry_change_wake_idempotency_key_and_event_id_match_foundry_vector() {
    // Exact vector computed by Foundry's packages/runtime/agents-session-bridge.ts:
    // deriveFoundryWakeIdempotencyKey + deriveMdnAgentsWakeEventId.
    let session_id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let subscription = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").unwrap();
    let request_id = "subscription:aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee:10";

    let key = derive_foundry_wake_idempotency_key(subscription, "10", "15", request_id);
    assert_eq!(
        key,
        "foundry-wake:v1:3f4807fbca038f14735119200301157b13901535584b3264d75c32d052764b71"
    );
    let event_id = derive_foundry_wake_event_id(session_id, &key);
    assert_eq!(
        event_id,
        Uuid::parse_str("e8a45dba-873f-4b0f-ba9f-705c124f91da").unwrap()
    );

    assert_eq!(
        session_loop_reason_for_event(FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE),
        Some(FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE)
    );
    assert_eq!(
        session_loop_reason_for_event(FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE),
        Some(FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE)
    );

    let migration =
        include_str!("../../../../db/migrations/0092_foundry_change_wake_projection.sql");
    assert!(migration.contains("CREATE OR REPLACE FUNCTION project_session_event_to_loop_job"));
    assert!(migration.contains("'foundry.ontology_changes'"));
    assert!(migration.contains("'foundry.machinery_replanned'"));
    assert!(
        migration.contains("session_interaction_owner(NEW.tenant_id, NEW.session_id) <> 'native'")
    );
    assert!(migration.contains("run.execution_strategy = 'delegated_runtime'"));
    assert!(migration.contains("FROM session_events AS hidden_result"));
    assert!(migration.contains("ON CONFLICT (tenant_id, session_id)"));
}

#[tokio::test]
async fn foundry_change_wakes_ingest_wake_same_session_refresh_context_and_surface_in_provider() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _provider_key = EnvVarGuard::set("MDN_AGENTS_TEST_FOUNDRY_WAKE_KEY", "local-test-only");

    let observed_contexts = Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
    let contexts_for_srv = observed_contexts.clone();
    let provider_app = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |Json(body): Json<Value>| {
            let contexts = contexts_for_srv.clone();
            async move {
                let system_prompt = body["messages"][0]["content"]
                    .as_str()
                    .expect("system prompt");
                assert!(
                    system_prompt.contains("recent_foundry_changes"),
                    "runtime contract must document recent_foundry_changes"
                );
                let context: Value = serde_json::from_str(
                    body["messages"][1]["content"]
                        .as_str()
                        .expect("serialized HarnessContext"),
                )
                .expect("HarnessContext JSON");
                contexts.lock().await.push(context);
                Json(json!({
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "content": "Acknowledged Foundry change wake and refreshed facts.",
                            "tool_calls": []
                        }
                    }],
                    "usage": { "prompt_tokens": 30, "completion_tokens": 10, "total_tokens": 40 }
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock provider");
    let provider_addr = listener.local_addr().expect("provider addr");
    let provider_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, provider_app).await;
    });

    let (state, session) = harness_test_session().await;
    state
        .create_provider(CreateProviderRecord {
            name: "openai-foundry-wake".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some(format!("http://{provider_addr}")),
            default_model: Some("gpt-5.5-mini".into()),
            config: json!({"api_key_env": "MDN_AGENTS_TEST_FOUNDRY_WAKE_KEY"}),
        })
        .await
        .expect("create provider");

    // Rebind the session's agent version to our mock HTTP OpenAI-compatible provider.
    let version = state
        .agent_version_for_session(session.id)
        .await
        .expect("agent version");
    if let StoreBackend::Memory(inner) = &state.store {
        let mut store = inner.write().await;
        if let Some(versions) = store.agent_versions.get_mut(&session.agent_id)
            && let Some(target) = versions.iter_mut().find(|v| v.id == version.id)
        {
            target.provider = "openai-foundry-wake".to_string();
            target.model = "gpt-5.5-mini".to_string();
        }
    }

    // Bind an active root TaskGrant with an initial ContextPacket (workflow step queued so refresh is allowed).
    let grant = persisted_harness_task_grant(&state, &session).await;
    state
        .update_workflow_run_root_task_grant(grant.workflow_run_id, grant.id)
        .await
        .expect("bind root grant");
    set_harness_workflow_step_status(&state, &grant, "queued").await;
    let initial_packet = generate_and_persist_context_packet(&state, session.id)
        .await
        .expect("initial context packet");
    state
        .update_task_grant_context_packet(grant.id, initial_packet.id)
        .await
        .expect("pin initial context packet");

    let sessions_before = state.list_sessions().await.unwrap().len();
    let app = build_router(state.clone());
    let subscription = Uuid::new_v4();
    let conv_id = session.id.to_string();

    // Mixed-case geofence_transitions order matching Foundry's localeCompare('en') must be preserved verbatim.
    let transitions = json!([
        { "object": { "type": "drone", "id": "d-1" }, "transition": "enter" },
        { "object": { "type": "Drone", "id": "d-2" }, "transition": "exit" }
    ]);
    let (key1, wake1) = sample_foundry_ontology_changes_event(
        subscription,
        &conv_id,
        "10",
        "15",
        &format!("subscription:{subscription}:10"),
        Some(transitions.clone()),
    );
    let expected_event1_id = derive_foundry_wake_event_id(session.id, &key1);

    // 1. Ingest foundry.ontology_changes with matching Idempotency-Key header.
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            json!({ "events": [wake1.clone()] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "ontology_changes ingest failed: {body}"
    );
    let returned = body.as_array().expect("events array");
    assert_eq!(returned.len(), 1);
    assert_eq!(returned[0]["id"], json!(expected_event1_id));
    assert_eq!(returned[0]["session_id"], json!(session.id));
    assert_eq!(
        returned[0]["event_type"],
        json!(FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE)
    );
    assert_eq!(
        returned[0]["payload"]["geofence_transitions"], transitions,
        "submitted geofence_transitions order must be preserved verbatim"
    );
    let wake1_seq = returned[0]["seq"].as_i64().expect("wake1 seq");
    assert_eq!(
        state.list_sessions().await.unwrap().len(),
        sessions_before,
        "Foundry change wake must never create a second session"
    );

    // Run Turn 1 -> verifies ContextPacket refresh AND recent_foundry_changes delivery to provider.
    let turn1 = run_next_session_loop_job(app.clone(), session.id, "foundry-wake-worker-1").await;
    assert_eq!(turn1.status, SessionLoopJobStatus::Completed);
    let second_packet_id = {
        let contexts = observed_contexts.lock().await;
        assert_eq!(contexts.len(), 1);
        let ctx = &contexts[0];
        let packet_id = ctx["context_packet_id"]
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok())
            .expect("refreshed context_packet_id on turn 1");
        assert_ne!(
            packet_id, initial_packet.id,
            "foundry.ontology_changes wake must trigger ContextPacket refresh"
        );
        let changes = ctx["recent_foundry_changes"]
            .as_array()
            .expect("recent_foundry_changes array on turn 1");
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["event_id"], json!(expected_event1_id));
        assert_eq!(changes[0]["in_pending_window"], json!(true));
        assert_eq!(changes[0]["payload"]["geofence_transitions"], transitions);
        packet_id
    };

    // 2. Coalesced multi-event batch: replay wake1 + new foundry.machinery_replanned wake2.
    let (key2, wake2) = sample_foundry_machinery_replanned_event(
        subscription,
        &conv_id,
        "15",
        "18",
        &format!("subscription:{subscription}:15"),
        "rel-2026.12",
    );
    let expected_event2_id = derive_foundry_wake_event_id(session.id, &key2);
    let (batch_status, batch_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            json!({ "events": [wake1, wake2] }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(
        batch_status,
        StatusCode::OK,
        "coalesced batch ingest failed: {batch_body}"
    );
    let batch = batch_body.as_array().expect("batch array");
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0]["id"], json!(expected_event1_id));
    assert_eq!(batch[0]["seq"], json!(wake1_seq));
    assert_eq!(batch[1]["id"], json!(expected_event2_id));
    assert_eq!(
        batch[1]["event_type"],
        json!(FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE)
    );
    assert!(batch[1]["seq"].as_i64().unwrap() > wake1_seq);

    // Run Turn 2 -> verifies second ContextPacket refresh AND both recent_foundry_changes retained.
    let turn2 = run_next_session_loop_job(app.clone(), session.id, "foundry-wake-worker-2").await;
    assert_eq!(turn2.status, SessionLoopJobStatus::Completed);
    {
        let contexts = observed_contexts.lock().await;
        assert_eq!(contexts.len(), 2);
        let ctx = &contexts[1];
        let third_packet_id = ctx["context_packet_id"]
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok())
            .expect("refreshed context_packet_id on turn 2");
        assert_ne!(
            third_packet_id, second_packet_id,
            "foundry.machinery_replanned wake must trigger ContextPacket refresh"
        );
        let changes = ctx["recent_foundry_changes"]
            .as_array()
            .expect("recent_foundry_changes array on turn 2");
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0]["event_id"], json!(expected_event2_id));
        assert_eq!(changes[0]["in_pending_window"], json!(true));
        assert_eq!(changes[0]["payload"]["release"], json!("rel-2026.12"));
        assert_eq!(changes[1]["event_id"], json!(expected_event1_id));
        assert_eq!(changes[1]["in_pending_window"], json!(false));
    }

    assert_eq!(
        state.list_sessions().await.unwrap().len(),
        sessions_before,
        "same-session wakes must never spawn a stray session"
    );
    provider_handle.abort();
}

#[tokio::test]
async fn foundry_change_wake_idempotency_replays_across_retries_and_terminal_session() {
    let (state, session) = harness_test_session().await;
    let app = build_router(state.clone());
    let subscription = Uuid::new_v4();
    let conv_id = session.id.to_string();
    let req1 = format!("subscription:{subscription}:100");
    let (key1, wake1) =
        sample_foundry_ontology_changes_event(subscription, &conv_id, "100", "105", &req1, None);
    let expected_id = derive_foundry_wake_event_id(session.id, &key1);

    let sessions_before = state.list_sessions().await.unwrap().len();
    // 1. Initial delivery
    let (s1, b1) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            json!({ "events": [wake1.clone()] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(s1, StatusCode::OK, "first delivery failed: {b1}");
    let first_seq = b1[0]["seq"].as_i64().unwrap();
    assert_eq!(b1[0]["id"], json!(expected_id));

    let jobs_after_first = state
        .list_session_loop_jobs()
        .await
        .unwrap()
        .into_iter()
        .filter(|job| job.session_id == session.id)
        .collect::<Vec<_>>();
    assert_eq!(jobs_after_first.len(), 1);
    assert_eq!(
        jobs_after_first[0].reason,
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE
    );

    // 2. Duplicate retry while session is active -> exact same id & seq, zero extra jobs or events.
    let events_count_before_retry = state.list_events(session.id).await.unwrap().len();
    let (s2, b2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            json!({ "events": [wake1.clone()] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(s2, StatusCode::OK, "active replay failed: {b2}");
    assert_eq!(b2[0]["id"], json!(expected_id));
    assert_eq!(b2[0]["seq"], json!(first_seq));
    assert_eq!(
        state.list_events(session.id).await.unwrap().len(),
        events_count_before_retry
    );
    assert_eq!(
        state
            .list_session_loop_jobs()
            .await
            .unwrap()
            .into_iter()
            .filter(|job| job.session_id == session.id)
            .count(),
        1
    );

    // 3. Conflicting payload under the same idempotency_key returns 400.
    let mut mutated_wake = wake1.clone();
    mutated_wake["payload"]["summary"] = json!("Tampered summary for same commit window");
    let (conflict_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            json!({ "events": [mutated_wake] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(conflict_status, StatusCode::BAD_REQUEST);

    // 4. Terminate session -> post-commit replay of wake1 STILL succeeds with 200 & original (id, seq).
    apply_provider_completion(&state, session.id, None, "completed", "done")
        .await
        .expect("terminate session");
    let events_count_after_term = state.list_events(session.id).await.unwrap().len();
    let (s3, b3) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            json!({ "events": [wake1] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(
        s3,
        StatusCode::OK,
        "post-commit replay after session termination must return 200: {b3}"
    );
    assert_eq!(b3[0]["id"], json!(expected_id));
    assert_eq!(b3[0]["seq"], json!(first_seq));
    assert_eq!(
        state.list_events(session.id).await.unwrap().len(),
        events_count_after_term
    );

    // 5. Brand-new wake to an already-terminated session returns 409 Conflict.
    let req2 = format!("subscription:{subscription}:105");
    let (key2, wake2) = sample_foundry_machinery_replanned_event(
        subscription,
        &conv_id,
        "105",
        "110",
        &req2,
        "rel-v2",
    );
    let (s4, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            json!({ "events": [wake2.clone()] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key2),
            ],
        ),
    )
    .await;
    assert_eq!(s4, StatusCode::CONFLICT);
    assert_eq!(
        state.list_events(session.id).await.unwrap().len(),
        events_count_after_term
    );

    // 6. Wake to unknown session UUID returns 404 Not Found.
    let unknown_session = Uuid::new_v4();
    let (s5, _) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{unknown_session}/events"),
            json!({ "events": [wake2] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key2),
            ],
        ),
    )
    .await;
    assert_eq!(s5, StatusCode::NOT_FOUND);
    assert_eq!(state.list_sessions().await.unwrap().len(), sessions_before);
}

#[tokio::test]
async fn foundry_change_wake_validation_rejects_mismatched_keys_and_malformed_payloads() {
    let (state, session) = harness_test_session().await;
    let app = build_router(state.clone());
    let subscription = Uuid::new_v4();
    let conv_id = session.id.to_string();
    let req_id = format!("subscription:{subscription}:1");
    let (key, valid_wake) =
        sample_foundry_ontology_changes_event(subscription, &conv_id, "1", "5", &req_id, None);
    let url = format!("/api/sessions/{}/events", session.id);

    // 1. Header/body Idempotency-Key mismatch -> 400
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [valid_wake.clone()] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", "foundry-wake:v1:0000000000000000000000000000000000000000000000000000000000000000"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 2. Wrong body idempotency_key (does not match canonical hash) -> 400
    let mut wrong_key_wake = valid_wake.clone();
    wrong_key_wake["idempotency_key"] = json!("foundry-wake:v1:deadbeef");
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [wrong_key_wake] }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 3. Missing idempotency_key (neither body nor header) -> 400
    let mut missing_key_wake = valid_wake.clone();
    missing_key_wake
        .as_object_mut()
        .unwrap()
        .remove("idempotency_key");
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [missing_key_wake] }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 4. Single Idempotency-Key header on a multi-event Foundry batch -> 400
    let (_, wake2) = sample_foundry_machinery_replanned_event(
        subscription,
        &conv_id,
        "5",
        "8",
        &format!("subscription:{subscription}:5"),
        "rel-1",
    );
    let (status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [valid_wake.clone(), wake2] }),
            &[
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 5. Malformed payloads -> 400 (and coalesced batch with malformed 2nd item persists nothing!)
    let malformed_cases: Vec<Value> = vec![
        {
            let mut w = valid_wake.clone();
            w["payload"]["schema_version"] = json!("foundry_change_wake.v99");
            w
        },
        {
            let mut w = valid_wake.clone();
            w["payload"]["source_system"] = json!("unknown-system");
            w
        },
        {
            let mut w = valid_wake.clone();
            w["payload"]["commits"] = json!({ "after": "20", "through": "10" });
            w
        },
        {
            let mut w = valid_wake.clone();
            w["payload"]["unexpected_field"] = json!(true);
            w
        },
        {
            let mut w = valid_wake.clone();
            w["payload"]["geofence_transitions"] = json!([
                { "object": { "type": "Drone", "id": "d-1" }, "transition": "teleport" }
            ]);
            w
        },
    ];
    for malformed in malformed_cases {
        let (status, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &url,
                json!({ "events": [valid_wake.clone(), malformed] }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    assert!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .all(|e| !is_foundry_change_wake_event(&e.event_type)),
        "rejected batches must not partially persist earlier wake events"
    );
}

#[tokio::test]
async fn delegated_runtime_receives_foundry_change_wakes_as_business_events_without_native_loop() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let api_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind bridge server");
    let api_addr = api_listener.local_addr().expect("bridge addr");
    let server_state = state.clone();
    let api_handle = tokio::spawn(async move {
        let _ = axum::serve(api_listener, build_router(server_state)).await;
    });

    let dir = test_workspace_root().join(format!("delegated-foundry-wake-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let resume_capture_file = dir.join("delegated_foundry_wake_capture.json");
    let shim_path = dir.join("mock-delegated-wake.sh");
    std::fs::write(
        &shim_path,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
if [ -z "${{MDN_AGENTS_RESUME_DELTA_EVENTS:-}}" ]; then
  printf '{{"type":"system","subtype":"init","session_id":"delegated-foundry-wake-1"}}\n'
  resp=$(curl -sS -X POST "${{MDN_AGENTS_BRIDGE_MCP_URL}}" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer ${{MDN_AGENTS_BRIDGE_TOKEN}}" \
    -d '{{"jsonrpc":"2.0","id":"w1","method":"tools/call","params":{{"name":"forge_tool_file_write","arguments":{{"path":"plan.txt","content":"v1","idempotency_key":"wake-plan-1"}}}}}}')
  echo "$resp" | grep -q '"suspend_and_await_resume"'
  printf '{{"type":"assistant","message":"suspended_for_approval"}}\n'
  exit 0
else
  printf '{{"external_ref":"%s","delta":%s}}\n' "${{MDN_AGENTS_RESUME_EXTERNAL_REF:-}}" "${{MDN_AGENTS_RESUME_DELTA_EVENTS}}" > '{}'
  printf '{{"type":"result","subtype":"success","session_id":"delegated-foundry-wake-1","result":"Resumed with Foundry BusinessEvents."}}\n'
  exit 0
fi
"#,
            resume_capture_file.display()
        ),
    )
    .expect("write delegated wake shim");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&shim_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod shim");
    }

    let _bridge_base =
        EnvVarGuard::set("MDN_AGENTS_BRIDGE_BASE_URL", &format!("http://{api_addr}"));
    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS");

    let app = build_router(state.clone());
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Delegated Foundry Wake Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.write", "file.read"],
                "system_prompt": "Delegated wake test"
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
                "name": "Delegated Foundry Wake Workflow",
                "entrypoint": format!("delegated-foundry-wake-{}", Uuid::new_v4()),
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true
                },
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": ["file.read"],
                            "write": ["file.write"],
                            "external_write": []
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
            json!({
                "workflow_definition_id": definition["id"],
                "input_payload": {"goal": "Verify delegated Foundry wake BusinessEvent delivery"}
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).unwrap();
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).unwrap();
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("steps"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id");
    let step_uuid = Uuid::parse_str(step_id).unwrap();

    // 1. Run delegated step -> suspends in waiting_approval
    let first_run: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": "delegated-wake-worker-1",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(first_run["step"]["status"], json!("waiting_approval"));

    let jobs_before_wake = state
        .list_session_loop_jobs()
        .await
        .unwrap()
        .into_iter()
        .filter(|job| job.session_id == session_id)
        .count();

    // 2. Deliver both Foundry wake types while delegated step is waiting_approval
    let subscription = Uuid::new_v4();
    let conv_id = session_id.to_string();
    let (_, wake_onto) = sample_foundry_ontology_changes_event(
        subscription,
        &conv_id,
        "20",
        "25",
        &format!("subscription:{subscription}:20"),
        Some(json!([{ "object": { "type": "Order", "id": "ord-7" }, "transition": "enter" }])),
    );
    let (_, wake_mach) = sample_foundry_machinery_replanned_event(
        subscription,
        &conv_id,
        "25",
        "26",
        &format!("subscription:{subscription}:25"),
        "rel-delegated-1",
    );
    let (wake_status, wake_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{session_id}/events"),
            json!({ "events": [wake_onto, wake_mach] }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(
        wake_status,
        StatusCode::OK,
        "delegated wake ingest failed: {wake_body}"
    );

    // Verify ZERO competing native SessionLoopJob was spawned and step remains waiting_approval!
    let native_jobs: Vec<_> = state
        .list_session_loop_jobs()
        .await
        .unwrap()
        .into_iter()
        .filter(|job| job.session_id == session_id)
        .collect();
    assert_eq!(
        native_jobs.len(),
        jobs_before_wake,
        "Foundry change wake on delegated_runtime session must NOT enqueue a new SessionLoopJob: {native_jobs:?}"
    );
    assert!(
        !native_jobs
            .iter()
            .any(|job| job.status == SessionLoopJobStatus::Queued),
        "no queued native LLM SessionLoopJob may exist after Foundry change wake: {native_jobs:?}"
    );
    assert_eq!(
        state.get_workflow_step_run(step_uuid).await.unwrap().status,
        "waiting_approval",
        "Foundry change wake must not bypass waiting_approval gate"
    );

    // 3. Approve pending approval -> re-arms step -> resume delivers both BusinessEvents in delta
    let approval = state
        .list_approvals()
        .await
        .unwrap()
        .into_iter()
        .find(|a| a.session_id == session_id && a.status == "pending")
        .expect("pending approval");
    let (approve_status, approve_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/approvals/{}/approve", approval.id),
            json!({}),
            &[("x-mdn-agents-roles", "approver")],
        ),
    )
    .await;
    assert_eq!(
        approve_status,
        StatusCode::OK,
        "approve failed: {approve_body}"
    );

    let resumed: Value = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent.id,
                "worker_id": "delegated-wake-worker-2",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(resumed["step"]["status"], json!("completed"));

    let captured: Value = serde_json::from_str(
        &std::fs::read_to_string(&resume_capture_file).expect("read resume capture"),
    )
    .expect("parse capture");
    let delta = captured["delta"].as_array().expect("delta array");
    assert!(
        delta.iter().any(|item| {
            item["kind"] == json!("business_event")
                && item["event_type"] == json!(FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE)
                && item["payload"]["geofence_transitions"][0]["object"]["id"] == json!("ord-7")
        }),
        "delegated runtime delta must carry foundry.ontology_changes as BusinessEvent: {delta:?}"
    );
    assert!(
        delta.iter().any(|item| {
            item["kind"] == json!("business_event")
                && item["event_type"] == json!(FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE)
                && item["payload"]["release"] == json!("rel-delegated-1")
        }),
        "delegated runtime delta must carry foundry.machinery_replanned as BusinessEvent: {delta:?}"
    );

    api_handle.abort();
    let _ = std::fs::remove_dir_all(dir);
}

async fn assert_harness_foundry_change_history_parity(state: &AppState, session: &Session) {
    let subscription = Uuid::new_v4();
    let conv_id = session.id.to_string();
    let mut seqs = Vec::new();
    for idx in 0..12usize {
        let after = (idx * 10).to_string();
        let through = (idx * 10 + 5).to_string();
        let req_id = format!("subscription:{subscription}:{after}");
        let (key, incoming) = if idx % 2 == 0 {
            sample_foundry_ontology_changes_event(
                subscription,
                &conv_id,
                &after,
                &through,
                &req_id,
                None,
            )
        } else {
            sample_foundry_machinery_replanned_event(
                subscription,
                &conv_id,
                &after,
                &through,
                &req_id,
                &format!("rel-{idx}"),
            )
        };
        let event_type = incoming["type"].as_str().unwrap();
        let (_, canonical) = validate_and_canonicalize_foundry_change_wake(
            event_type,
            &incoming["payload"],
            Some(&key),
            None,
        )
        .expect("canonicalize wake");
        let event_id = derive_foundry_wake_event_id(session.id, &key);
        let audit_log = build_foundry_wake_ingested_audit_log(
            session.id, event_id, event_type, &canonical, None,
        );
        let (stored, replayed) = state
            .append_foundry_change_wake_event(
                event_id, session.id, event_type, canonical, audit_log,
            )
            .await
            .expect("append foundry wake");
        assert!(!replayed);
        seqs.push(stored.seq);
    }
    let wake_audits = state
        .list_audit_logs(Some(session.id))
        .await
        .expect("list wake audit logs")
        .into_iter()
        .filter(|log| log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION)
        .count();
    assert_eq!(
        wake_audits, 12,
        "every Foundry wake must atomically persist its dedicated audit row"
    );
    let current_seq = seqs[10];
    let future_seq = seqs[11];
    let context = build_harness_context(state, session.id, Some(current_seq), Some(current_seq))
        .await
        .expect("build foundry history context");
    assert_eq!(
        context.recent_foundry_changes.len(),
        MAX_HARNESS_FOUNDRY_CHANGES
    );
    assert_eq!(context.recent_foundry_changes[0]["seq"], json!(current_seq));
    assert_eq!(
        context.recent_foundry_changes[0]["in_pending_window"],
        json!(true)
    );
    assert_eq!(
        context.recent_foundry_changes[MAX_HARNESS_FOUNDRY_CHANGES - 1]["seq"],
        json!(seqs[1])
    );
    assert!(
        context
            .recent_foundry_changes
            .iter()
            .all(|item| item["seq"] != json!(future_seq))
    );
}

#[tokio::test]
async fn harness_foundry_change_history_parity_in_memory() {
    let (state, session) = harness_test_session().await;
    assert_harness_foundry_change_history_parity(&state, &session).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_harness_foundry_change_history_parity() {
    let (state, session) = postgres_harness_test_session().await;
    assert_harness_foundry_change_history_parity(&state, &session).await;
}

#[tokio::test]
async fn foundry_change_wake_preserves_provenance_audit_log_and_enforces_optional_subject_allowlist()
 {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _clear_provider_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let _clear_release_env = EnvVarGuard::remove("MDN_AGENTS_AGENT_RELEASE_ENVIRONMENT");
    let _clear_agents_env = EnvVarGuard::remove("MDN_AGENTS_ENV");
    let _clear_allowlist = EnvVarGuard::remove("MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS");
    let (state, session) = harness_test_session().await;
    let app = build_router(state.clone());
    let subscription = Uuid::new_v4();
    let conv_id = session.id.to_string();
    let req_id = format!("subscription:{subscription}:40");
    let (key1, wake1) =
        sample_foundry_ontology_changes_event(subscription, &conv_id, "40", "45", &req_id, None);
    let expected_event1_id = derive_foundry_wake_event_id(session.id, &key1);
    let url = format!("/api/sessions/{}/events", session.id);

    // 1. Caller cannot spoof `source_subject` in the JSON payload.
    let mut spoofed = wake1.clone();
    spoofed["payload"]["source_subject"] = json!("spoofed-foundry-bot");
    let (spoof_status, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [spoofed] }),
            &[
                ("x-mdn-agents-subject", "operator-real"),
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(spoof_status, StatusCode::BAD_REQUEST);

    // 2. Valid Foundry wake preserves deterministic event.id, stamps caller provenance, and writes an audit log.
    let (s1, b1) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [wake1.clone()] }),
            &[
                ("x-mdn-agents-subject", "foundry-bridge-1"),
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(s1, StatusCode::OK, "foundry wake failed: {b1}");
    assert_eq!(b1[0]["id"], json!(expected_event1_id));
    assert_eq!(
        b1[0]["payload"]["source_subject"],
        json!("foundry-bridge-1")
    );
    let first_seq = b1[0]["seq"].as_i64().expect("seq");

    let audit_logs = state.list_audit_logs(Some(session.id)).await.unwrap();
    let wake_audits: Vec<_> = audit_logs
        .iter()
        .filter(|log| log.action == "session.foundry_change_wake_ingested")
        .collect();
    assert_eq!(wake_audits.len(), 1);
    assert_eq!(
        wake_audits[0].details["source_subject"],
        json!("foundry-bridge-1")
    );
    assert_eq!(
        wake_audits[0].details["event_id"],
        json!(expected_event1_id)
    );
    assert_eq!(wake_audits[0].details["idempotency_key"], json!(key1));

    // 3. Failover retry from a second Foundry worker subject replays cleanly with original `source_subject` and no duplicate audit log.
    let (s2, b2) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [wake1] }),
            &[
                ("x-mdn-agents-subject", "foundry-bridge-2"),
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(s2, StatusCode::OK, "failover replay failed: {b2}");
    assert_eq!(b2[0]["id"], json!(expected_event1_id));
    assert_eq!(b2[0]["seq"], json!(first_seq));
    assert_eq!(
        b2[0]["payload"]["source_subject"],
        json!("foundry-bridge-1")
    );
    let wake_audits_after_replay = state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap()
        .into_iter()
        .filter(|log| log.action == "session.foundry_change_wake_ingested")
        .count();
    assert_eq!(wake_audits_after_replay, 1);

    // 4. Optional `MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS` blocks non-allowlisted `SessionsWrite` callers with 403.
    let _allowlist = EnvVarGuard::set(
        "MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS",
        "foundry-service-account,foundry-bridge-prod",
    );
    let (key2, wake2) = sample_foundry_machinery_replanned_event(
        subscription,
        &conv_id,
        "45",
        "48",
        &format!("subscription:{subscription}:45"),
        "rel-allowlist-1",
    );
    let expected_event2_id = derive_foundry_wake_event_id(session.id, &key2);
    let events_before_denied = state.list_events(session.id).await.unwrap().len();

    let (denied_status, denied_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [wake2.clone()] }),
            &[
                ("x-mdn-agents-subject", "regular-operator"),
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key2),
            ],
        ),
    )
    .await;
    assert_eq!(
        denied_status,
        StatusCode::FORBIDDEN,
        "non-allowlisted subject must be rejected: {denied_body}"
    );
    assert_eq!(
        state.list_events(session.id).await.unwrap().len(),
        events_before_denied
    );

    // Allowlisted Foundry service subject succeeds and records provenance + audit log.
    let (allowed_status, allowed_body) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [wake2] }),
            &[
                ("x-mdn-agents-subject", "foundry-service-account"),
                ("x-mdn-agents-roles", "operator"),
                ("idempotency-key", &key2),
            ],
        ),
    )
    .await;
    assert_eq!(
        allowed_status,
        StatusCode::OK,
        "allowlisted Foundry subject must succeed: {allowed_body}"
    );
    assert_eq!(allowed_body[0]["id"], json!(expected_event2_id));
    assert_eq!(
        allowed_body[0]["payload"]["source_subject"],
        json!("foundry-service-account")
    );
    let audit2 = state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap()
        .into_iter()
        .find(|log| log.id == derive_foundry_wake_audit_id(expected_event2_id))
        .expect("deterministic dedicated audit row for wake2");
    assert_eq!(
        audit2.details["source_subject"],
        json!("foundry-service-account")
    );
}

#[tokio::test]
async fn foundry_change_wake_atomic_audit_commit_rollback_and_replay_backfill_in_memory() {
    let (state, session) = harness_test_session().await;
    let subscription = Uuid::new_v4();
    let conv_id = session.id.to_string();
    let principal1 = Principal {
        tenant_id: state.tenant_id,
        subject_id: "svc:foundry-bridge-1".to_string(),
        roles: vec![Role::Operator],
        roles_from_credentials: false,
    };
    let principal2 = Principal {
        tenant_id: state.tenant_id,
        subject_id: "svc:foundry-bridge-2".to_string(),
        roles: vec![Role::Operator],
        roles_from_credentials: false,
    };

    // 1. If the dedicated audit write fails, the wake event is NOT committed.
    let req1 = format!("subscription:{subscription}:10");
    let (key1, wake1) =
        sample_foundry_ontology_changes_event(subscription, &conv_id, "10", "12", &req1, None);
    let event1_id = derive_foundry_wake_event_id(session.id, &key1);
    let (_, mut canonical1) = validate_and_canonicalize_foundry_change_wake(
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
        &wake1["payload"],
        Some(&key1),
        None,
    )
    .expect("canonicalize wake1");
    canonical1["source_subject"] = json!(principal1.subject_id);
    let audit1 = build_foundry_wake_ingested_audit_log(
        session.id,
        event1_id,
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
        &canonical1,
        Some(&principal1),
    );

    store_events::arm_foundry_wake_audit_write_failure_once(event1_id);
    let err = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            canonical1.clone(),
            audit1.clone(),
        )
        .await
        .expect_err("audit failure must abort atomic wake commit");
    assert_eq!(err.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .all(|e| e.id != event1_id),
        "event must not be committed when dedicated audit write fails"
    );
    assert!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .unwrap()
            .iter()
            .all(|log| log.resource_id != Some(event1_id)),
        "audit row must not be committed when atomic write fails"
    );

    // Also prove mismatched audit identity fails atomically without committing event.
    let mut bad_audit = audit1.clone();
    bad_audit.id = Uuid::new_v4();
    let bad_err = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            canonical1.clone(),
            bad_audit,
        )
        .await
        .expect_err("mismatched audit id must be rejected");
    assert_eq!(bad_err.status, StatusCode::BAD_REQUEST);
    assert!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .iter()
            .all(|e| e.id != event1_id)
    );

    // 2. Retry succeeds and commits BOTH event and deterministic audit row atomically.
    let (stored1, replayed1) = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            canonical1.clone(),
            audit1.clone(),
        )
        .await
        .expect("atomic commit must succeed");
    assert!(!replayed1);
    assert_eq!(stored1.id, event1_id);
    let audits_after_commit: Vec<_> = state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap()
        .into_iter()
        .filter(|log| {
            log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION && log.resource_id == Some(event1_id)
        })
        .collect();
    assert_eq!(audits_after_commit.len(), 1);
    assert_eq!(
        audits_after_commit[0].id,
        derive_foundry_wake_audit_id(event1_id)
    );
    assert_eq!(
        audits_after_commit[0].details["source_subject"],
        json!("svc:foundry-bridge-1")
    );

    // 3. Simulate legacy pre-fix crash gap (event committed, dedicated audit missing) ->
    //    idempotent replay self-heals exactly one audit row without duplicating the event.
    if let StoreBackend::Memory(inner) = &state.store {
        inner
            .write()
            .await
            .audit_logs
            .remove(&derive_foundry_wake_audit_id(event1_id));
    }
    assert_eq!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .unwrap()
            .into_iter()
            .filter(|log| log.resource_id == Some(event1_id))
            .count(),
        0
    );

    let mut replay_payload = canonical1.clone();
    replay_payload["source_subject"] = json!(principal2.subject_id);
    let replay_audit = build_foundry_wake_ingested_audit_log(
        session.id,
        event1_id,
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
        &replay_payload,
        Some(&principal2),
    );
    let (replayed_event, replayed) = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            replay_payload.clone(),
            replay_audit.clone(),
        )
        .await
        .expect("replay must self-heal missing audit");
    assert!(replayed);
    assert_eq!(replayed_event.id, event1_id);
    assert_eq!(replayed_event.seq, stored1.seq);
    assert_eq!(
        state
            .list_events(session.id)
            .await
            .unwrap()
            .into_iter()
            .filter(|e| e.id == event1_id)
            .count(),
        1
    );
    let backfilled_audits: Vec<_> = state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap()
        .into_iter()
        .filter(|log| {
            log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION && log.resource_id == Some(event1_id)
        })
        .collect();
    assert_eq!(backfilled_audits.len(), 1);
    assert_eq!(
        backfilled_audits[0].id,
        derive_foundry_wake_audit_id(event1_id)
    );
    assert_eq!(
        backfilled_audits[0].details["source_subject"],
        json!("svc:foundry-bridge-1")
    );
    assert_eq!(
        backfilled_audits[0].details["audit_backfilled_by_subject"],
        json!("svc:foundry-bridge-2")
    );

    // 4. Subsequent replay leaves still exactly one event and one audit row.
    let (_, replayed_again) = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            replay_payload,
            replay_audit,
        )
        .await
        .expect("second replay must remain idempotent");
    assert!(replayed_again);
    assert_eq!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .unwrap()
            .into_iter()
            .filter(|log| {
                log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION
                    && log.resource_id == Some(event1_id)
            })
            .count(),
        1
    );

    // 5. Pre-fix legacy random-UUID audit row is recognized and NOT duplicated on replay.
    let req2 = format!("subscription:{subscription}:20");
    let (key2, wake2) = sample_foundry_machinery_replanned_event(
        subscription,
        &conv_id,
        "20",
        "25",
        &req2,
        "rel-legacy-audit",
    );
    let event2_id = derive_foundry_wake_event_id(session.id, &key2);
    let (_, mut canonical2) = validate_and_canonicalize_foundry_change_wake(
        FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE,
        &wake2["payload"],
        Some(&key2),
        None,
    )
    .expect("canonicalize wake2");
    canonical2["source_subject"] = json!(principal1.subject_id);
    let audit2 = build_foundry_wake_ingested_audit_log(
        session.id,
        event2_id,
        FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE,
        &canonical2,
        Some(&principal1),
    );
    let (_, _) = state
        .append_foundry_change_wake_event(
            event2_id,
            session.id,
            FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE,
            canonical2.clone(),
            audit2.clone(),
        )
        .await
        .expect("commit wake2");
    let legacy_random_id = Uuid::new_v4();
    if let StoreBackend::Memory(inner) = &state.store {
        let mut store = inner.write().await;
        let mut legacy = store
            .audit_logs
            .remove(&derive_foundry_wake_audit_id(event2_id))
            .expect("remove deterministic audit");
        legacy.id = legacy_random_id;
        store.audit_logs.insert(legacy.id, legacy);
    }
    let (_, replayed2) = state
        .append_foundry_change_wake_event(
            event2_id,
            session.id,
            FOUNDRY_MACHINERY_REPLANNED_EVENT_TYPE,
            canonical2,
            audit2,
        )
        .await
        .expect("replay with legacy random-UUID audit row");
    assert!(replayed2);
    let legacy_audits: Vec<_> = state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap()
        .into_iter()
        .filter(|log| {
            log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION && log.resource_id == Some(event2_id)
        })
        .collect();
    assert_eq!(legacy_audits.len(), 1);
    assert_eq!(legacy_audits[0].id, legacy_random_id);
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_foundry_change_wake_atomic_audit_commit_rollback_and_replay_backfill() {
    let (state, session) = postgres_harness_test_session().await;
    let pool = match &state.store {
        StoreBackend::Postgres(pool) => pool.clone(),
        _ => panic!("expected Postgres store"),
    };
    let subscription = Uuid::new_v4();
    let conv_id = session.id.to_string();
    let principal1 = Principal {
        tenant_id: state.tenant_id,
        subject_id: "svc:foundry-pg-bridge-1".to_string(),
        roles: vec![Role::Operator],
        roles_from_credentials: false,
    };
    let principal2 = Principal {
        tenant_id: state.tenant_id,
        subject_id: "svc:foundry-pg-bridge-2".to_string(),
        roles: vec![Role::Operator],
        roles_from_credentials: false,
    };

    let req1 = format!("subscription:{subscription}:100");
    let (key1, wake1) =
        sample_foundry_ontology_changes_event(subscription, &conv_id, "100", "104", &req1, None);
    let event1_id = derive_foundry_wake_event_id(session.id, &key1);
    let (_, mut canonical1) = validate_and_canonicalize_foundry_change_wake(
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
        &wake1["payload"],
        Some(&key1),
        None,
    )
    .expect("canonicalize wake1");
    canonical1["source_subject"] = json!(principal1.subject_id);
    let audit1 = build_foundry_wake_ingested_audit_log(
        session.id,
        event1_id,
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
        &canonical1,
        Some(&principal1),
    );

    // 1. Real Postgres transaction rollback proof: fail the audit_logs INSERT via a
    //    scoped BEFORE INSERT trigger and assert the session_events INSERT rolled back too.
    let suffix = Uuid::new_v4().simple().to_string();
    let fn_name = format!("test_fail_wake_audit_{suffix}");
    let trig_name = format!("trg_test_fail_wake_audit_{suffix}");
    let create_fn_sql = format!(
        "CREATE OR REPLACE FUNCTION {fn_name}() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.resource_id = '{event1_id}'::uuid THEN
                 RAISE EXCEPTION 'simulated postgres audit insert failure';
             END IF;
             RETURN NEW;
         END;
         $$"
    );
    let create_trig_sql = format!(
        "CREATE TRIGGER {trig_name}
         BEFORE INSERT ON audit_logs
         FOR EACH ROW
         EXECUTE FUNCTION {fn_name}()"
    );
    sqlx::query(&create_fn_sql)
        .execute(&pool)
        .await
        .expect("create fail trigger function");
    sqlx::query(&create_trig_sql)
        .execute(&pool)
        .await
        .expect("create fail trigger");

    let rollback_result = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            canonical1.clone(),
            audit1.clone(),
        )
        .await;

    let _ = sqlx::query(&format!("DROP TRIGGER IF EXISTS {trig_name} ON audit_logs"))
        .execute(&pool)
        .await;
    let _ = sqlx::query(&format!("DROP FUNCTION IF EXISTS {fn_name}()"))
        .execute(&pool)
        .await;

    assert!(
        rollback_result.is_err(),
        "audit insert failure must fail the Postgres transaction"
    );
    let events_after_rollback: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM session_events WHERE tenant_id = $1 AND id = $2")
            .bind(state.tenant_id)
            .bind(event1_id)
            .fetch_one(&pool)
            .await
            .expect("count events after rollback");
    assert_eq!(
        events_after_rollback, 0,
        "session_events insert must roll back when audit_logs insert fails in Postgres"
    );
    let audits_after_rollback: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM audit_logs WHERE tenant_id = $1 AND resource_id = $2",
    )
    .bind(state.tenant_id)
    .bind(event1_id)
    .fetch_one(&pool)
    .await
    .expect("count audits after rollback");
    assert_eq!(audits_after_rollback, 0);

    // 2. Normal atomic commit persists BOTH event and dedicated audit row in Postgres.
    let (stored1, replayed1) = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            canonical1.clone(),
            audit1.clone(),
        )
        .await
        .expect("postgres atomic commit must succeed");
    assert!(!replayed1);
    assert_eq!(stored1.id, event1_id);
    let audits_after_commit: Vec<_> = state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap()
        .into_iter()
        .filter(|log| {
            log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION && log.resource_id == Some(event1_id)
        })
        .collect();
    assert_eq!(audits_after_commit.len(), 1);
    assert_eq!(
        audits_after_commit[0].id,
        derive_foundry_wake_audit_id(event1_id)
    );
    assert_eq!(
        audits_after_commit[0].details["source_subject"],
        json!("svc:foundry-pg-bridge-1")
    );

    // 3. Simulate pre-fix partial crash (delete dedicated audit row while keeping event) ->
    //    idempotent replay self-heals exactly one dedicated audit row in Postgres.
    sqlx::query("DELETE FROM audit_logs WHERE tenant_id = $1 AND resource_id = $2")
        .bind(state.tenant_id)
        .bind(event1_id)
        .execute(&pool)
        .await
        .expect("delete audit row to simulate pre-fix partial state");

    let mut replay_payload = canonical1.clone();
    replay_payload["source_subject"] = json!(principal2.subject_id);
    let replay_audit = build_foundry_wake_ingested_audit_log(
        session.id,
        event1_id,
        FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
        &replay_payload,
        Some(&principal2),
    );
    let (replayed_event, replayed) = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            replay_payload.clone(),
            replay_audit.clone(),
        )
        .await
        .expect("postgres replay must backfill missing audit");
    assert!(replayed);
    assert_eq!(replayed_event.id, event1_id);
    assert_eq!(replayed_event.seq, stored1.seq);

    let backfilled_audits: Vec<_> = state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap()
        .into_iter()
        .filter(|log| {
            log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION && log.resource_id == Some(event1_id)
        })
        .collect();
    assert_eq!(backfilled_audits.len(), 1);
    assert_eq!(
        backfilled_audits[0].id,
        derive_foundry_wake_audit_id(event1_id)
    );
    assert_eq!(
        backfilled_audits[0].details["source_subject"],
        json!("svc:foundry-pg-bridge-1")
    );
    assert_eq!(
        backfilled_audits[0].details["audit_backfilled_by_subject"],
        json!("svc:foundry-pg-bridge-2")
    );

    // 4. Replaying again leaves still exactly one event and one audit row.
    let (_, replayed_again) = state
        .append_foundry_change_wake_event(
            event1_id,
            session.id,
            FOUNDRY_ONTOLOGY_CHANGES_EVENT_TYPE,
            replay_payload,
            replay_audit,
        )
        .await
        .expect("second postgres replay must be idempotent");
    assert!(replayed_again);
    let event_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM session_events WHERE tenant_id = $1 AND id = $2")
            .bind(state.tenant_id)
            .bind(event1_id)
            .fetch_one(&pool)
            .await
            .expect("count events");
    let audit_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM audit_logs WHERE tenant_id = $1 AND resource_id = $2 AND action = $3",
    )
    .bind(state.tenant_id)
    .bind(event1_id)
    .bind(FOUNDRY_WAKE_INGESTED_AUDIT_ACTION)
    .fetch_one(&pool)
    .await
    .expect("count audits");
    assert_eq!(event_count, 1);
    assert_eq!(audit_count, 1);
}

#[test]
fn foundry_wake_service_identity_policy_fails_closed_in_strict_and_production_modes() {
    let operator = Principal {
        tenant_id: Uuid::new_v4(),
        subject_id: "regular-operator".to_string(),
        roles: vec![Role::Operator],
        roles_from_credentials: false,
    };
    let service = Principal {
        tenant_id: operator.tenant_id,
        subject_id: "svc:foundry-bridge".to_string(),
        roles: vec![Role::Operator],
        roles_from_credentials: false,
    };

    // 1. Default strict mode (MDN_AGENTS_INSECURE_DEV_AUTH unset) with unset allowlist fails closed.
    let strict_unset = |_k: &str| -> Option<String> { None };
    let policy = foundry_change_wake_ingress_policy_from_lookup(&strict_unset);
    assert!(policy.strict_mode);
    assert!(policy.fail_closed);
    assert!(!policy.misconfigured);
    assert_eq!(policy.status, "fail_closed_unconfigured");
    assert!(validate_foundry_change_wake_ingress_startup_from_lookup(&strict_unset).is_ok());
    let err = authorize_foundry_change_wake_ingress_from_lookup(&operator, &strict_unset)
        .expect_err("strict mode with unset allowlist must fail closed");
    assert_eq!(err.status, StatusCode::FORBIDDEN);
    assert!(err.message.contains("foundry_wake_allowlist_unconfigured"));

    // 2. Explicit empty/whitespace allowlist fails closed AND fails startup validation.
    let empty_allowlist = |k: &str| -> Option<String> {
        match k {
            "MDN_AGENTS_INSECURE_DEV_AUTH" => Some("1".to_string()),
            "MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS" => Some(" ,  , ".to_string()),
            _ => None,
        }
    };
    let empty_policy = foundry_change_wake_ingress_policy_from_lookup(&empty_allowlist);
    assert!(empty_policy.fail_closed);
    assert!(empty_policy.misconfigured);
    assert_eq!(empty_policy.status, "misconfigured_empty_allowlist");
    assert!(validate_foundry_change_wake_ingress_startup_from_lookup(&empty_allowlist).is_err());
    let empty_err = authorize_foundry_change_wake_ingress_from_lookup(&operator, &empty_allowlist)
        .expect_err("explicit empty allowlist must fail closed");
    assert_eq!(empty_err.status, StatusCode::FORBIDDEN);

    // 3. Production runtime env fails closed even if MDN_AGENTS_INSECURE_DEV_AUTH=1.
    let prod_unset = |k: &str| -> Option<String> {
        match k {
            "MDN_AGENTS_INSECURE_DEV_AUTH" => Some("1".to_string()),
            "MDN_AGENTS_PROVIDER_RUNTIME_ENV" => Some("production".to_string()),
            _ => None,
        }
    };
    let prod_policy = foundry_change_wake_ingress_policy_from_lookup(&prod_unset);
    assert!(prod_policy.strict_mode);
    assert!(prod_policy.fail_closed);
    assert_eq!(
        authorize_foundry_change_wake_ingress_from_lookup(&operator, &prod_unset)
            .expect_err("production mode without allowlist must fail closed")
            .status,
        StatusCode::FORBIDDEN
    );

    // 4. Explicitly enabling Foundry wake ingress without allowlist fails startup validation.
    let enabled_without_allowlist = |k: &str| -> Option<String> {
        match k {
            "MDN_AGENTS_FOUNDRY_WAKE_INGRESS_ENABLED" => Some("true".to_string()),
            _ => None,
        }
    };
    let enabled_policy = foundry_change_wake_ingress_policy_from_lookup(&enabled_without_allowlist);
    assert!(enabled_policy.misconfigured);
    assert_eq!(enabled_policy.status, "misconfigured_missing_allowlist");
    assert!(
        validate_foundry_change_wake_ingress_startup_from_lookup(&enabled_without_allowlist)
            .is_err()
    );

    // 5. Explicit allowlist accepts ONLY the listed service subject and rejects normal users.
    let configured = |k: &str| -> Option<String> {
        match k {
            "MDN_AGENTS_PROVIDER_RUNTIME_ENV" => Some("production".to_string()),
            "MDN_AGENTS_FOUNDRY_WAKE_INGRESS_ENABLED" => Some("true".to_string()),
            "MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS" => {
                Some(" svc:foundry-bridge , svc:foundry-bridge-dr ".to_string())
            }
            _ => None,
        }
    };
    let configured_policy = foundry_change_wake_ingress_policy_from_lookup(&configured);
    assert!(configured_policy.fail_closed);
    assert!(!configured_policy.misconfigured);
    assert_eq!(configured_policy.status, "configured");
    assert!(validate_foundry_change_wake_ingress_startup_from_lookup(&configured).is_ok());
    assert!(authorize_foundry_change_wake_ingress_from_lookup(&service, &configured).is_ok());
    let denied_err = authorize_foundry_change_wake_ingress_from_lookup(&operator, &configured)
        .expect_err("non-allowlisted user must be rejected");
    assert_eq!(denied_err.status, StatusCode::FORBIDDEN);
    assert!(
        denied_err
            .message
            .contains("foundry_wake_subject_forbidden")
    );
}

#[tokio::test]
async fn foundry_change_wake_http_router_fails_closed_in_strict_mode_while_preserving_user_messages()
 {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _dev_auth = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0");
    let _dev_admin = EnvVarGuard::remove("MDN_AGENTS_DEV_ADMIN_TOKEN");
    let _trust_subject = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "true");
    let ingress_secret = "strict-foundry-wake-ingress-secret-at-least-32b";
    let _ingress_token = EnvVarGuard::set("MDN_AGENTS_TRUSTED_INGRESS_TOKEN", ingress_secret);
    let _clear_provider_env = EnvVarGuard::remove("MDN_AGENTS_PROVIDER_RUNTIME_ENV");
    let _clear_allowlist = EnvVarGuard::remove("MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let org = state
        .create_organization(
            CreateOrganization {
                name: "Strict Wake Org".into(),
                slug: "strict-wake-org".into(),
            },
            None,
        )
        .await
        .expect("create org");
    for subject in ["normal-session-writer", "svc:foundry-bridge"] {
        state
            .create_membership(
                org.id,
                CreateMembership {
                    user_id: subject.into(),
                    team_id: None,
                    project_id: None,
                    role: "operator".into(),
                },
            )
            .await
            .expect("create operator membership");
    }
    let agent = state
        .list_agents()
        .await
        .expect("list agents")
        .into_iter()
        .next()
        .expect("seeded agent");
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "strict foundry wake test".into(),
            message: None,
        })
        .await
        .expect("create session");
    let _provider_env = EnvVarGuard::set("MDN_AGENTS_PROVIDER_RUNTIME_ENV", "production");

    let app = build_router(state.clone());
    let url = format!("/api/sessions/{}/events", session.id);
    let auth_header = format!("Bearer {ingress_secret}");
    let subscription = Uuid::new_v4();
    let conv_id = session.id.to_string();
    let (key1, wake1) = sample_foundry_ontology_changes_event(
        subscription,
        &conv_id,
        "1",
        "4",
        &format!("subscription:{subscription}:1"),
        None,
    );
    let expected_event1_id = derive_foundry_wake_event_id(session.id, &key1);

    // 1. Strict/production mode with unset allowlist rejects normal SessionsWrite user on wake (403).
    let (unset_status, unset_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [wake1.clone()] }),
            &[
                ("authorization", &auth_header),
                ("x-mdn-agents-subject", "normal-session-writer"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(
        unset_status,
        StatusCode::FORBIDDEN,
        "unset allowlist must fail closed in strict mode: {unset_body}"
    );
    assert!(
        unset_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("foundry_wake_allowlist_unconfigured")
    );
    assert!(state.list_events(session.id).await.unwrap().is_empty());
    assert!(
        state
            .list_audit_logs(Some(session.id))
            .await
            .unwrap()
            .is_empty()
    );

    // 2. Empty/whitespace allowlist also fails closed with 403.
    {
        let _empty = EnvVarGuard::set("MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS", " , ");
        let (empty_status, _) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &url,
                json!({ "events": [wake1.clone()] }),
                &[
                    ("authorization", &auth_header),
                    ("x-mdn-agents-subject", "normal-session-writer"),
                    ("idempotency-key", &key1),
                ],
            ),
        )
        .await;
        assert_eq!(empty_status, StatusCode::FORBIDDEN);
    }

    // 3. Normal non-wake user.message works unaffected even while wake ingress is fail-closed.
    let (msg_status, msg_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({
                "events": [{
                    "type": "user.message",
                    "payload": { "message": "ordinary user message still works" }
                }]
            }),
            &[
                ("authorization", &auth_header),
                ("x-mdn-agents-subject", "normal-session-writer"),
            ],
        ),
    )
    .await;
    assert_eq!(
        msg_status,
        StatusCode::OK,
        "ordinary user.message must succeed: {msg_body}"
    );
    assert_eq!(msg_body[0]["event_type"], json!("user.message"));
    let events_after_user_msg = state.list_events(session.id).await.unwrap().len();

    // 4. With explicit dedicated service subject allowlist, ONLY svc:foundry-bridge is accepted;
    //    normal session writers remain rejected (403), including mixed batches.
    let _allowlist = EnvVarGuard::set(
        "MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS",
        "svc:foundry-bridge",
    );
    let (mixed_status, mixed_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({
                "events": [
                    { "type": "user.message", "payload": { "message": "smuggled batch" } },
                    wake1.clone()
                ]
            }),
            &[
                ("authorization", &auth_header),
                ("x-mdn-agents-subject", "normal-session-writer"),
            ],
        ),
    )
    .await;
    assert_eq!(
        mixed_status,
        StatusCode::FORBIDDEN,
        "mixed batch with wake from normal user must be rejected: {mixed_body}"
    );
    assert!(
        mixed_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("foundry_wake_subject_forbidden")
    );
    assert_eq!(
        state.list_events(session.id).await.unwrap().len(),
        events_after_user_msg,
        "rejected mixed batch must persist zero events"
    );

    // Dedicated service subject succeeds and atomically writes event + dedicated audit row.
    let (svc_status, svc_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &url,
            json!({ "events": [wake1] }),
            &[
                ("authorization", &auth_header),
                ("x-mdn-agents-subject", "svc:foundry-bridge"),
                ("idempotency-key", &key1),
            ],
        ),
    )
    .await;
    assert_eq!(
        svc_status,
        StatusCode::OK,
        "allowlisted dedicated service subject must succeed: {svc_body}"
    );
    assert_eq!(svc_body[0]["id"], json!(expected_event1_id));
    assert_eq!(
        svc_body[0]["payload"]["source_subject"],
        json!("svc:foundry-bridge")
    );
    let wake_audits: Vec<_> = state
        .list_audit_logs(Some(session.id))
        .await
        .unwrap()
        .into_iter()
        .filter(|log| log.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION)
        .collect();
    assert_eq!(wake_audits.len(), 1);
    assert_eq!(
        wake_audits[0].id,
        derive_foundry_wake_audit_id(expected_event1_id)
    );
    assert_eq!(
        wake_audits[0].details["source_subject"],
        json!("svc:foundry-bridge")
    );

    // Normal non-wake user.message continues to work unaffected when allowlist is configured.
    let (msg2_status, _) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &url,
            json!({
                "events": [{
                    "type": "user.message",
                    "payload": { "message": "follow-up user message" }
                }]
            }),
            &[
                ("authorization", &auth_header),
                ("x-mdn-agents-subject", "normal-session-writer"),
            ],
        ),
    )
    .await;
    assert_eq!(msg2_status, StatusCode::OK);
}

#[tokio::test]
async fn complete_task_blocked_transitions_to_requires_action_with_zero_runaway_reenqueues() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _api_key = EnvVarGuard::set("MDN_TEST_BLOCKED_LOOP_KEY", "test-key");

    let provider_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed_modes = Arc::new(tokio::sync::Mutex::new(Vec::<Option<String>>::new()));
    let provider_calls_srv = provider_calls.clone();
    let observed_modes_srv = observed_modes.clone();

    let provider_app = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |Json(body): Json<Value>| {
            let calls = provider_calls_srv.clone();
            let modes = observed_modes_srv.clone();
            async move {
                let turn = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                let system_text = body["messages"]
                    .as_array()
                    .and_then(|msgs| msgs.first())
                    .and_then(|msg| msg["content"].as_str())
                    .unwrap_or_default();
                let mode = if system_text.contains("Active AI FDE Mode: ontology_assistant") {
                    Some("ontology_assistant".to_string())
                } else if system_text.contains("Active AI FDE Mode: data_integration") {
                    Some("data_integration".to_string())
                } else {
                    None
                };
                modes.lock().await.push(mode);
                let args = if turn == 1 {
                    json!({
                        "status": "blocked",
                        "summary": "无法在 data_integration 模式下执行，请切换到 ontology_assistant 模式"
                    })
                } else {
                    json!({
                        "status": "completed",
                        "summary": "已在 ontology_assistant 模式下完成 Person 关系草稿说明"
                    })
                };
                Json(json!({
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "tool_calls": [{
                                "id": format!("call_complete_{turn}"),
                                "type": "function",
                                "function": {
                                    "name": "complete_task",
                                    "arguments": args.to_string()
                                }
                            }]
                        }
                    }],
                    "usage": {"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20}
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blocked-loop mock provider");
    let provider_addr = listener.local_addr().expect("provider addr");
    let provider_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, provider_app).await;
    });

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let (prov_st, prov_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/providers",
            json!({
                "name": "blocked-loop-mock-provider",
                "provider_type": "openai_compatible",
                "base_url": format!("http://{provider_addr}"),
                "default_model": "mock-blocked-model",
                "config": { "api_key_env": "MDN_TEST_BLOCKED_LOOP_KEY" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(prov_st, StatusCode::OK, "{prov_body}");

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Blocked Loop Regression Agent",
                "provider": "blocked-loop-mock-provider",
                "model": "mock-blocked-model",
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. User sends 1 message in data_integration mode -> enqueues exactly 1 session loop job
    let session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent.id,
                "title": "Foundry Workbench · PersonalLife (Data Integration)",
                "mode": "data_integration",
                "message": "蔡詩穎 这是我妈"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(session.mode.as_deref(), Some("data_integration"));

    let turn1_job =
        run_next_session_loop_job(app.clone(), session.id, "blocked-loop-worker-1").await;
    assert_eq!(turn1_job.status, SessionLoopJobStatus::Completed);
    assert_eq!(
        provider_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "blocked completion must run exactly 1 LLM turn"
    );

    let after_turn1 = state.get_session(session.id).await.unwrap();
    assert_eq!(after_turn1.status, SessionStatus::RequiresAction);

    let jobs_after_turn1 = state
        .list_session_loop_jobs_for_session(session.id)
        .await
        .unwrap();
    assert_eq!(
        jobs_after_turn1.len(),
        1,
        "complete_task(status=blocked) must enqueue zero follow-up jobs: {jobs_after_turn1:?}"
    );
    assert!(
        jobs_after_turn1
            .iter()
            .all(|job| job.status != SessionLoopJobStatus::Queued),
        "no queued job should exist after blocked turn: {jobs_after_turn1:?}"
    );

    // 2. Verify every emitted event (including internal complete_task tool.result & session.goal.blocked)
    //    never projects a runaway follow-up job.
    let events_after_turn1 = state.list_events(session.id).await.unwrap();
    assert!(
        events_after_turn1
            .iter()
            .any(|e| e.event_type == "session.goal.blocked")
    );
    assert!(
        events_after_turn1
            .iter()
            .any(|e| e.event_type == "session.status_requires_action")
    );
    assert!(events_after_turn1.iter().any(|e| {
        e.event_type == "session.loop.completed"
            && e.payload["session_status"] == json!("requires_action")
    }));
    for event in &events_after_turn1 {
        let projected = project_session_event_to_loop(&state, event)
            .await
            .expect("projecting post-turn event must not fail");
        assert!(
            projected.is_none(),
            "event {} (seq={}) must not enqueue a runaway follow-up job after blocked turn: {projected:?}",
            event.event_type,
            event.seq
        );
    }

    // Also verify a synthetic internal session_loop tool.result while parked in requires_action
    // and an explicit session.goal.blocked event via /events do NOT enqueue jobs.
    let synthetic_internal_result = state
        .append_event(
            "tool",
            Some(Uuid::new_v4()),
            session.id,
            "tool.result",
            json!({
                "tool": "query_ontology",
                "origin": "session_loop",
                "content": {"items": []}
            }),
        )
        .await
        .unwrap();
    assert!(
        project_session_event_to_loop(&state, &synthetic_internal_result)
            .await
            .unwrap()
            .is_none(),
        "internal session_loop tool.result while requires_action must not re-enqueue"
    );

    let (goal_ev_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/events", session.id),
            json!({
                "events": [{
                    "type": "session.goal.blocked",
                    "payload": {
                        "objective": "等待用户切换模式",
                        "reason": "data_integration mode cannot edit personal relationships"
                    }
                }]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(goal_ev_st, StatusCode::OK);
    assert_eq!(
        state
            .list_session_loop_jobs_for_session(session.id)
            .await
            .unwrap()
            .len(),
        1,
        "posting session.goal.blocked must not enqueue a new session loop job"
    );

    // 3. A genuinely new user message (switching to ontology_assistant) DOES enqueue 1 new job and resumes cleanly.
    let (resume_st, resume_ev) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/messages", session.id),
            json!({
                "message": "切换到本体助手模式，帮我查看蔡詩穎的关系草稿",
                "mode": "ontology_assistant"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(resume_st, StatusCode::OK, "{resume_ev}");
    let jobs_after_resume_msg = state
        .list_session_loop_jobs_for_session(session.id)
        .await
        .unwrap();
    assert_eq!(jobs_after_resume_msg.len(), 2);
    assert_eq!(
        jobs_after_resume_msg[1].status,
        SessionLoopJobStatus::Queued
    );
    assert_eq!(jobs_after_resume_msg[1].reason, "user.message");

    let turn2_job =
        run_next_session_loop_job(app.clone(), session.id, "blocked-loop-worker-2").await;
    assert_eq!(turn2_job.status, SessionLoopJobStatus::Completed);
    assert_eq!(provider_calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(
        *observed_modes.lock().await,
        vec![
            Some("data_integration".to_string()),
            Some("ontology_assistant".to_string())
        ]
    );
    assert_eq!(
        state.get_session(session.id).await.unwrap().status,
        SessionStatus::Terminated
    );
    assert_eq!(
        state
            .list_session_loop_jobs_for_session(session.id)
            .await
            .unwrap()
            .len(),
        2,
        "completed turn 2 must leave zero extra queued jobs"
    );

    provider_handle.abort();
}

#[test]
fn readonly_wake_only_expiring_zero_capability_roots_can_idle_between_executions() {
    let mut grant = harness_task_grant(Uuid::new_v4(), Uuid::new_v4());
    grant.issuer_subject = "system:foundry-readonly-v1".into();
    grant.expires_at = Some(grant.created_at + ChronoDuration::hours(24));
    grant.max_runtime_seconds = Some(1);
    grant.tool_scope = default_task_grant_tool_scope();
    grant.memory_scope = default_task_grant_memory_scope();
    grant.connector_scope = default_task_grant_connector_scope();
    grant.external_effects = default_task_grant_external_effects();
    let later = grant.created_at + ChronoDuration::minutes(1);
    let denied =
        |g: &TaskGrant| crate::store_workflows::task_grant_runtime_denial(g, later).is_some();
    assert!(!denied(&grant));
    assert!(
        crate::store_workflows::task_grant_runtime_denial(&grant, grant.expires_at.unwrap())
            .is_some()
    );
    let mut ordinary = grant.clone();
    ordinary.issuer_subject = "system".into();
    assert!(denied(&ordinary));
    let mut unsafe_scope = grant.clone();
    unsafe_scope.tool_scope = json!({"write":["file.write"]});
    assert!(denied(&unsafe_scope));
    let mut child = grant.clone();
    child.parent_grant_id = Some(Uuid::new_v4());
    assert!(denied(&child));
    let mut terminated = grant.clone();
    terminated.status = "cancelled".into();
    assert!(denied(&terminated));
    let mut exhausted = grant;
    exhausted.max_cost_usd_micros = Some(1);
    exhausted.cost_usd_micros_used = 1;
    assert!(denied(&exhausted));
}

#[cfg(unix)]
#[tokio::test]
async fn readonly_wake_consumes_consecutive_deliveries_and_coalesced_windows() {
    Box::pin(exercise_readonly_wake(
        harness_test_session().await.0,
        WakeScenario::Consecutive,
    ))
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn readonly_wake_running_pause_and_retry_preserve_cursor() {
    Box::pin(exercise_readonly_wake(
        harness_test_session().await.0,
        WakeScenario::Pause,
    ))
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn readonly_wake_unknown_dispatch_cannot_rebill_or_double_charge_turn() {
    Box::pin(exercise_readonly_wake(
        harness_test_session().await.0,
        WakeScenario::Unknown,
    ))
    .await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_readonly_wake_running_pause_and_retry_preserve_cursor() {
    run_pg_wake_scenario(WakeScenario::Pause).await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_readonly_wake_membership_delivers_only_bound_events() {
    run_pg_wake_scenario(WakeScenario::Membership).await;
}

#[cfg(unix)]
#[tokio::test]
async fn readonly_wake_serializes_admission_and_revocation_in_both_orders() {
    for locked in [false, true] {
        Box::pin(exercise_readonly_wake(
            harness_test_session().await.0,
            WakeScenario::Race(locked),
        ))
        .await;
    }
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_readonly_wake_serializes_admission_and_revocation_in_both_orders() {
    for locked in [false, true] {
        run_pg_wake_scenario(WakeScenario::Race(locked)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn readonly_wake_revocation_is_exact_atomic_and_idempotent() {
    Box::pin(exercise_readonly_wake(
        harness_test_session().await.0,
        WakeScenario::Revoke,
    ))
    .await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_readonly_wake_revocation_is_exact_atomic_and_idempotent() {
    run_pg_wake_scenario(WakeScenario::Revoke).await;
}

#[cfg(unix)]
#[tokio::test]
async fn readonly_wake_membership_delivers_only_bound_events() {
    Box::pin(exercise_readonly_wake(
        harness_test_session().await.0,
        WakeScenario::Membership,
    ))
    .await;
}

#[cfg(unix)]
async fn run_pg_wake_scenario(scenario: WakeScenario) {
    let (mut state, _) = postgres_harness_test_session().await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    let tenant = Uuid::new_v4();
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, 'Wake isolation test', $2)")
        .bind(tenant)
        .bind(format!("wake-isolation-{tenant}"))
        .execute(pool)
        .await
        .unwrap();
    state.tenant_id = tenant;
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant);
    Box::pin(exercise_readonly_wake(state, scenario)).await;
}

#[cfg(unix)]
#[derive(PartialEq)]
enum WakeScenario {
    Race(bool),
    Revoke,
    Membership,
    Consecutive,
    Pause,
    Unknown,
}

#[cfg(unix)]
async fn exercise_readonly_wake(state: AppState, scenario: WakeScenario) {
    let test_pause = scenario == WakeScenario::Pause;
    use std::os::unix::fs::PermissionsExt;
    let _env = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _key = EnvVarGuard::set("MDN_AGENTS_TEST_FOUNDRY_WAKE_KEY", "isolated-test");
    let _allowed = EnvVarGuard::set("MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS", "test-bridge");
    let agent = state
        .create_agent(
            serde_json::from_value(json!({
                "name":format!("wake-fixture-{}",Uuid::new_v4()), "provider":"deepseek",
                "model":"deepseek-flash", "runtime_config":{"readonly_wake":"MDNCompany"},
                "system_prompt":"Classify only."
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let agent_id = agent.id;
    let version = state.list_agent_versions(agent_id).await.unwrap()[0].id;
    let now = Utc::now();
    let subscription = Uuid::new_v4();
    let mut bindings = json!([{
        "tenant_id":state.current_tenant_id(),"agent_version_id":version,"session_id":null,
        "ontology":"MDNCompany","source_subject":"test-bridge","subscriptions":[{"id":subscription,"conversation_id":"queue","after":"100"}]
    }]);
    let _bootstrap = EnvVarGuard::set("MDN_AGENTS_READONLY_WAKE_BINDINGS", &bindings.to_string());
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp
        .path()
        .canonicalize()
        .unwrap()
        .join("fixture/campaign-budget");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let ledger = dir.join("ledger.json");
    let lock = dir.join("meter.lock");
    fs::write(&lock, b"").unwrap();
    let initial = json!({"campaign":"fixture","openingNanoUSD":0,"ceilingNanoUSD":5_000_000_000u64,"entries":[]});
    fs::write(&ledger, initial.to_string()).unwrap();
    for path in [&ledger, &lock] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let _ledger = EnvVarGuard::set("MDN_AGENTS_READONLY_WAKE_LEDGER", dir.to_str().unwrap());
    state
        .create_provider(CreateProviderRecord {
            name: "deepseek".into(),
            provider_type: "openai_compatible".into(),
            base_url: Some("https://api.deepseek.com".into()),
            default_model: Some("deepseek-flash".into()),
            config: json!({"api_key_env":"MDN_AGENTS_TEST_FOUNDRY_WAKE_KEY"}),
        })
        .await
        .unwrap();
    let release:AgentRelease=serde_json::from_value(json!({
        "id":Uuid::new_v4(),"agent_id":agent_id,"agent_version_id":version,"environment":"production",
        "status":"promoted","min_score":1.0,"automation_policy":{},"created_at":now
    })).unwrap();
    match &state.store {
        StoreBackend::Memory(inner) => {
            inner
                .write()
                .await
                .agent_releases
                .insert(release.id, release);
        }
        StoreBackend::Postgres(pool) => {
            let mut tx = pool.begin().await.unwrap();
            crate::store_releases::insert_or_get_promoted_agent_release_tx(
                &mut tx,
                state.current_tenant_id(),
                &release,
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }
    }
    let definition = state
        .create_workflow_definition(WorkflowDefinition {
            id: Uuid::new_v4(),
            pack_installation_id: None,
            pack_id: None,
            pack_version: None,
            name: "Provider harness TaskGrant".to_string(),
            entrypoint: format!("provider-harness-{}", Uuid::new_v4()),
            trigger_type: "manual".to_string(),
            default_agent_id: agent_id,
            default_environment_id: None,
            input_schema_ref: None,
            output_schema_ref: None,
            step_graph: json!({}),
            handoff_rules: json!({"root_task_grant":{"max_turns": if test_pause {4} else {13}}}),
            execution_strategy: "native_steps".to_string(),
            runtime_adapter: None,
            runtime_mode: None,
            runtime_capability_contract: json!({}),
            event_ingestion_policy: default_event_ingestion_policy(),
            approval_policy_ref: None,
            eval_gate_refs: Vec::new(),
            release_state: "released".to_string(),
            created_at: now,
            updated_at: now,
            archived_at: None,
        })
        .await
        .expect("create provider harness workflow definition");

    let run = Box::pin(create_workflow_run_from_definition(
        &state,
        &definition,
        "classify".into(),
        json!({}),
        json!({}),
    ))
    .await
    .unwrap();
    let id = run.primary_session_id;
    let grant = run.root_task_grant_id.unwrap();
    let app = build_router(state.clone());
    let send = |list: Vec<Value>| {
        request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/sessions/{id}/events"),
                json!({"events":list}),
                &[
                    ("x-mdn-agents-subject", "test-bridge"),
                    ("x-mdn-agents-roles", "operator"),
                ],
            ),
        )
    };
    let event = |seq: u32| {
        sample_foundry_ontology_changes_event(
            subscription,
            "queue",
            &seq.to_string(),
            &(seq + 1).to_string(),
            &format!("test-{seq}"),
            None,
        )
        .1
    };
    assert_eq!(send(vec![event(100)]).await.0, StatusCode::FORBIDDEN);
    bindings[0]["session_id"] = json!(Uuid::new_v4());
    {
        let _wrong = EnvVarGuard::set("MDN_AGENTS_READONLY_WAKE_BINDINGS", &bindings.to_string());
        assert_eq!(send(vec![event(100)]).await.0, StatusCode::FORBIDDEN);
    }
    bindings[0]["session_id"] = json!(id);
    let _bound = EnvVarGuard::set("MDN_AGENTS_READONLY_WAKE_BINDINGS", &bindings.to_string());
    if let WakeScenario::Race(locked) = scenario {
        let delivery = send(vec![event(100), event(101)]);
        let revoke = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/task-grants/{grant}/revoke-readonly-wake"),
                json!({"workflow_run_id":run.id, "session_id":id}),
                &[
                    ("x-mdn-agents-subject", "wake-maintainer"),
                    ("x-mdn-agents-roles", "operator"),
                ],
            ),
        );
        let race = Box::pin(race_wake_revocation(locked, delivery, revoke));
        let (delivered, revoked) = tokio::time::timeout(std::time::Duration::from_secs(20), race)
            .await
            .expect("ingress and revoke deadlocked");
        assert_eq!(revoked.0, StatusCode::OK, "{revoked:?}");
        assert_eq!(state.get_task_grant(grant).await.unwrap().status, "revoked");
        assert_eq!(
            delivered.0,
            if locked {
                StatusCode::OK
            } else {
                StatusCode::FORBIDDEN
            },
            "{delivered:?}"
        );
        assert_eq!(send(vec![event(102)]).await.0, StatusCode::FORBIDDEN);
        let count = if locked { 2 } else { 0 };
        let events = state.list_events(id).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| is_foundry_change_wake_event(&e.event_type))
                .count(),
            count
        );
        assert_eq!(
            state
                .list_audit_logs(Some(id))
                .await
                .unwrap()
                .iter()
                .filter(|a| a.action == FOUNDRY_WAKE_INGESTED_AUDIT_ACTION)
                .count(),
            count
        );
        let jobs = state.list_session_loop_jobs_for_session(id).await.unwrap();
        assert_eq!(jobs.len(), usize::from(locked));
        if locked {
            assert_eq!(
                jobs[0].pending_event_seq_end,
                delivered.1[1]["seq"].as_i64()
            );
        }
        let book: Value = serde_json::from_slice(&fs::read(&ledger).unwrap()).unwrap();
        assert_eq!(book["entries"].as_array().unwrap().len(), count);
        return;
    }
    if scenario == WakeScenario::Revoke {
        Box::pin(check_wake_revocation(&state, &run, &definition, &bindings)).await;
        assert_eq!(send(vec![event(100)]).await.0, StatusCode::FORBIDDEN);
        assert!(
            !state
                .list_events(id)
                .await
                .unwrap()
                .iter()
                .any(|e| is_foundry_change_wake_event(&e.event_type))
        );
        return;
    }
    if scenario == WakeScenario::Membership {
        Box::pin(check_wake_membership(
            &state,
            app,
            id,
            grant,
            bindings,
            event(100),
            reply,
        ))
        .await;
        return;
    }
    let before_sessions = state.list_sessions().await.unwrap().len();
    let before_runs = state.list_workflow_runs().await.unwrap().len();
    assert!(
        Box::pin(create_workflow_run_from_definition(
            &state,
            &definition,
            "duplicate".into(),
            json!({}),
            json!({}),
        ))
        .await
        .is_err()
    );
    assert_eq!(state.list_sessions().await.unwrap().len(), before_sessions);
    assert_eq!(state.list_workflow_runs().await.unwrap().len(), before_runs);
    assert_eq!(send(vec![event(99)]).await.0, StatusCode::FORBIDDEN);
    let mut oversized = event(100);
    oversized["payload"]["summary"] = json!("x".repeat(8192));
    assert_eq!(
        send(vec![event(100), oversized]).await.0,
        StatusCode::BAD_REQUEST
    );
    let held = std::fs::File::open(&lock).unwrap();
    held.try_lock().unwrap();
    assert_eq!(
        send(vec![event(100)]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    drop(held);
    let mut full = initial.clone();
    full["openingNanoUSD"] = json!(5_000_000_000u64);
    fs::write(&ledger, full.to_string()).unwrap();
    assert_eq!(send(vec![event(100)]).await.0, StatusCode::CONFLICT);
    fs::write(&ledger, initial.to_string()).unwrap();
    assert!(
        !state
            .list_events(id)
            .await
            .unwrap()
            .iter()
            .any(|e| is_foundry_change_wake_event(&e.event_type))
    );
    fn reply(wire: &[u8]) -> Value {
        let request: Value = serde_json::from_slice(wire).unwrap();
        assert!(request.get("tools").is_none());
        let turn: Value =
            serde_json::from_str(request["messages"][1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(turn["event"]["payload"]["types"][0], "Order");
        let decision = json!({"event_id":turn["event"]["event_id"],"decision":"review","reason_code":"object_changed","evidence":"Order","actions":[]});
        json!({"model":"deepseek-flash","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":decision.to_string()}}],
            "usage":{"prompt_tokens":500,"completion_tokens":60,"total_tokens":560}})
    }
    for (start, end) in [(100, 101), (101, 102), (102, 113)] {
        let (status, body) = send((start..end).map(event).collect()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let queued = state
            .list_session_loop_jobs_for_session(id)
            .await
            .unwrap()
            .into_iter()
            .find(|j| j.status == SessionLoopJobStatus::Queued)
            .unwrap();
        let running = state
            .start_session_loop_job(queued.id, "fixture")
            .await
            .unwrap();
        if scenario == WakeScenario::Unknown {
            // A reply without usage may already have been billed. Re-entering the
            // same in-flight window must neither send again nor debit another turn.
            let first = crate::readonly_wake::OFFLINE_REPLY
                .scope(missing_usage, Box::pin(run_session_loop(&state, &running)))
                .await;
            assert!(first.is_err());
            assert_eq!(state.get_task_grant(grant).await.unwrap().turns_used, 1);
            assert_eq!(send(vec![event(start)]).await, (StatusCode::OK, body));
            let second = crate::readonly_wake::OFFLINE_REPLY
                .scope(
                    |_| panic!("unknown dispatch was retried"),
                    Box::pin(run_session_loop(&state, &running)),
                )
                .await;
            assert!(
                second.as_ref().is_err_and(crate::readonly_wake::is_paused),
                "{second:?}"
            );
            assert_eq!(state.get_task_grant(grant).await.unwrap().turns_used, 1);
            let readback: Value = serde_json::from_slice(&fs::read(&ledger).unwrap()).unwrap();
            assert_eq!(readback["entries"].as_array().unwrap().len(), 1);
            assert_eq!(readback["entries"][0]["status"], "reserved");
            assert!(
                !state
                    .list_events(id)
                    .await
                    .unwrap()
                    .iter()
                    .any(|event| event.event_type == "foundry.wake.consumed")
            );
            return;
        }
        if test_pause && start == 101 {
            let cursor = running.processed_event_seq.unwrap();
            let a = body[0]["seq"].as_i64().unwrap();
            assert!(cursor < a);
            // Hold A across more than the bridge retry limit. The first B and every
            // redelivery must acknowledge the same durable event without claiming it.
            let (status, accepted) = send(vec![event(102)]).await;
            assert_eq!(status, StatusCode::OK, "{accepted}");
            for _ in 0..4 {
                assert_eq!(
                    send(vec![event(102)]).await,
                    (StatusCode::OK, accepted.clone())
                );
                assert_eq!(send(vec![event(101)]).await, (StatusCode::OK, body.clone()));
            }
            assert_eq!(state.get_task_grant(grant).await.unwrap().turns_used, 1);
            assert!(
                state
                    .list_events(id)
                    .await
                    .unwrap()
                    .iter()
                    .all(|e| e.seq < a || e.event_type != "foundry.wake.consumed")
            );
            let jobs = state.list_session_loop_jobs_for_session(id).await.unwrap();
            let waiting = jobs
                .iter()
                .find(|j| j.status == SessionLoopJobStatus::Queued)
                .unwrap();
            assert_eq!(waiting.processed_event_seq, Some(cursor));
            assert_eq!(waiting.pending_event_seq_start, Some(cursor + 1));
            assert!(
                state
                    .start_session_loop_job(waiting.id, "overlap")
                    .await
                    .is_err()
            );
            assert_eq!(
                jobs.iter().filter_map(|j| j.processed_event_seq).max(),
                Some(cursor)
            );
            let held = std::fs::File::open(&lock).unwrap();
            held.try_lock().unwrap();
            assert_eq!(
                send(vec![event(102)]).await,
                (StatusCode::OK, accepted.clone())
            );
            let mut collision = event(102);
            collision["payload"]["summary"] = json!("different");
            assert_eq!(send(vec![collision]).await.0, StatusCode::BAD_REQUEST);
            let outcome = crate::readonly_wake::OFFLINE_REPLY
                .scope(reply, Box::pin(run_session_loop(&state, &running)))
                .await;
            drop(held);
            assert!(
                outcome.as_ref().is_err_and(crate::readonly_wake::is_paused),
                "{outcome:?}"
            );
            let paused = Box::pin(settle_session_loop_attempt(
                &state, &running, "fixture", &outcome, None,
            ))
            .await
            .unwrap();
            assert_eq!(paused.session.status, SessionStatus::RequiresAction);
            assert_eq!(paused.job.processed_event_seq, Some(cursor));
            assert!(!session_accepts_worker_execution(&state, id).await.unwrap());
            assert!(
                state
                    .start_session_loop_job(waiting.id, "paused")
                    .await
                    .is_err()
            );
            assert_eq!(send(vec![event(99)]).await.0, StatusCode::FORBIDDEN);
            assert_eq!(
                send(vec![event(102)]).await,
                (StatusCode::OK, accepted.clone())
            );
            assert_eq!(
                send(vec![event(103)]).await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(state.get_task_grant(grant).await.unwrap().turns_used, 1);
            assert_eq!(
                state.get_session(id).await.unwrap().status,
                SessionStatus::RequiresAction
            );
            let events = state.list_events(id).await.unwrap();
            let pending: Vec<_> = events
                .iter()
                .filter(|e| e.seq >= a && is_foundry_change_wake_event(&e.event_type))
                .collect();
            assert_eq!(pending.len(), 2);
            assert!(
                !events
                    .iter()
                    .any(|e| e.seq >= a && e.event_type == "foundry.wake.consumed")
            );
            // Model a separately authorized resume; retry B with its unchanged idempotency key.
            set_managed_session_status(&state, id, SessionStatus::Idle, "fixture resume")
                .await
                .unwrap();
            let (status, retry) = send(vec![event(102)]).await;
            assert_eq!(status, StatusCode::OK, "{retry}");
            assert_eq!(retry[0]["id"], json!(pending[1].id));
            let retry_job = state
                .list_session_loop_jobs_for_session(id)
                .await
                .unwrap()
                .into_iter()
                .find(|j| j.status == SessionLoopJobStatus::Queued)
                .unwrap();
            assert_eq!(retry_job.processed_event_seq, Some(cursor));
            assert_eq!(retry_job.pending_event_seq_start, Some(cursor + 1));
            assert_eq!(retry_job.pending_event_seq_end, Some(pending[1].seq));
            let retry_running = state
                .start_session_loop_job(retry_job.id, "retry")
                .await
                .unwrap();
            let outcome = crate::readonly_wake::OFFLINE_REPLY
                .scope(reply, Box::pin(run_session_loop(&state, &retry_running)))
                .await;
            assert_eq!(outcome.as_ref().unwrap().status, SessionStatus::Idle);
            let settled = Box::pin(settle_session_loop_attempt(
                &state,
                &retry_running,
                "retry",
                &outcome,
                None,
            ))
            .await
            .unwrap();
            assert_eq!(settled.job.processed_event_seq, Some(pending[1].seq));
            let log = state.list_events(id).await.unwrap();
            let receipts: Vec<_> = log
                .iter()
                .filter(|e| e.seq >= a && e.event_type == "foundry.wake.consumed")
                .map(|e| e.payload["event_id"].clone())
                .collect();
            assert_eq!(receipts, vec![json!(pending[0].id), json!(pending[1].id)]);
            let readback: Value = serde_json::from_slice(&fs::read(&ledger).unwrap()).unwrap();
            assert_eq!(readback["entries"].as_array().unwrap().len(), 3);
            assert_eq!(state.get_task_grant(grant).await.unwrap().turns_used, 3);
            assert_eq!(send(vec![event(102)]).await, (StatusCode::OK, accepted));
            // The fourth and final turn must remain usable on a pre-dispatch lock miss.
            let (status, last) = send(vec![event(103)]).await;
            assert_eq!(status, StatusCode::OK, "{last}");
            let claim_last = || async {
                let jobs = state.list_session_loop_jobs_for_session(id).await.unwrap();
                let job = jobs
                    .iter()
                    .find(|j| j.status == SessionLoopJobStatus::Queued)
                    .unwrap();
                state.start_session_loop_job(job.id, "last").await.unwrap()
            };
            let running = claim_last().await;
            let held = std::fs::File::open(&lock).unwrap();
            held.try_lock().unwrap();
            let outcome = crate::readonly_wake::OFFLINE_REPLY
                .scope(
                    |_| panic!("ledger lock miss must precede dispatch"),
                    Box::pin(run_session_loop(&state, &running)),
                )
                .await;
            drop(held);
            assert!(outcome.as_ref().is_err_and(crate::readonly_wake::is_paused));
            let paused = Box::pin(settle_session_loop_attempt(
                &state, &running, "last", &outcome, None,
            ))
            .await
            .unwrap();
            assert_eq!(paused.session.status, SessionStatus::RequiresAction);
            assert_eq!(state.get_task_grant(grant).await.unwrap().turns_used, 3);
            set_managed_session_status(&state, id, SessionStatus::Idle, "last turn resume")
                .await
                .unwrap();
            assert_eq!(send(vec![event(103)]).await, (StatusCode::OK, last.clone()));
            let running = claim_last().await;
            let outcome = crate::readonly_wake::OFFLINE_REPLY
                .scope(reply, Box::pin(run_session_loop(&state, &running)))
                .await;
            assert_eq!(outcome.as_ref().unwrap().status, SessionStatus::Idle);
            let settled = Box::pin(settle_session_loop_attempt(
                &state, &running, "last", &outcome, None,
            ))
            .await
            .unwrap();
            assert_eq!(settled.job.processed_event_seq, last[0]["seq"].as_i64());
            assert_eq!(state.get_task_grant(grant).await.unwrap().turns_used, 4);
            assert_eq!(send(vec![event(103)]).await, (StatusCode::OK, last.clone()));
            assert_eq!(send(vec![event(104)]).await.0, StatusCode::CONFLICT);
            let log = state.list_events(id).await.unwrap();
            assert_eq!(
                log.iter()
                    .filter(|e| e.event_type == "foundry.wake.consumed"
                        && e.payload["event_id"] == last[0]["id"])
                    .count(),
                1
            );
            assert_eq!(
                log.iter()
                    .filter(|e| e.event_type == "llm.response")
                    .count(),
                4
            );
            assert!(
                !state
                    .list_session_loop_jobs_for_session(id)
                    .await
                    .unwrap()
                    .iter()
                    .any(|job| job.status == SessionLoopJobStatus::Queued)
            );
            return;
        }
        let outcome = crate::readonly_wake::OFFLINE_REPLY
            .scope(reply, Box::pin(run_session_loop(&state, &running)))
            .await;
        assert_eq!(outcome.as_ref().unwrap().status, SessionStatus::Idle);
        let settled = Box::pin(settle_session_loop_attempt(
            &state, &running, "fixture", &outcome, None,
        ))
        .await
        .unwrap();
        assert_eq!(settled.job.status, SessionLoopJobStatus::Completed);
        assert_eq!(
            settled.job.processed_event_seq,
            running.pending_event_seq_end
        );
        let log = state.list_events(id).await.unwrap();
        for e in body.as_array().unwrap() {
            let receipt = log
                .iter()
                .find(|x| {
                    x.event_type == "foundry.wake.consumed" && x.payload["event_id"] == e["id"]
                })
                .unwrap();
            assert_eq!(receipt.payload["grant_id"], json!(grant));
            let message = log
                .iter()
                .find(|x| json!(x.id) == receipt.payload["reply_id"])
                .unwrap();
            let content: Value =
                serde_json::from_str(message.payload["message"].as_str().unwrap()).unwrap();
            assert_eq!(content["event_id"], e["id"]);
            assert_eq!(content["evidence"], "Order");
        }
    }
    assert_eq!(send(vec![event(113)]).await.0, StatusCode::CONFLICT);
    let current = state.get_task_grant(grant).await.unwrap();
    assert_eq!(current.turns_used, 13);
    assert_eq!(current.tool_calls_used, 0);
    assert_eq!(
        state.get_session(id).await.unwrap().status,
        SessionStatus::Idle
    );
    let readback: Value = serde_json::from_slice(&fs::read(&ledger).unwrap()).unwrap();
    assert_eq!(readback["entries"].as_array().unwrap().len(), 13);
    // Simulate admission racing an unavailable meter at execution time.
    // The worker must retain the previous cursor and leave the grant recoverable.
    let queued = state
        .enqueue_session_loop_job_from(id, None, "paused fixture", None)
        .await
        .unwrap();
    let running = state
        .start_session_loop_job(queued.id, "fixture")
        .await
        .unwrap();
    let pause = crate::readonly_wake::admit(
        &dir,
        &crate::readonly_wake::binding(
            state.current_tenant_id(),
            &state.agent_version_for_session(id).await.unwrap(),
        )
        .unwrap(),
        &current,
        13,
        &["extra".into()],
    )
    .unwrap_err();
    assert!(crate::readonly_wake::is_paused(&pause));
    let paused = Box::pin(settle_session_loop_attempt(
        &state,
        &running,
        "fixture",
        &Err(pause),
        None,
    ))
    .await
    .unwrap();
    assert_eq!(paused.session.status, SessionStatus::RequiresAction);
    assert_eq!(paused.job.processed_event_seq, running.processed_event_seq);
    assert_eq!(state.get_task_grant(grant).await.unwrap().status, "active");
    assert!(state.list_events(id).await.unwrap().iter().any(|e|e.event_type=="foundry.wake.paused" && e.payload["window_consumed"]==false));

    // A synthetic eval is independent of the live session grant. Even without a separate
    // per-run cap, the campaign must hold one charge and block retries on missing usage.
    let av = state.agent_version_for_session(id).await.unwrap();
    let policy = state.active_policy().await.unwrap();
    let case = EvalCase {
        id: Uuid::new_v4(),
        dataset_id: Uuid::new_v4(),
        input: json!({"prompt":"classify","wake_event":{
            "event_id":Uuid::new_v4(),"payload":{"types":["Order"]}
        }}),
        expected: None,
        grading_policy: json!({}),
        created_at: Utc::now(),
    };
    let provider = crate::eval_live_replay::ResolvedLiveEvalProvider {
        provider_name: av.provider.clone(),
        model: av.model.clone(),
        provider_record: state.provider_by_name("deepseek").await.unwrap(),
        client: Box::new(
            crate::provider::OpenAiCompatibleProviderClient::from_parts(
                "https://api.deepseek.com",
                "offline-only",
                &av.model,
            )
            .unwrap(),
        ),
        secrets_to_redact: vec![],
    };
    fn missing_usage(wire: &[u8]) -> Value {
        let mut raw = reply(wire);
        raw.as_object_mut().unwrap().remove("usage");
        raw
    }
    for cap in [Some(5.0), None] {
        let config = crate::eval_live_replay::LiveReplayConfig {
            timeout_seconds: 5,
            max_cases: 1,
            max_total_tokens: 10000,
            trials_per_case: 2,
            max_cost_usd: cap,
            use_judge: false,
            judge_profile: None,
        };
        let mut meter = crate::eval_live_replay::ReplayMeter::new(Uuid::new_v4(), cap);
        for _ in 0..2 {
            let mut outcome = crate::readonly_wake::OFFLINE_REPLY
                .scope(
                    missing_usage,
                    Box::pin(crate::eval_live_replay::execute_and_grade_live_case(
                        &state,
                        &case,
                        &av,
                        None,
                        &policy,
                        &provider,
                        &config,
                        &mut meter,
                        0,
                        0.0,
                        &json!({}),
                    )),
                )
                .await;
            meter.finish_trial(&mut outcome);
            assert!(outcome.blocked && !outcome.result.passed);
        }
        let after: Value = serde_json::from_slice(&fs::read(&ledger).unwrap()).unwrap();
        let entries = after["entries"].as_array().unwrap();
        // No explicit pricing is configured, so capped replay must not dispatch at all.
        assert_eq!(entries.len(), if cap.is_some() { 13 } else { 14 });
        assert_eq!(&entries[..13], &readback["entries"].as_array().unwrap()[..]);
        if cap.is_none() {
            assert!(entries[13]["sessionId"].is_null() && entries[13]["grantId"].is_null());
        }
    }
}

#[cfg(unix)]
async fn check_wake_membership(
    state: &AppState,
    app: Router,
    id: Uuid,
    grant: Uuid,
    bindings: Value,
    event: Value,
    reply: fn(&[u8]) -> Value,
) {
    let _dev = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "false");
    let _admin = EnvVarGuard::remove("MDN_AGENTS_DEV_ADMIN_TOKEN");
    let _trusted = EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "true");
    let secret = "bound-wake-dedicated-transport-test-token";
    let _peer = EnvVarGuard::set("MDN_AGENTS_TRUSTED_INGRESS_TOKEN", secret);
    let bearer = format!("Bearer {secret}");
    let subject = "test-bridge";
    let headers = [
        ("authorization", bearer.as_str()),
        ("x-mdn-agents-subject", subject),
    ];
    let path = format!("/api/sessions/{id}/events");
    let valid = json!({"events":[event]});
    let post = |body: Value, h: &[(&str, &str)]| {
        request_value(
            app.clone(),
            json_request_with_headers("POST", &path, body, h),
        )
    };
    let deliver = || post(valid.clone(), &headers);
    assert_eq!(deliver().await.0, StatusCode::FORBIDDEN);
    let org = state
        .create_organization(
            CreateOrganization {
                name: "Dedicated bridge".into(),
                slug: format!("bridge-{id}"),
            },
            None,
        )
        .await
        .unwrap();
    let membership = |role: &str| CreateMembership {
        user_id: subject.into(),
        team_id: None,
        project_id: None,
        role: role.into(),
    };
    // An older reader must fail on an unrecognised role, never substitute a writer.
    let unknown = state
        .create_membership(org.id, membership("unsupported_future_wake"))
        .await
        .unwrap();
    assert_eq!(deliver().await.0, StatusCode::BAD_REQUEST);
    state.delete_membership(unknown.id).await.unwrap();
    let member = state
        .create_membership(org.id, membership("readonly_wake"))
        .await
        .unwrap();
    let extra = state
        .create_membership(org.id, membership("operator"))
        .await
        .unwrap();
    assert_eq!(deliver().await.0, StatusCode::FORBIDDEN);
    state.delete_membership(extra.id).await.unwrap();
    if let StoreBackend::Memory(inner) = &state.store {
        // Binding the session does not supersede the agent's team boundary.
        let agent_id = state.get_session(id).await.unwrap().agent_id;
        inner
            .write()
            .await
            .agents
            .get_mut(&agent_id)
            .unwrap()
            .team_id = Some(Uuid::new_v4());
        assert_eq!(deliver().await.0, StatusCode::FORBIDDEN);
        inner
            .write()
            .await
            .agents
            .get_mut(&agent_id)
            .unwrap()
            .team_id = None;
    }
    assert_eq!(
        post(valid.clone(), &headers[1..]).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post(valid.clone(), &headers[..1]).await.0,
        StatusCode::UNAUTHORIZED
    );
    {
        let _no_peer = EnvVarGuard::remove("MDN_AGENTS_TRUSTED_INGRESS_TOKEN");
        assert_eq!(deliver().await.0, StatusCode::FORBIDDEN);
    }
    for (field, value) in [
        ("tenant_id", json!(Uuid::new_v4())),
        ("agent_version_id", json!(Uuid::new_v4())),
        ("session_id", Value::Null),
        ("session_id", json!(Uuid::new_v4())),
        ("ontology", json!("PersonalLife")),
        ("source_subject", json!("other")),
    ] {
        let mut changed = bindings.clone();
        changed[0][field] = value;
        let _changed = EnvVarGuard::set("MDN_AGENTS_READONLY_WAKE_BINDINGS", &changed.to_string());
        assert_eq!(deliver().await.0, StatusCode::FORBIDDEN, "{field}");
    }
    {
        let _off = EnvVarGuard::remove("MDN_AGENTS_READONLY_WAKE_BINDINGS");
        assert_eq!(deliver().await.0, StatusCode::FORBIDDEN);
        assert_eq!(
            post(
                json!({"events":[{"type":"user.message","payload":{"content":"ordinary"}}]}),
                &headers
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
    }
    {
        let _deny = EnvVarGuard::set("MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS", "other");
        assert_eq!(deliver().await.0, StatusCode::FORBIDDEN);
    }
    let ordinary = json!({"type":"user.message","payload":{"content":"ordinary"}});
    for batch in [json!([ordinary]), json!([event, ordinary])] {
        assert_eq!(
            post(json!({"events":batch}), &headers).await.0,
            StatusCode::FORBIDDEN
        );
    }
    for (method, route, data) in [
        ("GET", path.clone(), Value::Null),
        ("GET", format!("/api/sessions/{id}"), Value::Null),
        (
            "POST",
            "/api/invitations/accept".into(),
            json!({"token":"test-only"}),
        ),
        (
            "POST",
            format!("/api/sessions/{id}/messages"),
            json!({"message":"ordinary"}),
        ),
        (
            "POST",
            format!("/api/sessions/{}/events", Uuid::new_v4()),
            valid.clone(),
        ),
    ] {
        let (status, body) = request_value(
            app.clone(),
            json_request_with_headers(method, &route, data, &headers),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{route} {body}");
    }
    let before = state.list_events(id).await.unwrap();
    assert!(
        !before
            .iter()
            .any(|e| is_foundry_change_wake_event(&e.event_type))
    );
    let accepted = deliver().await;
    assert_eq!(accepted.0, StatusCode::OK, "{}", accepted.1);
    assert_eq!(accepted, deliver().await);
    let after = state.list_events(id).await.unwrap();
    assert_eq!(
        after
            .iter()
            .filter(|e| is_foundry_change_wake_event(&e.event_type))
            .count(),
        1
    );
    assert!(
        !after
            .iter()
            .any(|e| e.event_type == "foundry.wake.consumed")
    );
    let jobs = state.list_session_loop_jobs_for_session(id).await.unwrap();
    let queued: Vec<_> = jobs
        .iter()
        .filter(|job| job.status == SessionLoopJobStatus::Queued)
        .collect();
    assert_eq!(queued.len(), 1);
    let running = state
        .start_session_loop_job(queued[0].id, "fixture")
        .await
        .unwrap();
    let outcome = crate::readonly_wake::OFFLINE_REPLY
        .scope(reply, Box::pin(run_session_loop(state, &running)))
        .await;
    assert_eq!(outcome.as_ref().unwrap().status, SessionStatus::Idle);
    let settled = Box::pin(settle_session_loop_attempt(
        state, &running, "fixture", &outcome, None,
    ))
    .await
    .unwrap();
    assert_eq!(
        settled.job.processed_event_seq,
        running.pending_event_seq_end
    );
    assert_eq!(accepted, deliver().await);
    let log = state.list_events(id).await.unwrap();
    let receipts: Vec<_> = log
        .iter()
        .filter(|e| e.event_type == "foundry.wake.consumed")
        .collect();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].payload["event_id"], accepted.1[0]["id"]);
    assert_eq!(receipts[0].payload["grant_id"], json!(grant));
    assert_eq!(state.get_task_grant(grant).await.unwrap().turns_used, 1);
    let terminal = match &state.store {
        StoreBackend::Memory(_) => "expired",
        StoreBackend::Postgres(_) => "revoked",
    };
    state
        .update_task_grant_status(grant, terminal)
        .await
        .unwrap();
    assert_eq!(deliver().await.0, StatusCode::FORBIDDEN);
    state.delete_membership(member.id).await.unwrap();
    assert!(
        state
            .membership_roles_for_subject(subject)
            .await
            .unwrap()
            .is_empty()
    );
}

#[cfg(unix)]
async fn check_wake_revocation(
    state: &AppState,
    run: &WorkflowRun,
    definition: &WorkflowDefinition,
    bindings: &Value,
) {
    let session = run.primary_session_id;
    let id = run.root_task_grant_id.unwrap();
    let app = build_router(state.clone());
    let before = state.get_task_grant(id).await.unwrap();
    let session_before = state.get_session(session).await.unwrap();
    let run_before = state.get_workflow_run(run.id).await.unwrap();
    assert_eq!(run_before.status, "queued");
    assert!(
        state
            .list_workflow_step_runs(run.id)
            .await
            .unwrap()
            .is_empty()
    );

    // Two real grants from the same definition and tenant must never be interchangeable.
    let sibling = {
        let mut bootstrap = bindings.clone();
        bootstrap[0]["session_id"] = Value::Null;
        let _bootstrap =
            EnvVarGuard::set("MDN_AGENTS_READONLY_WAKE_BINDINGS", &bootstrap.to_string());
        Box::pin(create_workflow_run_from_definition(
            state,
            definition,
            "other".into(),
            json!({}),
            json!({}),
        ))
        .await
        .unwrap()
    };
    let other = sibling.root_task_grant_id.unwrap();
    let other_before = state.get_task_grant(other).await.unwrap();
    let request = |grant: Uuid, run_id: Uuid, sid: Uuid, headers: &[(&str, &str)]| {
        request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/task-grants/{grant}/revoke-readonly-wake"),
                json!({"workflow_run_id":run_id, "session_id":sid}),
                headers,
            ),
        )
    };
    let operator = [
        ("x-mdn-agents-subject", "wake-maintainer"),
        ("x-mdn-agents-roles", "operator"),
    ];
    let revoke = || request(id, run.id, session, &operator);
    for (subject, role) in [
        ("reader", "viewer"),
        ("job", "worker"),
        ("test-bridge", "operator"),
    ] {
        let headers = [
            ("x-mdn-agents-subject", subject),
            ("x-mdn-agents-roles", role),
        ];
        assert_eq!(
            request(id, run.id, session, &headers).await.0,
            StatusCode::FORBIDDEN
        );
    }
    let wrong_tenant = Uuid::new_v4().to_string();
    assert_eq!(
        request(
            id,
            run.id,
            session,
            &[
                operator[0],
                operator[1],
                ("x-mdn-agents-tenant-id", &wrong_tenant)
            ]
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    for (grant, workflow, sid) in [
        (other, run.id, session),
        (id, sibling.id, session),
        (id, run.id, sibling.primary_session_id),
        (other, sibling.id, sibling.primary_session_id),
    ] {
        assert_eq!(
            request(grant, workflow, sid, &operator).await.0,
            StatusCode::FORBIDDEN
        );
    }
    for (field, value) in [
        ("tenant_id", json!(Uuid::new_v4())),
        ("ontology", json!("PersonalLife")),
        ("agent_version_id", json!(Uuid::new_v4())),
    ] {
        let mut changed = bindings.clone();
        changed[0][field] = value;
        let _changed = EnvVarGuard::set("MDN_AGENTS_READONLY_WAKE_BINDINGS", &changed.to_string());
        assert_eq!(revoke().await.0, StatusCode::FORBIDDEN);
    }
    // Fail only our own audit insert and verify the preceding status update rolls back.
    if let StoreBackend::Postgres(pool) = &state.store {
        let name = format!("fail_revoke_{}", Uuid::new_v4().simple());
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'test audit failure'; END; $$;
             CREATE TRIGGER {name} BEFORE INSERT ON audit_logs FOR EACH ROW
             WHEN (NEW.resource_id = '{id}'::uuid AND NEW.action = 'task_grant.readonly_wake_revoked')
             EXECUTE FUNCTION {name}();"
        )).execute(pool).await.unwrap();
        let failed = revoke().await;
        sqlx::raw_sql(&format!(
            "DROP TRIGGER {name} ON audit_logs; DROP FUNCTION {name}();"
        ))
        .execute(pool)
        .await
        .unwrap();
        assert!(failed.0.is_server_error(), "{failed:?}");
    }
    assert_eq!(
        json!(before),
        json!(state.get_task_grant(id).await.unwrap())
    );
    let (first, retry) = tokio::join!(revoke(), revoke());
    assert_eq!(first.0, StatusCode::OK, "{first:?}");
    assert_eq!(first, retry);
    assert_eq!(first, revoke().await);
    assert_eq!(first.1["status"], "revoked");
    assert_eq!(first.1, json!(state.get_task_grant(id).await.unwrap()));
    assert!(state.reserve_task_grant_turn(id).await.is_err());
    assert_eq!(
        json!(session_before),
        json!(state.get_session(session).await.unwrap())
    );
    assert_eq!(
        json!(run_before),
        json!(state.get_workflow_run(run.id).await.unwrap())
    );
    assert_eq!(
        json!(other_before),
        json!(state.get_task_grant(other).await.unwrap())
    );
    let audit: Vec<_> = state
        .list_audit_logs(Some(session))
        .await
        .unwrap()
        .into_iter()
        .filter(|a| a.action == "task_grant.readonly_wake_revoked")
        .collect();
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].resource_type, "task_grant");
    assert_eq!(audit[0].resource_id, Some(id));
    assert_eq!(
        audit[0].details,
        json!({
            "task_grant_id":id, "workflow_run_id":run.id, "requested_by":"wake-maintainer",
            "status":"revoked", "issuer_subject":before.issuer_subject,
        })
    );
}

#[cfg(unix)]
async fn race_wake_revocation(
    locked: bool,
    delivery: impl std::future::Future<Output = (StatusCode, Value)>,
    revoke: impl std::future::Future<Output = (StatusCode, Value)>,
) -> ((StatusCode, Value), (StatusCode, Value)) {
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let gated = crate::readonly_wake::INGRESS_GATE.scope((locked, gate.clone()), delivery);
    let control = async {
        gate.wait().await;
        if locked {
            // Ingress owns the lock. Poll revoke, which must wait until the batch is durable.
            tokio::pin!(revoke);
            tokio::select! {
                biased;
                result = &mut revoke => panic!("revoke failed to wait for ingress {result:?}"),
                _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            }
            gate.wait().await;
            revoke.await
        } else {
            // HTTP preflight was valid. Complete revocation before ingress acquires the lock.
            let result = revoke.await;
            gate.wait().await;
            result
        }
    };
    tokio::join!(gated, control)
}
