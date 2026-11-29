use super::*;

struct DelegationReadbackFixture {
    state: AppState,
    app: Router,
    run_id: Uuid,
    step_id: Uuid,
    session_id: Uuid,
    parent_token_id: Uuid,
    raw_parent_token: String,
}

async fn setup_delegated_pi_readback_fixture(
    team_id: Option<Uuid>,
    project_id: Option<Uuid>,
) -> DelegationReadbackFixture {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.seed_demo_agent().await.expect("seed demo agent");
    let app = build_router(state.clone());

    let mut agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Agent Manager Pi Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "file.write", "semantic_object.fetch"],
                "system_prompt": "Agent Manager delegation readback test agent"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;

    if team_id.is_some() || project_id.is_some() {
        agent.team_id = team_id;
        agent.project_id = project_id;
        if let StoreBackend::Memory(inner) = &state.store {
            inner.write().await.agents.insert(agent.id, agent.clone());
        }
    }

    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Agent Manager Pi Delegated Workflow",
                "entrypoint": format!("agent-mgr-pi-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "runtime_mode": "normal",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_pre_action_interception": true,
                    "min_interception_mode": "mcp_bridge",
                    "require_native_resume": true,
                    "require_active_cancel": true,
                    "require_subagent_grant_attenuation": true
                },
                "event_ingestion_policy": "normalized",
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": ["file.read", "semantic_object.fetch"],
                            "write": ["file.write"],
                            "external_write": []
                        },
                        "max_tool_calls": 10,
                        "max_turns": 8
                    }
                },
                "release_state": "released"
            }),
            &[("x-mandoforge-roles", "admin")],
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
                "input_payload": {"goal": "Verify Agent Manager delegation readback"}
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let run_id = Uuid::parse_str(run["id"].as_str().expect("run id")).expect("run uuid");
    let session_id =
        Uuid::parse_str(run["primary_session_id"].as_str().expect("session id")).expect("uuid");

    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = Uuid::parse_str(steps[0]["id"].as_str().expect("step id")).expect("uuid");

    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/claim"),
            json!({
                "agent_id": agent.id,
                "worker_id": "agent-mgr-test-worker",
                "lease_seconds": 600
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let task_grant_id =
        Uuid::parse_str(claimed["task_grant"]["id"].as_str().expect("grant id")).expect("uuid");
    let context_packet_id =
        Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("packet id"))
            .expect("uuid");
    let attempt_id = Uuid::new_v4();
    let actual_owner = claimed["step"]["claimed_by_worker"]
        .as_str()
        .expect("claimed owner")
        .to_string();

    state
        .update_workflow_step_delegation_state(
            step_id,
            &actual_owner,
            Some(attempt_id),
            Some("pi-session-phase4".to_string()),
            Some("seq:11".to_string()),
            Some(4),
        )
        .await
        .expect("bind step delegation state");
    state
        .update_workflow_run_delegation_state(
            run_id,
            Some("running".to_string()),
            Some("pi-session-phase4".to_string()),
            Some("seq:11".to_string()),
        )
        .await
        .expect("bind run delegation state");

    let (token_record, raw_parent_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run_id,
            workflow_step_run_id: step_id,
            session_id,
            task_grant_id,
            context_packet_id,
            parent_bridge_token_id: None,
            attempt_id,
            worker_id: actual_owner,
            adapter_name: "pi".to_string(),
            allowed_surface: "mcp_bridge".to_string(),
            ttl_seconds: 600,
        })
        .await
        .expect("issue parent bridge token");

    DelegationReadbackFixture {
        state,
        app,
        run_id,
        step_id,
        session_id,
        parent_token_id: token_record.id,
        raw_parent_token,
    }
}

#[tokio::test]
async fn agent_manager_runtime_adapters_catalog_exposes_authoritative_capabilities() {
    let fixture = setup_delegated_pi_readback_fixture(None, None).await;

    for role in ["operator", "viewer", "admin"] {
        let (status, catalog) = request_value(
            fixture.app.clone(),
            Request::builder()
                .uri("/api/runtime-adapters")
                .header("x-mandoforge-subject", format!("catalog-{role}"))
                .header("x-mandoforge-roles", role)
                .body(Body::empty())
                .expect("valid request"),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "role {role} should read runtime adapter catalog: {catalog}"
        );
        let adapters = catalog.as_array().expect("catalog JSON array");
        let pi = adapters
            .iter()
            .find(|entry| entry["name"] == "pi")
            .expect("pi adapter present");
        assert_eq!(pi["workflow_delegation_allowed"], json!(true));
        assert_eq!(pi["cli_executable"], json!(true));
        assert_eq!(pi["requires_managed_gate"], json!(true));
        assert_eq!(pi["log_mode"], json!("pi_rpc_jsonl"));
        assert_eq!(pi["supports_turn_metadata"], json!(true));
        assert_eq!(pi["allowed_commands"], json!(["pi", "pi-coding-agent"]));
        assert_eq!(pi["capabilities"]["streaming_events"], json!(true));
        assert_eq!(
            pi["capabilities"]["pre_action_interception"],
            json!("mcp_bridge")
        );
        assert_eq!(pi["capabilities"]["native_resume"], json!(true));
        assert_eq!(pi["capabilities"]["active_cancel"], json!(true));
        assert_eq!(
            pi["capabilities"]["subagent_grant_attenuation"],
            json!(true)
        );

        let claude = adapters
            .iter()
            .find(|entry| entry["name"] == "claude_code")
            .expect("claude_code adapter present");
        assert_eq!(
            claude["capabilities"]["pre_action_interception"],
            json!("mcp_bridge")
        );

        let gemini = adapters
            .iter()
            .find(|entry| entry["name"] == "gemini")
            .expect("gemini adapter present");
        assert_eq!(
            gemini["capabilities"]["pre_action_interception"],
            json!("none")
        );
        assert_eq!(gemini["capabilities"]["native_resume"], json!(false));

        let agent_cli = adapters
            .iter()
            .find(|entry| entry["name"] == "agent_cli")
            .expect("agent_cli adapter present");
        assert_eq!(agent_cli["workflow_delegation_allowed"], json!(false));
    }

    // Bridge mf_rtb_* tokens must never be accepted on control-plane catalog routes.
    let (status, denied) = request_value(
        fixture.app.clone(),
        Request::builder()
            .uri("/api/runtime-adapters")
            .header(
                "authorization",
                format!("Bearer {}", fixture.raw_parent_token),
            )
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "bridge token must be rejected on /api/runtime-adapters: {denied}"
    );
}

#[tokio::test]
async fn agent_manager_delegation_readback_reports_live_tokens_actions_redacts_secrets_and_reflects_cancel()
 {
    let fixture = setup_delegated_pi_readback_fixture(None, None).await;
    let bridge_auth = format!("Bearer {}", fixture.raw_parent_token);

    // 1. Issue a narrowed child subgrant -> creates child bridge token + subgrant action ledger entry.
    let (subgrant_status, subgrant_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/v1/subgrants",
            json!({
                "objective": "Read-only verification subtask",
                "max_tool_calls": 2,
                "max_turns": 2,
                "tool_scope": {
                    "read": ["file.read"],
                    "write": [],
                    "external_write": []
                },
                "idempotency_key": "phase4-subgrant-1"
            }),
            &[("authorization", &bridge_auth)],
        ),
    )
    .await;
    assert_eq!(
        subgrant_status,
        StatusCode::OK,
        "subgrant failed: {subgrant_resp}"
    );
    let raw_child_token = subgrant_resp["bridge_token"]["token"]
        .as_str()
        .expect("child raw token")
        .to_string();
    assert!(raw_child_token.starts_with("mf_rtb_"));

    // 2. Trigger approval-gated write tool via MCP bridge -> suspends step into waiting_approval.
    let (write_status, write_resp) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            "/api/runtime-bridge/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "phase4-write-call",
                "method": "tools/call",
                "params": {
                    "name": "forge_tool_file_write",
                    "arguments": {
                        "path": "draft.txt",
                        "content": "governed payload",
                        "idempotency_key": "phase4-write-1"
                    }
                }
            }),
            &[("authorization", &bridge_auth)],
        ),
    )
    .await;
    assert_eq!(
        write_status,
        StatusCode::OK,
        "approval-gated MCP tool call failed: {write_resp}"
    );
    assert_eq!(
        write_resp["result"]["structuredContent"]["status"],
        json!("approval_required")
    );
    let approval_id = write_resp["result"]["structuredContent"]["approval_id"]
        .as_str()
        .expect("approval_id")
        .to_string();

    // 3. Operator readback shows live delegation state, parent+child tokens, delegated actions, and cancel_allowed=true.
    let (read_status, readback) = request_value(
        fixture.app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{}/delegation", fixture.run_id))
            .header("x-mandoforge-subject", "ops-operator")
            .header("x-mandoforge-roles", "operator")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(
        read_status,
        StatusCode::OK,
        "delegation readback failed: {readback}"
    );
    assert_eq!(readback["workflow_run_id"], json!(fixture.run_id));
    assert_eq!(readback["primary_session_id"], json!(fixture.session_id));
    assert_eq!(readback["execution_strategy"], json!("delegated_runtime"));
    assert_eq!(readback["runtime_adapter"], json!("pi"));
    assert_eq!(readback["delegation_status"], json!("waiting_approval"));
    assert_eq!(readback["external_run_ref"], json!("pi-session-phase4"));
    assert_eq!(readback["runtime_event_cursor"], json!("seq:11"));
    assert_eq!(readback["event_ingestion_policy"], json!("normalized"));
    assert_eq!(
        readback["adapter_capabilities"]["pre_action_interception"],
        json!("mcp_bridge")
    );
    assert_eq!(readback["summary"]["step_count"], json!(1));
    assert_eq!(readback["summary"]["active_bridge_token_count"], json!(2));
    assert_eq!(readback["summary"]["revoked_bridge_token_count"], json!(0));
    assert_eq!(readback["summary"]["expired_bridge_token_count"], json!(0));
    assert_eq!(readback["summary"]["delegated_action_count"], json!(2));
    assert_eq!(
        readback["summary"]["waiting_approval_action_count"],
        json!(1)
    );
    assert_eq!(
        readback["summary"]["outcome_unknown_action_count"],
        json!(0)
    );
    assert_eq!(readback["summary"]["cancel_allowed"], json!(true));

    let steps = readback["steps"].as_array().expect("steps array");
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0]["id"], json!(fixture.step_id));
    assert_eq!(steps[0]["status"], json!("waiting_approval"));
    assert_eq!(steps[0]["external_run_ref"], json!("pi-session-phase4"));
    assert_eq!(steps[0]["runtime_event_cursor"], json!("seq:11"));

    let tokens = readback["bridge_tokens"]
        .as_array()
        .expect("bridge_tokens array");
    assert_eq!(tokens.len(), 2);
    assert!(tokens.iter().any(|token| {
        token["id"] == json!(fixture.parent_token_id)
            && token["parent_bridge_token_id"].is_null()
            && token["active"] == json!(true)
    }));
    assert!(tokens.iter().any(|token| {
        token["parent_bridge_token_id"] == json!(fixture.parent_token_id)
            && token["active"] == json!(true)
    }));

    let actions = readback["delegated_actions"]
        .as_array()
        .expect("delegated_actions array");
    assert_eq!(actions.len(), 2);
    assert!(actions.iter().any(|action| {
        action["action_kind"] == json!("subgrant")
            && action["idempotency_key"] == json!("phase4-subgrant-1")
            && action["status"] == json!("completed")
    }));
    assert!(actions.iter().any(|action| {
        action["action_kind"] == json!("tool")
            && action["tool_name"] == json!("file.write")
            && action["idempotency_key"] == json!("phase4-write-1")
            && action["status"] == json!("waiting_approval")
            && action["approval_id"] == json!(approval_id)
    }));

    // Strictly verify ZERO raw bridge tokens or hashes leak anywhere in the serialized response.
    let serialized = serde_json::to_string(&readback).expect("serialize readback");
    let parent_hash = store_runtime_bridge::hash_runtime_bridge_token(&fixture.raw_parent_token);
    let child_hash = store_runtime_bridge::hash_runtime_bridge_token(&raw_child_token);
    for forbidden in [
        fixture.raw_parent_token.as_str(),
        raw_child_token.as_str(),
        "mf_rtb_",
        "token_hash",
        parent_hash.as_str(),
        child_hash.as_str(),
    ] {
        assert!(
            !serialized.contains(forbidden),
            "delegation readback MUST NOT leak secret or hash material ({forbidden}): {serialized}"
        );
    }

    // 4. Read-only viewer sees the delegation readback, but cancel_allowed MUST be false.
    let (viewer_status, viewer_readback) = request_value(
        fixture.app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{}/delegation", fixture.run_id))
            .header("x-mandoforge-subject", "readonly-viewer")
            .header("x-mandoforge-roles", "viewer")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(viewer_status, StatusCode::OK);
    assert_eq!(
        viewer_readback["summary"]["cancel_allowed"],
        json!(false),
        "viewer without SessionsRun must not see cancel_allowed=true"
    );

    // 5. Operator cancels the run -> readback immediately shows revoked tokens & cancel_allowed=false.
    let (cancel_status, cancel_body) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/cancel", fixture.run_id),
            json!({"reason": "Cancelled from Agent Manager console"}),
            &[
                ("x-mandoforge-subject", "ops-operator"),
                ("x-mandoforge-roles", "operator"),
            ],
        ),
    )
    .await;
    assert_eq!(
        cancel_status,
        StatusCode::OK,
        "cancel failed: {cancel_body}"
    );

    let (post_status, post_readback) = request_value(
        fixture.app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{}/delegation", fixture.run_id))
            .header("x-mandoforge-subject", "ops-operator")
            .header("x-mandoforge-roles", "operator")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(post_status, StatusCode::OK);
    assert_eq!(post_readback["status"], json!("cancelled"));
    assert!(matches!(
        post_readback["delegation_status"].as_str(),
        Some("cancel_requested" | "cancelled")
    ));
    assert_eq!(
        post_readback["summary"]["active_bridge_token_count"],
        json!(0)
    );
    assert_eq!(
        post_readback["summary"]["revoked_bridge_token_count"],
        json!(2)
    );
    assert_eq!(post_readback["summary"]["cancel_allowed"], json!(false));
    for token in post_readback["bridge_tokens"].as_array().expect("tokens") {
        assert_eq!(token["active"], json!(false));
        assert!(token["revoked_at"].is_string());
        assert_eq!(token["revoked_reason"], json!("workflow_run_cancelled"));
    }
}

#[tokio::test]
async fn agent_manager_delegation_readback_enforces_session_scope_and_rejects_bridge_tokens() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let org = state
        .create_organization(
            CreateOrganization {
                name: "Scoped Delegation Org".to_string(),
                slug: format!("scoped-deleg-org-{}", Uuid::new_v4().simple()),
            },
            Some("admin-1".to_string()),
        )
        .await
        .expect("create org");
    let team = state
        .create_team(
            org.id,
            CreateTeam {
                name: "Private Pi Team".to_string(),
                slug: format!("private-pi-team-{}", Uuid::new_v4().simple()),
            },
        )
        .await
        .expect("create team");
    state
        .create_membership(
            org.id,
            CreateMembership {
                user_id: "scoped-member-operator".to_string(),
                team_id: Some(team.id),
                project_id: None,
                role: "operator".to_string(),
            },
        )
        .await
        .expect("create operator membership");

    let app = build_router(state.clone());
    let mut agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Scoped Team Pi Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read"],
                "system_prompt": "Scoped team agent"
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    agent.team_id = Some(team.id);
    if let StoreBackend::Memory(inner) = &state.store {
        inner.write().await.agents.insert(agent.id, agent.clone());
    }

    let definition: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Private Pi Capability",
                "entrypoint": format!("private-pi-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "release_state": "released"
            }),
            &[("x-mandoforge-roles", "admin")],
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
                "input_payload": {"goal": "Scoped team run"}
            }),
            &[("x-mandoforge-roles", "admin")],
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
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = Uuid::parse_str(steps[0]["id"].as_str().expect("step id")).expect("uuid");
    let claimed: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/claim"),
            json!({
                "agent_id": agent.id,
                "worker_id": "scoped-worker",
                "lease_seconds": 600
            }),
            &[("x-mandoforge-roles", "admin")],
        ),
    )
    .await;
    let task_grant_id =
        Uuid::parse_str(claimed["task_grant"]["id"].as_str().expect("grant id")).expect("uuid");
    let context_packet_id =
        Uuid::parse_str(claimed["context_packet"]["id"].as_str().expect("packet id"))
            .expect("uuid");
    let (_tok, raw_bridge_token) = state
        .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
            workflow_run_id: run_id,
            workflow_step_run_id: step_id,
            session_id,
            task_grant_id,
            context_packet_id,
            parent_bridge_token_id: None,
            attempt_id: Uuid::new_v4(),
            worker_id: "scoped-worker".to_string(),
            adapter_name: "pi".to_string(),
            allowed_surface: "mcp_bridge".to_string(),
            ttl_seconds: 300,
        })
        .await
        .expect("issue bridge token");

    // 1. Outsider operator without team membership MUST get 403 Forbidden.
    let (outsider_status, outsider_body) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/delegation"))
            .header("x-mandoforge-subject", "outsider-operator")
            .header("x-mandoforge-roles", "operator")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(
        outsider_status,
        StatusCode::FORBIDDEN,
        "outsider operator must be denied scoped delegation readback: {outsider_body}"
    );

    // 2. Runtime bridge token MUST get 401 Unauthorized on delegation readback.
    let (bridge_status, bridge_body) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/delegation"))
            .header("authorization", format!("Bearer {raw_bridge_token}"))
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(
        bridge_status,
        StatusCode::UNAUTHORIZED,
        "runtime bridge token must be rejected on delegation readback: {bridge_body}"
    );

    // 3. Team member operator succeeds, sees cancel_allowed=true, and sees runtime_adapter on launch catalog.
    let (member_status, member_body) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/delegation"))
            .header("x-mandoforge-subject", "scoped-member-operator")
            .header("x-mandoforge-roles", "operator")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(
        member_status,
        StatusCode::OK,
        "scoped team operator should read delegation state: {member_body}"
    );
    assert_eq!(member_body["runtime_adapter"], json!("pi"));
    assert_eq!(member_body["summary"]["cancel_allowed"], json!(true));

    let catalog: Vec<Value> = request_json(
        app,
        Request::builder()
            .uri("/api/workflow-definitions")
            .header("x-mandoforge-subject", "scoped-member-operator")
            .header("x-mandoforge-roles", "operator")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let entry = catalog
        .iter()
        .find(|item| item["id"] == definition["id"])
        .expect("visible released definition in operator catalog");
    assert_eq!(entry["runtime_adapter"], json!("pi"));
    assert!(entry.get("step_graph").is_none());
    assert!(entry.get("handoff_rules").is_none());
}

#[tokio::test]
async fn agent_manager_delegation_cancel_allowed_matches_cancel_endpoint_and_avoids_existence_oracle()
 {
    let fixture = setup_delegated_pi_readback_fixture(None, None).await;

    // 1. Auth runs before DB lookup: nonexistent run UUID with bridge token returns 401, not 404.
    let missing_id = Uuid::new_v4();
    let (oracle_status, oracle_body) = request_value(
        fixture.app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{missing_id}/delegation"))
            .header(
                "authorization",
                format!("Bearer {}", fixture.raw_parent_token),
            )
            .header("x-mandoforge-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(
        oracle_status,
        StatusCode::UNAUTHORIZED,
        "bridge token on nonexistent run must return 401 before DB lookup, got: {oracle_body}"
    );

    // 2. Non-terminal run with delegation_status='failed' or 'completed' (multi-step/requires_action)
    //    remains cancellable and cancel_allowed=true matches POST /cancel.
    for delegation_status in ["failed", "completed"] {
        fixture
            .state
            .update_workflow_run_delegation_state(
                fixture.run_id,
                Some(delegation_status.to_string()),
                None,
                None,
            )
            .await
            .expect("update delegation status");
        let (status, readback) = request_value(
            fixture.app.clone(),
            Request::builder()
                .uri(format!("/api/workflow-runs/{}/delegation", fixture.run_id))
                .header("x-mandoforge-subject", "ops-operator")
                .header("x-mandoforge-roles", "operator")
                .body(Body::empty())
                .expect("valid request"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            readback["summary"]["cancel_allowed"],
            json!(true),
            "non-terminal run with delegation_status={delegation_status} must allow cancel"
        );
    }

    // 3. Terminal single-l 'canceled' and 'skipped' runs report cancel_allowed=false and match POST /cancel.
    fixture
        .state
        .update_workflow_run_status(
            fixture.run_id,
            "skipped".to_string(),
            None,
            Some(Utc::now()),
        )
        .await
        .expect("mark skipped");
    let (status, skipped_readback) = request_value(
        fixture.app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{}/delegation", fixture.run_id))
            .header("x-mandoforge-subject", "ops-operator")
            .header("x-mandoforge-roles", "operator")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(skipped_readback["summary"]["cancel_allowed"], json!(false));

    let (cancel_skipped_status, _) = request_value(
        fixture.app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/cancel", fixture.run_id),
            json!({"reason": "should reject skipped"}),
            &[("x-mandoforge-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(cancel_skipped_status, StatusCode::BAD_REQUEST);

    fixture
        .state
        .update_workflow_run_status(
            fixture.run_id,
            "canceled".to_string(),
            None,
            Some(Utc::now()),
        )
        .await
        .expect("mark canceled");
    let (status, canceled_readback) = request_value(
        fixture.app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{}/delegation", fixture.run_id))
            .header("x-mandoforge-subject", "ops-operator")
            .header("x-mandoforge-roles", "operator")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(canceled_readback["summary"]["cancel_allowed"], json!(false));

    let (cancel_idempotent_status, _) = request_value(
        fixture.app,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{}/cancel", fixture.run_id),
            json!({"reason": "idempotent single-l canceled"}),
            &[("x-mandoforge-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(cancel_idempotent_status, StatusCode::OK);
}

#[tokio::test]
#[ignore = "requires MANDOFORGE_TEST_POSTGRES_URL"]
async fn postgres_agent_manager_delegation_readback_enforces_tenant_isolation() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _insecure_auth = EnvVarGuard::set("MANDOFORGE_INSECURE_DEV_AUTH", "1");
    let database_url = std::env::var("MANDOFORGE_TEST_POSTGRES_URL")
        .expect("MANDOFORGE_TEST_POSTGRES_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await
        .expect("connect bootstrap postgres");
    run_migrations(&bootstrap_pool)
        .await
        .expect("run migrations");

    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    for (tenant_id, label) in [(tenant_a, "a"), (tenant_b, "b")] {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tenant_id)
            .bind(format!("Delegation Readback Tenant {label}"))
            .bind(format!("deleg-rb-{label}-{}", tenant_id.simple()))
            .execute(&bootstrap_pool)
            .await
            .expect("insert test tenant");
    }
    drop(bootstrap_pool);

    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_a}'");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .after_connect(move |connection, _| {
            let tenant_setting = tenant_setting.clone();
            Box::pin(async move {
                connection.execute(tenant_setting.as_str()).await?;
                Ok(())
            })
        })
        .before_acquire(move |connection, _| {
            Box::pin(async move {
                let tenant_id = current_request_tenant_id(tenant_a);
                connection
                    .execute(format!("SET mandoforge.tenant_id = '{tenant_id}'").as_str())
                    .await?;
                Ok(true)
            })
        })
        .connect(&database_url)
        .await
        .expect("connect tenant-routed postgres");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = ProcessRole::Api;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool, tenant_a);
    state.tenant_id = tenant_a;
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let app = build_router(state.clone());

    let tenant_req = |method: &str, uri: &str, tenant_id: Uuid, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mandoforge-subject", "pg-admin")
            .header("x-mandoforge-roles", "admin")
            .header("x-mandoforge-tenant-id", tenant_id.to_string())
            .body(Body::from(body.to_string()))
            .expect("valid tenant request")
    };

    let agent_a: Agent = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/agents",
            tenant_a,
            json!({
                "name": "PG Pi Agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read"],
                "system_prompt": "PG tenant A"
            }),
        ),
    )
    .await;
    let def_a: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/workflow-definitions",
            tenant_a,
            json!({
                "name": "PG Pi Workflow",
                "entrypoint": format!("pg-pi-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": agent_a.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "pi",
                "release_state": "released"
            }),
        ),
    )
    .await;
    let run_a: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/workflow-runs",
            tenant_a,
            json!({
                "workflow_definition_id": def_a["id"],
                "input_payload": {"goal": "PG readback"}
            }),
        ),
    )
    .await;
    let run_a_id = Uuid::parse_str(run_a["id"].as_str().expect("run id")).expect("uuid");
    let session_a_id =
        Uuid::parse_str(run_a["primary_session_id"].as_str().expect("session id")).expect("uuid");
    let steps_a: Vec<Value> = request_json(
        app.clone(),
        tenant_req(
            "GET",
            &format!("/api/workflow-runs/{run_a_id}/steps"),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    let step_a_id = Uuid::parse_str(steps_a[0]["id"].as_str().expect("step id")).expect("uuid");
    let claimed_a: Value = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/workflow-step-runs/{step_a_id}/claim"),
            tenant_a,
            json!({
                "agent_id": agent_a.id,
                "worker_id": "pg-worker",
                "lease_seconds": 600
            }),
        ),
    )
    .await;
    let task_grant_a_id =
        Uuid::parse_str(claimed_a["task_grant"]["id"].as_str().expect("grant id")).expect("uuid");
    let context_packet_a_id = Uuid::parse_str(
        claimed_a["context_packet"]["id"]
            .as_str()
            .expect("packet id"),
    )
    .expect("uuid");

    let attempt_id = Uuid::new_v4();
    scope_request_tenant_id(tenant_a, async {
        let (_tok, _raw) = state
            .create_runtime_bridge_token(CreateRuntimeBridgeTokenInput {
                workflow_run_id: run_a_id,
                workflow_step_run_id: step_a_id,
                session_id: session_a_id,
                task_grant_id: task_grant_a_id,
                context_packet_id: context_packet_a_id,
                parent_bridge_token_id: None,
                attempt_id,
                worker_id: "pg-worker".to_string(),
                adapter_name: "pi".to_string(),
                allowed_surface: "mcp_bridge".to_string(),
                ttl_seconds: 300,
            })
            .await
            .expect("create pg bridge token");
        let now = Utc::now();
        let (_action, created) = state
            .claim_or_get_runtime_delegated_action(RuntimeDelegatedAction {
                id: Uuid::new_v4(),
                tenant_id: tenant_a,
                workflow_run_id: run_a_id,
                workflow_step_run_id: step_a_id,
                session_id: session_a_id,
                attempt_id,
                idempotency_key: "pg-action-1".to_string(),
                action_kind: "tool".to_string(),
                tool_name: "file.read".to_string(),
                tool_call_id: None,
                approval_id: None,
                status: "completed".to_string(),
                response_payload: json!({"ok": true}),
                created_at: now,
                updated_at: now,
            })
            .await
            .expect("create pg delegated action");
        assert!(created);
    })
    .await;

    // Tenant A reads its delegation snapshot from Postgres cleanly.
    let (status_a, body_a) = request_value(
        app.clone(),
        tenant_req(
            "GET",
            &format!("/api/workflow-runs/{run_a_id}/delegation"),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(
        status_a,
        StatusCode::OK,
        "tenant A readback failed: {body_a}"
    );
    assert_eq!(body_a["summary"]["active_bridge_token_count"], json!(1));
    assert_eq!(body_a["summary"]["delegated_action_count"], json!(1));
    assert!(
        !serde_json::to_string(&body_a)
            .unwrap()
            .contains("token_hash")
    );

    // Tenant B MUST NOT see Tenant A's workflow run delegation readback (404 via tenant RLS).
    let (status_b, body_b) = request_value(
        app,
        tenant_req(
            "GET",
            &format!("/api/workflow-runs/{run_a_id}/delegation"),
            tenant_b,
            json!({}),
        ),
    )
    .await;
    assert_eq!(
        status_b,
        StatusCode::NOT_FOUND,
        "tenant B must not read tenant A delegation snapshot: {body_b}"
    );
}
