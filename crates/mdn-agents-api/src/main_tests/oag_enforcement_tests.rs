use super::*;
use crate::policy::{ExecutionLane, OagMode, OagPolicy};

async fn activate_oag_policy(state: &AppState, oag_policy: OagPolicy) {
    let mut policy = PolicyConfig::default();
    policy.oag_policy = oag_policy;
    state
        .activate_runtime_policy(Uuid::new_v4(), policy, 100)
        .await;
}

async fn create_org_and_team(app: &Router) -> (Organization, Team) {
    let org: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({
                "name": "OAG Test Org",
                "slug": format!("oag-org-{}", Uuid::new_v4())
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org.id),
            json!({
                "name": "OAG Test Team",
                "slug": format!("oag-team-{}", Uuid::new_v4())
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let _: ProviderAccess = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/provider-access", team.id),
            json!({
                "provider_name": "mock",
                "model_allowlist": ["mock-model"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    (org, team)
}

async fn create_mcp_server_record(
    app: &Router,
    team_id: Uuid,
    name: &str,
    transport: &str,
    config: Value,
) -> McpServerRecord {
    request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{team_id}/mcp-servers"),
            json!({
                "name": name,
                "transport": transport,
                "tool_allowlist": [
                    "describe_ontology",
                    "query_ontology",
                    "query_ontology_sql",
                    "apply_ontology_action",
                    "ontology_create_branch",
                    "ontology_analyze_change_impact",
                    "ontology_publish_workflow",
                    "ontology_run_published_workflow",
                    "ontology_save_rule",
                    "brand_new_future_mutation_tool"
                ],
                "config": config
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await
}

#[tokio::test]
async fn stage1_policy_yaml_enforces_strict_oag_by_default() {
    let _env = env_lock().lock().expect("env lock");
    let _oag_mode_guard = EnvVarGuard::remove("MDN_AGENTS_OAG_MODE");
    let policy_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../config/policy.stage1.yaml")
        .display()
        .to_string();
    let policy = load_policy_config(&policy_path)
        .await
        .expect("config/policy.stage1.yaml must load cleanly");
    assert_eq!(policy.oag_policy.mode, OagMode::Strict);
    assert!(policy.oag_policy.require_foundry_pinned_mcp);
    assert!(!policy.oag_policy.allow_policy_read_override);
    assert!(policy.oag_policy.fail_closed_write_classification);
    assert!(policy.oag_policy.require_task_grant_in_oag);
    for allowed in [
        "mcp.call",
        "semantic_object.fetch",
        "semantic_object.search",
        "semantic_link.expand",
        "artifact.create",
        "approval.request",
        "complete_task",
    ] {
        assert!(
            policy.oag_policy.allows_builtin_tool(allowed),
            "expected {allowed} in stage1 OAG allowlist"
        );
    }
    for forbidden in [
        "file.read",
        "file.write",
        "sql.get_schema",
        "sql.query",
        "shell.exec",
        "codex.exec",
        "agent_cli.exec",
        "http.request",
        "native.connector.call",
    ] {
        assert!(
            !policy.oag_policy.allows_builtin_tool(forbidden),
            "non-OAG tool {forbidden} must not be in stage1 OAG allowlist"
        );
    }
}

#[tokio::test]
async fn oag_strict_admission_blocks_non_oag_tools_static_override_and_unpinned_mcp() {
    let _env = env_lock().lock().expect("env lock");
    let _oag_mode_guard = EnvVarGuard::remove("MDN_AGENTS_OAG_MODE");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    activate_oag_policy(&state, OagPolicy::strict()).await;
    let app = build_router(state.clone());
    let (_org, team) = create_org_and_team(&app).await;

    let pinned_foundry = create_mcp_server_record(
        &app,
        team.id,
        "foundry-crm",
        "streamable_http",
        json!({
            "endpoint": "https://foundry.example/mcp/agent-core",
            "pinned_ontology": "CRM"
        }),
    )
    .await;
    let unpinned_mcp = create_mcp_server_record(
        &app,
        team.id,
        "unpinned-http-mcp",
        "streamable_http",
        json!({
            "endpoint": "https://other.example/mcp"
        }),
    )
    .await;
    let admin_profile_foundry = create_mcp_server_record(
        &app,
        team.id,
        "foundry-admin-mcp",
        "streamable_http",
        json!({
            "endpoint": "https://foundry.example/mcp/admin",
            "pinned_ontology": "CRM"
        }),
    )
    .await;

    // 1. Disallowed built-in tool rejected at admission
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "bad-sql-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["sql.query", "mcp.call"],
                "mcp_server_ids": [pinned_foundry.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("oag_disallowed_builtin_tools"),
        "{body}"
    );

    // 2. Static allow_ontology_write_without_prior_read rejected at admission
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "bad-override-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["mcp.call"],
                "tool_policy": { "allow_ontology_write_without_prior_read": true },
                "mcp_server_ids": [pinned_foundry.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("oag_static_read_override_forbidden"),
        "{body}"
    );

    // 3. Missing Foundry MCP binding rejected at admission
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "missing-mcp-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["mcp.call"],
                "mcp_server_ids": [],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("oag_missing_foundry_mcp_server"),
        "{body}"
    );

    // 4. Unpinned MCP server rejected at admission
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "unpinned-mcp-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["mcp.call"],
                "mcp_server_ids": [unpinned_mcp.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("oag_unpinned_or_non_foundry_mcp_server"),
        "{body}"
    );

    // 5. Compliant OAG agent with pinned Foundry MCP is admitted cleanly
    let oag_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "compliant-oag-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["mcp.call", "semantic_object.search", "artifact.create"],
                "mcp_server_ids": [pinned_foundry.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(oag_agent.mcp_server_ids, vec![pinned_foundry.id]);

    // 5b. FDE agent declaring Foundry MCP tools allowlisted on its bound governed MCP server is admitted;
    //     unallowlisted non-dotted tools are rejected.
    let fde_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "compliant-fde-oag-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["ontology_create_branch", "ontology_analyze_change_impact"],
                "mcp_server_ids": [pinned_foundry.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(fde_agent.mcp_server_ids, vec![pinned_foundry.id]);

    // The HTTP route refuses a tool that no bound server allows before this policy runs. Agents that
    // the server creates itself, such as workflow pack agents, reach the policy directly.
    let error = state
        .create_agent(
            serde_json::from_value(json!({
                "name": "unlisted-mcp-tool-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["unlisted_rogue_tool"],
                "mcp_server_ids": [pinned_foundry.id],
                "release_state": "active"
            }))
            .expect("create agent input"),
        )
        .await
        .expect_err("OAG refuses an unlisted tool");
    assert_eq!(error.status, StatusCode::FORBIDDEN, "{error:?}");
    assert!(
        error.message.contains("oag_disallowed_builtin_tools"),
        "{error:?}"
    );

    // 5c. Pure zero-tool active agent (no tools, no MCP) is admitted without blocking prompt-only workflows.
    let zero_tool_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "zero-tool-compliance-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": [],
                "mcp_server_ids": [],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert!(zero_tool_agent.tools.is_empty());

    // 6. Optional require_foundry_agent_core_profile rejects /mcp/admin and allows /mcp/agent-core
    let mut strict_profile = OagPolicy::strict();
    strict_profile.require_foundry_agent_core_profile = true;
    activate_oag_policy(&state, strict_profile).await;
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "admin-profile-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["mcp.call"],
                "mcp_server_ids": [admin_profile_foundry.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("require_foundry_agent_core_profile"),
        "{body}"
    );

    // 7. TaskGrant with non-OAG tools is rejected at WorkflowRun admission
    let wf_def: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Bad OAG Grant Workflow",
                "entrypoint": format!("bad-oag-grant-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": oag_agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": ["sql.query"],
                            "write": ["shell.exec"],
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
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": wf_def.id}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("oag_task_grant_disallowed_tools"),
        "{body}"
    );

    // Verify oag.policy_violation audit logs were emitted
    let audits = state.list_audit_logs(None).await.expect("audit logs");
    assert!(
        audits
            .iter()
            .filter(|log| log.action == crate::oag_policy::OAG_POLICY_VIOLATION_EVENT)
            .count()
            >= 5
    );
}

#[test]
fn oag_strict_choke_point_a_session_loop_filters_catalog_and_denies_without_grant() {
    let _env = env_lock().lock().expect("env lock");
    let _oag_mode_guard = EnvVarGuard::remove("MDN_AGENTS_OAG_MODE");
    let now = Utc::now();
    let agent = Agent {
        id: Uuid::new_v4(),
        name: "legacy-oag-agent".to_string(),
        kind: "worker".to_string(),
        team_id: None,
        project_id: None,
        runtime_profile_id: None,
        agent_role: "worker".to_string(),
        provider: "mock".to_string(),
        model: "mock-model".to_string(),
        system_prompt: String::new(),
        tools: vec![
            "file.read".to_string(),
            "file.write".to_string(),
            "sql.query".to_string(),
            "shell.exec".to_string(),
            "mcp.call".to_string(),
            "artifact.create".to_string(),
        ],
        tool_policy: json!({}),
        mcp_server_ids: vec![],
        skill_ids: vec![],
        workflow_pack_ids: vec![],
        remote_computer_profile: json!({}),
        semantic_scopes: json!({}),
        release_state: "active".to_string(),
        created_at: now,
    };
    let agent_version = AgentVersion {
        id: Uuid::new_v4(),
        agent_id: agent.id,
        version: 1,
        provider: "mock".to_string(),
        model: "mock-model".to_string(),
        system_prompt: String::new(),
        tools: agent.tools.clone(),
        tool_names: agent.tools.clone(),
        runtime_config: json!({}),
        approval_policy: json!({}),
        runtime_profile_id: None,
        runtime_profile_snapshot: json!({}),
        mcp_server_ids: vec![],
        skill_ids: vec![],
        workflow_pack_ids: vec![],
        remote_computer_profile: json!({}),
        semantic_scopes: json!({}),
        created_at: now,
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
        grantee_agent_id: Some(agent.id),
        grantee_session_id: None,
        agent_class: None,
        objective: "oag test".to_string(),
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
        tool_scope: json!({
            "read": ["file.read", "sql.query", "mcp.call"],
            "write": ["file.write", "shell.exec", "artifact.create"]
        }),
        connector_scope: json!({}),
        approval_policy: json!({}),
        external_effects: json!({}),
        context_packet_id: None,
        policy_revision_id: None,
        immutable_args_hash: None,
        audit_trace_id: None,
        created_at: now,
        updated_at: now,
    };
    let mut policy = PolicyConfig::default();
    policy.oag_policy = OagPolicy::strict();

    let with_grant = session_loop_runtime::provider_tool_names_for_session_policy(
        Some(&grant),
        &agent,
        &agent_version,
        &policy,
    );
    assert!(with_grant.contains(&"mcp.call".to_string()));
    assert!(with_grant.contains(&"artifact.create".to_string()));
    assert!(with_grant.contains(&"complete_task".to_string()));
    for forbidden in ["file.read", "file.write", "sql.query", "shell.exec"] {
        assert!(
            !with_grant.iter().any(|t| t == forbidden),
            "OAG strict catalog must strip {forbidden}"
        );
    }

    // Without TaskGrant, OAG strict mode denies ALL execution tools (only complete_task remains)
    let without_grant = session_loop_runtime::provider_tool_names_for_session_policy(
        None,
        &agent,
        &agent_version,
        &policy,
    );
    assert_eq!(without_grant, vec!["complete_task".to_string()]);
}

#[tokio::test]
async fn oag_strict_choke_points_b_c_d_block_direct_bridge_and_toctou_execution() {
    let _env = env_lock().lock().expect("env lock");
    let _oag_mode_guard = EnvVarGuard::remove("MDN_AGENTS_OAG_MODE");
    let state = test_state_with_worker(Arc::new(QueueBackedExecutionWorker));
    let app = build_router(state.clone());
    let (_org, team) = create_org_and_team(&app).await;

    let unpinned_mcp = create_mcp_server_record(
        &app,
        team.id,
        "unpinned-srv",
        "streamable_http",
        json!({"endpoint": "https://unpinned.example/mcp"}),
    )
    .await;

    // Create a legacy agent while OagMode::Off (simulating pre-existing DB row)
    let legacy_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "preexisting-oag-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": [
                    "file.read",
                    "file.write",
                    "sql.query",
                    "shell.exec",
                    "native.connector.call",
                    "mcp.call",
                    "artifact.create",
                    "semantic_object.search"
                ],
                "mcp_server_ids": [unpinned_mcp.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let wf_def: WorkflowDefinition = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Legacy Bridge Workflow",
                "entrypoint": format!("legacy-bridge-wf-{}", Uuid::new_v4()),
                "trigger_type": "manual",
                "default_agent_id": legacy_agent.id,
                "handoff_rules": {
                    "root_task_grant": {
                        "tool_scope": {
                            "read": ["file.read", "sql.query", "semantic_object.search", "mcp.call"],
                            "write": ["file.write", "shell.exec", "artifact.create"],
                            "external_write": ["native.connector.call"]
                        }
                    }
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let wf_run: WorkflowRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-runs",
            json!({"workflow_definition_id": wf_def.id}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let session_id = wf_run.primary_session_id;
    let grant_id = wf_run.root_task_grant_id.expect("root task grant");

    // Stage & approve a file.write job BEFORE enabling OAG strict (for Choke Point D TOCTOU test)
    let write_req: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/file.write/execute",
            json!({
                "session_id": session_id,
                "task_grant_id": grant_id,
                "args": {
                    "path": "toctou-escape.txt",
                    "content": "must never be written after OAG strict activates"
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(write_req["status"], "approval_required");
    let approval_id = Uuid::parse_str(write_req["approval_id"].as_str().unwrap()).unwrap();
    let _: Approval = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!("/api/approvals/{approval_id}/approve"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let queued_job = state
        .execution_queue
        .list()
        .await
        .unwrap()
        .into_iter()
        .find(|job| job.approval_id == approval_id)
        .expect("queued file.write execution job");

    // Now flip OAG policy to STRICT!
    activate_oag_policy(&state, OagPolicy::strict()).await;

    // Choke Point B: direct /api/tools/{name}/execute rejects every non-OAG tool & unpinned MCP
    for (tool, args) in [
        ("sql.query", json!({"sql": "SELECT 1"})),
        ("shell.exec", json!({"cmd": "echo escape"})),
        ("file.write", json!({"path": "escape.txt", "content": "x"})),
        (
            "native.connector.call",
            json!({
                "connector_id": "github-connector",
                "operation": "list",
                "side_effect_class": "external_write"
            }),
        ),
        (
            "mcp.call",
            json!({"server": "unpinned-srv", "tool": "query_ontology", "args": {}}),
        ),
    ] {
        let (st, body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/tools/{tool}/execute"),
                json!({
                    "session_id": session_id,
                    "task_grant_id": grant_id,
                    "args": args
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "Choke Point B must block {tool}: {body}"
        );
        assert!(
            body["error"]
                .as_str()
                .unwrap_or_default()
                .contains("oag.policy_violation"),
            "expected oag.policy_violation for {tool}: {body}"
        );
    }

    // Choke Point C: runtime_bridge tools/list strips non-OAG bridge tools
    let grant = state.get_task_grant(grant_id).await.unwrap();
    let bridge_tools =
        handlers::runtime_bridge::scoped_bridge_tools_for_session_grant(&state, session_id, &grant)
            .await
            .expect("scoped bridge tools");
    let bridge_names: Vec<&str> = bridge_tools
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(bridge_names.contains(&"forge_tool_mcp_call"));
    assert!(bridge_names.contains(&"forge_tool_artifact_create"));
    assert!(bridge_names.contains(&"forge_semantic_search"));
    for stripped in [
        "forge_tool_file_read",
        "forge_tool_file_write",
        "forge_tool_sql_query",
        "forge_tool_shell_exec",
        "forge_tool_native_connector_call",
    ] {
        assert!(
            !bridge_names.contains(&stripped),
            "Choke Point C must strip {stripped} from bridge tools/list: {bridge_names:?}"
        );
    }

    // Choke Point D: pre-approved file.write ExecutionJob MUST fail closed terminally on worker revalidation (TOCTOU)
    let worker_err = execution::run_execution_job(&state, queued_job.id, "oag-toctou-worker")
        .await
        .expect_err("worker must reject TOCTOU policy violation terminally");
    assert!(
        worker_err.message.contains("oag.policy_violation"),
        "expected TOCTOU error with oag.policy_violation, got {:?}",
        worker_err
    );
    let result_job = state
        .execution_queue
        .get(queued_job.id)
        .await
        .expect("failed execution job record");
    assert_eq!(result_job.status, ExecutionJobStatus::Failed);
    assert!(
        result_job
            .last_error
            .as_deref()
            .unwrap_or_default()
            .contains("oag.policy_violation"),
        "expected TOCTOU failure with oag.policy_violation, got {:?}",
        result_job.last_error
    );
    let escaped_file = state
        .workspace_root
        .join(session_id.to_string())
        .join("toctou-escape.txt");
    assert!(
        !escaped_file.exists(),
        "TOCTOU blocked file.write must never touch workspace"
    );

    let session_audits = state
        .list_audit_logs(Some(session_id))
        .await
        .expect("session audits");
    assert!(
        session_audits.iter().any(|log| log.action
            == crate::oag_policy::OAG_POLICY_VIOLATION_EVENT
            && log.details["stage"] == json!("execution_worker_revalidation")),
        "expected worker TOCTOU oag.policy_violation audit log"
    );
}

#[tokio::test]
async fn oag_strict_inverts_ontology_read_guard_and_disables_static_override() {
    let _env = env_lock().lock().expect("env lock");
    let _oag_mode_guard = EnvVarGuard::remove("MDN_AGENTS_OAG_MODE");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (_org, team) = create_org_and_team(&app).await;

    let foundry_server = create_mcp_server_record(
        &app,
        team.id,
        "foundry-oag-guard",
        "streamable_http",
        json!({
            "endpoint": "https://foundry.example/mcp/agent-core",
            "pinned_ontology": "Ops",
            "discovered_tools": [
                { "name": "describe_ontology", "annotations": { "readOnlyHint": true } },
                { "name": "query_ontology", "annotations": { "readOnlyHint": true } },
                { "name": "custom_mutating_named_query", "annotations": { "readOnlyHint": false, "destructiveHint": true } }
            ]
        }),
    )
    .await;

    // 1. Fail-closed classification check: unlisted Foundry write tools & unknown future tools are mutating!
    for mutating_tool in [
        "apply_ontology_action",
        "ontology_run_published_workflow",
        "ontology_publish_workflow",
        "ontology_save_rule",
        "brand_new_future_mutation_tool",
    ] {
        assert!(
            mcp_gateway::is_ontology_mutating_mcp_tool(mutating_tool, None, true),
            "{mutating_tool} must be classified as mutating under fail_closed=true"
        );
    }
    // Read-only allowlisted tools are NOT mutating unless annotated mutating
    for readonly_tool in [
        "describe_ontology",
        "query_ontology",
        "query_ontology_sql",
        "ontology_read_object",
        "ontology_follow_links",
        "ontology_semantic_search",
        "ontology_inspect_workflow_revisions",
    ] {
        assert!(
            !mcp_gateway::is_ontology_mutating_mcp_tool(readonly_tool, None, true),
            "{readonly_tool} must be classified as read-only"
        );
    }
    // Mutating MCP annotations override even an allowlisted name
    assert!(mcp_gateway::is_ontology_mutating_mcp_tool(
        "query_ontology",
        Some(&json!({"readOnlyHint": false})),
        true
    ));

    // Create agent with static allow_ontology_write_without_prior_read while Off, then switch to Strict
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "static-override-test-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["mcp.call"],
                "tool_policy": { "allow_ontology_write_without_prior_read": true },
                "mcp_server_ids": [foundry_server.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let session = state
        .create_session_with_scope(
            CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "oag inverted guard session".to_string(),
                message: None,
            },
            None,
            Some(foundry_server.id),
            Some("Ops".to_string()),
            crate::types::session::SessionOrigin::api(),
        )
        .await
        .expect("session");
    let agent_version = state.agent_version_for_session(session.id).await.unwrap();

    activate_oag_policy(&state, OagPolicy::strict()).await;

    // 2. Unlisted Foundry write tool (`ontology_run_published_workflow`) is BLOCKED without prior read,
    //    and static `allow_ontology_write_without_prior_read` is IGNORED!
    let blocked_receipt = ontology_read_guard::evaluate_ontology_read_before_action_guard(
        &state,
        session.id,
        &agent,
        Some(&agent_version),
        None,
        None,
        Some(&foundry_server),
        &McpCallRequest {
            server: "foundry-oag-guard".to_string(),
            tool: "ontology_run_published_workflow".to_string(),
            args: json!({"workflowId": "wf-1", "input": {"orderId": "ord-1"}}),
            ..Default::default()
        },
    )
    .await
    .expect("guard evaluates")
    .expect("mutating tool must produce guard receipt");
    assert!(blocked_receipt.is_blocked(), "{blocked_receipt:?}");
    assert!(
        blocked_receipt
            .blocker_codes
            .iter()
            .any(|c| c == "policy_read_override_disabled_by_oag"),
        "expected policy_read_override_disabled_by_oag in blockers: {blocked_receipt:?}"
    );

    // 3. Read-only tool (`query_ontology_sql`) is NOT gated by read-before-action
    let readonly_receipt = ontology_read_guard::evaluate_ontology_read_before_action_guard(
        &state,
        session.id,
        &agent,
        Some(&agent_version),
        None,
        None,
        Some(&foundry_server),
        &McpCallRequest {
            server: "foundry-oag-guard".to_string(),
            tool: "query_ontology_sql".to_string(),
            args: json!({"query": "SELECT 1"}),
            ..Default::default()
        },
    )
    .await
    .expect("guard evaluates");
    assert!(readonly_receipt.is_none());

    // 4. Approved audited emergency_grant STILL allows override in Strict mode
    let approved_emergency = Approval {
        id: Uuid::new_v4(),
        session_id: session.id,
        tool_call_id: None,
        action: "mcp.call".to_string(),
        risk_level: "critical".to_string(),
        reason: "incident recovery".to_string(),
        evidence: json!({}),
        decision_payload: json!({"emergency_ontology_read_override": true}),
        status: "approved".to_string(),
        expires_at: None,
        created_at: Utc::now(),
        decided_at: Some(Utc::now()),
    };
    let emergency_receipt = ontology_read_guard::evaluate_ontology_read_before_action_guard(
        &state,
        session.id,
        &agent,
        Some(&agent_version),
        None,
        Some(&approved_emergency),
        Some(&foundry_server),
        &McpCallRequest {
            server: "foundry-oag-guard".to_string(),
            tool: "ontology_publish_workflow".to_string(),
            args: json!({"id": "wf-1", "revision": 2}),
            ..Default::default()
        },
    )
    .await
    .expect("guard evaluates")
    .expect("receipt");
    assert!(emergency_receipt.is_overridden(), "{emergency_receipt:?}");
    assert_eq!(
        emergency_receipt.provenance_source.as_deref(),
        Some("emergency_grant")
    );
}

#[tokio::test]
async fn oag_coding_sandbox_lane_isolates_foundry_writes_and_audit_mode_logs_only() {
    let _env = env_lock().lock().expect("env lock");
    let _oag_mode_guard = EnvVarGuard::remove("MDN_AGENTS_OAG_MODE");
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    activate_oag_policy(&state, OagPolicy::strict()).await;
    let app = build_router(state.clone());
    let (_org, team) = create_org_and_team(&app).await;

    let foundry_server = create_mcp_server_record(
        &app,
        team.id,
        "foundry-business",
        "streamable_http",
        json!({
            "endpoint": "https://foundry.example/mcp/agent-core",
            "pinned_ontology": "Finance"
        }),
    )
    .await;

    // 1. coding_sandbox agent IS admitted with coding tools under Strict OAG
    let sandbox_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "swe-coding-sandbox-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["file.read", "file.write", "shell.exec", "mcp.call"],
                "tool_policy": { "execution_lane": "coding_sandbox" },
                "mcp_server_ids": [foundry_server.id],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        oag_policy::execution_lane_for_agent(&sandbox_agent, None).unwrap(),
        ExecutionLane::CodingSandbox
    );

    // 2. coding_sandbox agent CANNOT invoke mutating Foundry Ontology MCP actions (lane isolation!)
    let session = state
        .create_session_with_scope(
            CreateSession {
                agent_id: sandbox_agent.id,
                environment_id: None,
                title: "sandbox lane session".to_string(),
                message: None,
            },
            None,
            Some(foundry_server.id),
            Some("Finance".to_string()),
            crate::types::session::SessionOrigin::api(),
        )
        .await
        .expect("sandbox session");
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/tools/mcp.call/execute",
            json!({
                "session_id": session.id,
                "args": {
                    "server": "foundry-business",
                    "tool": "apply_ontology_action",
                    "args": { "action": "WireFunds", "input": { "amount": 999 } }
                }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("coding_sandbox_foundry_write_forbidden"),
        "{body}"
    );

    // 3. Disabling allow_coding_sandbox_lane rejects coding_sandbox agents cleanly
    let mut no_sandbox = OagPolicy::strict();
    no_sandbox.allow_coding_sandbox_lane = false;
    activate_oag_policy(&state, no_sandbox).await;
    let (st, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "blocked-sandbox-agent",
                "kind": "coding_sandbox",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["file.read"],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("oag_coding_sandbox_lane_disabled"),
        "{body}"
    );

    // 4. Audit mode emits oag.policy_violation (enforced=false) without blocking
    let audit_oag = OagPolicy {
        mode: OagMode::Audit,
        ..Default::default()
    };
    activate_oag_policy(&state, audit_oag).await;
    let audit_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "audit-mode-agent",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-model",
                "team_id": team.id,
                "tools": ["sql.query"],
                "release_state": "active"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let audits = state.list_audit_logs(None).await.expect("audits");
    assert!(
        audits.iter().any(|log| {
            log.action == crate::oag_policy::OAG_POLICY_VIOLATION_EVENT
                && log.resource_id == Some(audit_agent.id)
                && log.details["mode"] == json!("audit")
                && log.details["enforced"] == json!(false)
        }),
        "expected non-enforcing oag.policy_violation audit log in Audit mode"
    );
}
