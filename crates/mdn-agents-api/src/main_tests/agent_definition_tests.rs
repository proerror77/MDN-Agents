use super::*;

const ADMIN: &[(&str, &str)] = &[
    ("x-mdn-agents-subject", "admin-1"),
    ("x-mdn-agents-roles", "admin"),
];

async fn create_agent(app: &Router, body: Value) -> (StatusCode, Value) {
    request_value(
        app.clone(),
        json_request_with_headers("POST", "/api/agents", body, ADMIN),
    )
    .await
}

fn version_body(overrides: Value) -> Value {
    let mut body = json!({
        "provider": "mock",
        "model": "mock-1",
        "system_prompt": "Second version",
        "tools": ["file.read"],
        "runtime_config": {},
        "approval_policy": {},
        "mcp_server_ids": [],
        "skill_ids": [],
        "workflow_pack_ids": [],
        "remote_computer_profile": {},
        "semantic_scopes": {}
    });
    for (key, value) in overrides.as_object().expect("overrides object") {
        body[key] = value.clone();
    }
    body
}

fn unused(body: &Value) -> BTreeSet<(String, String)> {
    body["details"]["unused"]
        .as_array()
        .unwrap_or_else(|| panic!("response names the unused entries: {body}"))
        .iter()
        .map(|item| {
            (
                item["field"].as_str().expect("field").to_string(),
                item["entry"].as_str().expect("entry").to_string(),
            )
        })
        .collect()
}

fn entries(items: &[(&str, &str)]) -> BTreeSet<(String, String)> {
    items
        .iter()
        .map(|(field, entry)| (field.to_string(), entry.to_string()))
        .collect()
}

/// Creates a team that may use the mock provider and an MCP server with this allowlist.
async fn team_mcp_server(app: &Router, tool_allowlist: Value) -> (Uuid, Uuid) {
    let organization: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({"name": "Definition Org", "slug": format!("definition-{}", Uuid::new_v4())}),
            ADMIN,
        ),
    )
    .await;
    let team: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", organization.id),
            json!({"name": "Definition Team", "slug": format!("definition-{}", Uuid::new_v4())}),
            ADMIN,
        ),
    )
    .await;
    let _: ProviderAccess = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/provider-access", team.id),
            json!({"provider_name": "mock", "model_allowlist": ["mock-1"]}),
            ADMIN,
        ),
    )
    .await;
    let server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "foundry-crm",
                "transport": "streamable_http",
                "tool_allowlist": tool_allowlist,
                "config": {
                    "endpoint": "https://foundry.example/mcp/agent-core",
                    "pinned_ontology": "CRM"
                }
            }),
            ADMIN,
        ),
    )
    .await;
    (team.id, server.id)
}

#[tokio::test]
async fn create_agent_names_every_entry_that_the_server_does_not_use() {
    let app = build_router(test_state_with_worker(Arc::new(InlineExecutionWorker)));

    let (status, body) = create_agent(
        &app,
        json!({
            "name": "Order desk",
            "provider": "mock",
            "model": "mock-1",
            "tools": ["file.read", "lookup_order", "semantic.object.search"],
            "runtime_config": {
                "inputs_schema": {"type": "object"},
                "context_items": [],
                "effects": []
            },
            "tool_policy": {
                "require_approval_for_high_risk": true,
                "blocked_tools": ["shel.exec"],
                "approval_required": ["file.write", {"tool": "file.wrte", "risk": "high"}]
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "agent_definition_unused_entries");
    assert_eq!(
        unused(&body),
        entries(&[
            ("tools", "lookup_order"),
            ("tools", "semantic.object.search"),
            ("runtime_config", "inputs_schema"),
            ("runtime_config", "context_items"),
            ("runtime_config", "effects"),
            ("tool_policy", "require_approval_for_high_risk"),
            ("tool_policy.blocked_tools", "shel.exec"),
            ("tool_policy.approval_required", "file.wrte"),
        ])
    );
    let message = body["error"].as_str().expect("error message");
    assert!(message.contains("lookup_order"), "{message}");
    assert!(message.contains("effects"), "{message}");
}

#[tokio::test]
async fn create_agent_version_refuses_unused_entries_and_keeps_the_current_version() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (status, agent) = create_agent(
        &app,
        json!({"name": "Order desk", "provider": "mock", "model": "mock-1", "tools": ["file.read"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = Uuid::parse_str(agent["id"].as_str().expect("agent id")).expect("agent uuid");

    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/agents/{agent_id}/versions"),
            version_body(json!({
                "tools": ["lookup_order"],
                "runtime_config": {"input_schema": {"type": "object"}},
                "approval_policy": {"approval_required_tools": ["file.write"]}
            })),
            ADMIN,
        ),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        unused(&body),
        entries(&[
            ("tools", "lookup_order"),
            ("runtime_config", "input_schema"),
            ("approval_policy", "approval_required_tools"),
        ])
    );
    assert_eq!(
        state
            .current_agent_version(agent_id)
            .await
            .expect("current version")
            .version,
        1
    );
}

#[tokio::test]
async fn policy_rules_that_the_server_cannot_read_are_refused() {
    let app = build_router(test_state_with_worker(Arc::new(InlineExecutionWorker)));

    let (status, body) = create_agent(
        &app,
        json!({
            "name": "Order desk",
            "provider": "mock",
            "model": "mock-1",
            "tools": ["file.write", "shell.exec"],
            "tool_policy": {
                "blocked_tools": "shell.exec",
                "approval_required": [{"name": "file.write"}]
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        unused(&body),
        entries(&[
            ("tool_policy.blocked_tools", "\"shell.exec\""),
            ("tool_policy.approval_required", "{\"name\":\"file.write\"}"),
        ])
    );
}

/// A value without keys has no unused key, but the server cannot read a setting from it either.
#[tokio::test]
async fn settings_that_are_not_objects_are_refused_for_a_new_agent() {
    let app = build_router(test_state_with_worker(Arc::new(InlineExecutionWorker)));
    for field in [
        "runtime_config",
        "tool_policy",
        "remote_computer_profile",
        "semantic_scopes",
    ] {
        let mut definition = json!({"name": "Order desk", "provider": "mock", "model": "mock-1"});
        definition[field] = json!(["file.read"]);
        let (status, body) = create_agent(&app, definition).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}: {body}");
        let message = body["error"].as_str().expect("error message");
        assert!(message.contains(field), "{message}");
    }
}

/// An agent without `mcp_server_ids` can use every MCP server of its team.
#[tokio::test]
async fn a_definition_may_name_tools_of_the_mcp_servers_that_the_agent_can_use() {
    let app = build_router(test_state_with_worker(Arc::new(InlineExecutionWorker)));
    let (team_id, crm) =
        team_mcp_server(&app, json!(["query_ontology", "apply_ontology_action"])).await;
    let erp: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{team_id}/mcp-servers"),
            json!({
                "name": "foundry-erp",
                "transport": "streamable_http",
                "tool_allowlist": ["query_ontology"],
                "config": {
                    "endpoint": "https://foundry.example/mcp/agent-core",
                    "pinned_ontology": "ERP"
                }
            }),
            ADMIN,
        ),
    )
    .await;
    let definition = |team: Value, servers: Value| {
        json!({
            "name": "CRM reader",
            "team_id": team,
            "provider": "mock",
            "model": "mock-1",
            "tools": ["mcp.call", "query_ontology"],
            "tool_policy": {"blocked_tools": ["apply_ontology_action"]},
            "mcp_server_ids": servers
        })
    };

    for servers in [json!([crm]), json!([])] {
        let (status, body) = create_agent(&app, definition(json!(team_id), servers)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    let (status, body) = create_agent(&app, definition(json!(team_id), json!([erp.id]))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        unused(&body),
        entries(&[("tool_policy.blocked_tools", "apply_ontology_action")])
    );

    let (status, body) = create_agent(&app, definition(Value::Null, json!([]))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        unused(&body),
        entries(&[
            ("tools", "query_ontology"),
            ("tool_policy.blocked_tools", "apply_ontology_action"),
        ])
    );
}

/// An agent without a team reaches MCP tools through the static gateway. The gateway has no tool
/// list, so the server cannot tell which names in a rule are wrong.
#[tokio::test]
async fn a_rule_may_name_any_tool_when_the_agent_uses_the_static_mcp_gateway() {
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.mcp_gateway_config = Some(McpGatewayConfig {
        endpoint: "http://mcp.test".to_string(),
        timeout_seconds: 5,
        allowed_servers: vec!["crm".to_string()],
    });
    let app = build_router(state);
    let (team_id, server_id) = team_mcp_server(&app, json!(["query_ontology"])).await;
    let definition = |overrides: Value| {
        let mut body = json!({
            "name": "CRM reader",
            "provider": "mock",
            "model": "mock-1",
            "tools": ["mcp.call"],
            "tool_policy": {"blocked_tools": ["apply_ontology_action"]}
        });
        for (key, value) in overrides.as_object().expect("overrides object") {
            body[key] = value.clone();
        }
        body
    };

    let (status, body) = create_agent(&app, definition(json!({}))).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // The runtime does not read the names of MCP tools in `tools`.
    let unknown_tool = json!({"tools": ["mcp.call", "lookup_order"]});
    let (status, body) = create_agent(&app, definition(unknown_tool)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(unused(&body), entries(&[("tools", "lookup_order")]));

    // These agents do not use the static gateway.
    for overrides in [
        json!({"team_id": team_id}),
        json!({"mcp_server_ids": [server_id]}),
    ] {
        let (status, body) = create_agent(&app, definition(overrides)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            unused(&body),
            entries(&[("tool_policy.blocked_tools", "apply_ontology_action")])
        );
    }
}

#[tokio::test]
async fn labels_written_by_the_server_are_accepted_only_unchanged() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (status, agent) = create_agent(
        &app,
        json!({
            "name": "Foundry FDE",
            "provider": "mock",
            "model": "mock-1",
            "fde_profile": "foundry_fde"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = Uuid::parse_str(agent["id"].as_str().expect("agent id")).expect("agent uuid");
    let current = state
        .current_agent_version(agent_id)
        .await
        .expect("current version");
    let copy = json!({
        "tools": current.tools,
        "runtime_config": current.runtime_config,
        "approval_policy": current.approval_policy
    });
    let post = |body: Value| {
        request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/agents/{agent_id}/versions"),
                version_body(body),
                ADMIN,
            ),
        )
    };

    let (status, body) = post(copy.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let mut changed = copy;
    changed["runtime_config"]["default_fde_mode"] = json!("workflow_authoring");
    changed["approval_policy"]["direct_production_write"] = json!("allow");
    let (status, body) = post(changed).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        unused(&body),
        entries(&[
            ("runtime_config", "default_fde_mode"),
            ("approval_policy", "direct_production_write"),
        ])
    );
}

#[tokio::test]
async fn stored_versions_with_unused_entries_still_load_but_cannot_be_published_again() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let agent = state
        .create_agent(
            serde_json::from_value(json!({
                "name": "Older agent",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "lookup_order"],
                "runtime_config": {"inputs_schema": {"type": "object"}}
            }))
            .expect("create agent input"),
        )
        .await
        .expect("internal callers are not checked");

    let session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({"agent_id": agent.id, "title": "older agent"}),
            ADMIN,
        ),
    )
    .await;
    assert_eq!(session.agent_id, agent.id);

    let version: AgentVersion = request_json(
        app.clone(),
        json_request_with_headers(
            "GET",
            &format!("/api/agents/{}/versions/1", agent.id),
            Value::Null,
            ADMIN,
        ),
    )
    .await;
    assert_eq!(version.tools, ["file.read", "lookup_order"]);
    assert_eq!(
        version.runtime_config,
        json!({"inputs_schema": {"type": "object"}})
    );

    let publish = |body: Value| {
        request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/agents/{}/versions", agent.id),
                version_body(body),
                ADMIN,
            ),
        )
    };
    let unchanged = json!({"tools": version.tools, "runtime_config": version.runtime_config});
    let (status, body) = publish(unchanged).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        unused(&body),
        entries(&[
            ("tools", "lookup_order"),
            ("runtime_config", "inputs_schema")
        ])
    );
    let (status, body) = publish(json!({"tools": ["file.read"]})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["version"], 2);
}

/// The catalog that the model provider receives and the public tool list must both stay valid in
/// a definition. A tool added to either one is accepted without a change to the admission rule.
#[tokio::test]
async fn every_tool_that_the_server_offers_is_accepted() {
    let app = build_router(test_state_with_worker(Arc::new(InlineExecutionWorker)));
    let listed: Value = request_json(
        app.clone(),
        json_request_with_headers("GET", "/api/tools", Value::Null, ADMIN),
    )
    .await;
    let tools: BTreeSet<String> = listed
        .as_array()
        .expect("tool list")
        .iter()
        .map(|tool| tool["name"].as_str().expect("tool name").to_string())
        .chain(default_provider_tool_names())
        .collect();
    assert!(tools.contains("complete_task") && tools.contains("agent_cli.exec"));

    let (status, body) = create_agent(
        &app,
        json!({"name": "Everything", "provider": "mock", "model": "mock-1", "tools": tools}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// Agent Builder writes an approval rule for each of these tools. An unknown tool counts as a write.
#[tokio::test]
async fn the_mcp_server_list_names_the_tools_that_can_change_data() {
    let app = build_router(test_state_with_worker(Arc::new(InlineExecutionWorker)));
    let (team_id, server_id) = team_mcp_server(
        &app,
        json!(["query_ontology", "apply_ontology_action", "future_tool"]),
    )
    .await;

    let servers: Value = request_json(
        app,
        json_request_with_headers(
            "GET",
            &format!("/api/teams/{team_id}/mcp-servers"),
            Value::Null,
            ADMIN,
        ),
    )
    .await;

    assert_eq!(servers[0]["id"], json!(server_id));
    assert_eq!(
        servers[0]["write_tools"],
        json!(["apply_ontology_action", "future_tool"])
    );
}

#[tokio::test]
async fn published_ontology_settings_select_sessions_without_an_explicit_ontology() {
    let app = build_router(test_state_with_worker(Arc::new(InlineExecutionWorker)));
    for key in ["target_ontology", "ontology", "pinned_ontology"] {
        let config = json!({(key): "Orders"});
        let (status, agent) = create_agent(
            &app,
            json!({
                "name": format!("Orders via {key}"), "provider": "mock", "model": "mock-1",
                "runtime_config": config
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{key}: {agent}");
        let agent_id = agent["id"].as_str().unwrap();
        let (status, version) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/agents/{agent_id}/versions"),
                version_body(json!({"runtime_config": config})),
                ADMIN,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{key}: {version}");
        assert_eq!(version["runtime_config"], config);

        let session: Session = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/sessions",
                json!({"agent_id":agent_id, "title":key}),
                ADMIN,
            ),
        )
        .await;
        assert!(session.target_ontology.is_none());
        for (filter, expected) in [("Orders", true), ("Inventory", false)] {
            let sessions: Vec<Session> = request_json(
                app.clone(),
                json_request_with_headers(
                    "GET",
                    &format!("/api/sessions?target_ontology={filter}"),
                    Value::Null,
                    ADMIN,
                ),
            )
            .await;
            assert_eq!(
                sessions.iter().any(|row| row.id == session.id),
                expected,
                "{key} with {filter}"
            );
        }
    }
}
