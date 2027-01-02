use super::*;

#[tokio::test]
async fn delegated_runtime_capability_contract_fails_closed() {
    let app = test_app().await;
    let agents: Vec<Agent> = request_json(
        app.clone(),
        Request::builder()
            .uri("/api/agents")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let agent = agents.first().expect("seeded agent");

    // 1. Pre-action interception must fail closed on adapters without bridge interception (gemini).
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Requires pre-action interception",
                "entrypoint": "requires-pre-action",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "gemini",
                "runtime_capability_contract": {
                    "require_pre_action_interception": true
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("pre_action_interception"),
        "expected pre_action_interception error, got: {body}"
    );

    // 1b. Native hook requirement still fails closed on McpBridge adapters (claude_code).
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Requires native hook interception",
                "entrypoint": "requires-native-hook",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "runtime_capability_contract": {
                    "min_interception_mode": "native_hook"
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("min_interception_mode"),
        "expected min_interception_mode error, got: {body}"
    );

    // 2. Native resume requirement must fail closed on adapters lacking native_resume (gemini).
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Gemini native resume",
                "entrypoint": "gemini-native-resume",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "gemini",
                "runtime_capability_contract": {
                    "require_native_resume": true
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("native_resume"),
        "expected native_resume error, got: {body}"
    );

    // 3. Malformed capability contract field type fails closed.
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Bad contract type",
                "entrypoint": "bad-contract-type",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "runtime_capability_contract": {
                    "require_streaming_events": "yes"
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid runtime_capability_contract field type")
    );

    // 4. Valid contract satisfied by claude_code succeeds.
    let (status, definition) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/workflow-definitions",
            json!({
                "name": "Claude streaming + resume + cancel",
                "entrypoint": "claude-streaming-contract",
                "default_agent_id": agent.id,
                "execution_strategy": "delegated_runtime",
                "runtime_adapter": "claude_code",
                "runtime_capability_contract": {
                    "require_streaming_events": true,
                    "require_native_resume": true,
                    "require_active_cancel": true,
                    "max_parallel_agents": 4
                },
                "release_state": "released"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "unexpected response: {definition}");
    assert_eq!(definition["runtime_adapter"], json!("claude_code"));
}

#[tokio::test]
async fn delegated_runtime_cli_streams_events_before_exit_and_persists_external_ref_cursor() {
    let _env_guard = env_lock().lock().expect("env lock");
    let dir = test_workspace_root().join(format!("live-stream-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("create temp test dir");
    let ready_file = dir.join("event1.ready");
    let release_file = dir.join("release.gate");
    let shim_path = dir.join("fake-claude-streaming.sh");
    fs::write(
        &shim_path,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\n\
printf '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-live-123\",\"api_key\":\"secret-should-redact\"}}\\n'\n\
touch '{}'\n\
for _ in $(seq 1 100); do\n\
  if [ -f '{}' ]; then break; fi\n\
  sleep 0.05\n\
done\n\
printf '{{\"type\":\"result\",\"subtype\":\"success\",\"session_id\":\"claude-live-123\",\"result\":\"Live streaming finished.\",\"usage\":{{\"input_tokens\":10,\"output_tokens\":5}}}}\\n'\n",
            ready_file.display(),
            release_file.display()
        ),
    )
    .expect("write live streaming shim");
    #[cfg(unix)]
    fs::set_permissions(&shim_path, fs::Permissions::from_mode(0o755))
        .expect("chmod live streaming shim");

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS");

    let app = test_app().await;
    let run = create_delegated_runtime_test_run(
        app.clone(),
        "claude_code",
        "Verify live streaming before exit",
    )
    .await;
    let run_id = run["id"].as_str().expect("run id").to_string();
    let session_id = run["primary_session_id"]
        .as_str()
        .expect("session id")
        .to_string();
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id").to_string();
    let agent_id = steps[0]["agent_id"].as_str().expect("agent id").to_string();

    let run_app = app.clone();
    let run_step_id = step_id.clone();
    let run_task = tokio::spawn(async move {
        request_json::<Value>(
            run_app,
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-step-runs/{run_step_id}/run"),
                json!({
                    "agent_id": agent_id,
                    "worker_id": "streaming-worker",
                    "lease_seconds": 600
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await
    });

    // Wait until event #1 has been emitted while subprocess is STILL blocked on release_file.
    let mut observed_live = false;
    for _ in 0..80 {
        if ready_file.exists() {
            let events: Vec<SessionEvent> = request_json(
                app.clone(),
                Request::builder()
                    .uri(format!("/api/sessions/{session_id}/events"))
                    .header("x-mdn-agents-roles", "admin")
                    .body(Body::empty())
                    .expect("valid request"),
            )
            .await;
            if let Some(event) = events
                .iter()
                .find(|event| event.event_type == "runtime_adapter.event")
            {
                assert_eq!(event.payload["event"]["api_key"], json!("[REDACTED]"));
                assert_eq!(
                    event.payload["event"]["session_id"],
                    json!("claude-live-123")
                );
                let live_run: Value = request_json(
                    app.clone(),
                    Request::builder()
                        .uri(format!("/api/workflow-runs/{run_id}"))
                        .header("x-mdn-agents-roles", "admin")
                        .body(Body::empty())
                        .expect("valid request"),
                )
                .await;
                if live_run["external_run_ref"] == json!("claude-live-123")
                    && live_run["runtime_event_cursor"] == json!("event:1")
                {
                    assert_eq!(live_run["delegation_status"], json!("running"));
                    observed_live = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(
        observed_live,
        "expected live runtime_adapter.event, external_run_ref, and cursor before subprocess exit"
    );

    // Release the subprocess so it emits event #2 and completes.
    fs::write(&release_file, "go").expect("release gate");
    let run_response = run_task.await.expect("delegated step finished");
    assert_eq!(run_response["step"]["status"], json!("completed"));
    assert_eq!(
        run_response["step"]["external_run_ref"],
        json!("claude-live-123")
    );
    assert_eq!(
        run_response["step"]["runtime_event_cursor"],
        json!("event:2")
    );
    assert!(run_response["step"]["active_attempt_id"].is_string());

    let final_run: Value = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(final_run["delegation_status"], json!("completed"));
    assert_eq!(final_run["external_run_ref"], json!("claude-live-123"));
    assert_eq!(final_run["runtime_event_cursor"], json!("event:2"));

    let events: Vec<SessionEvent> = request_json(
        app,
        Request::builder()
            .uri(format!("/api/sessions/{session_id}/events"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert!(
        events
            .iter()
            .any(|e| e.event_type == "runtime.turn.started")
    );
    assert!(events.iter().any(|e| e.event_type == "runtime.final"));
    assert!(
        events
            .iter()
            .any(|e| e.event_type == "runtime.turn.completed")
    );
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn delegated_runtime_honors_event_ingestion_policies() {
    let _env_guard = env_lock().lock().expect("env lock");
    let dir = test_workspace_root().join(format!("policy-test-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("create temp dir");
    let shim_path = dir.join("fake-claude-policy.sh");
    fs::write(
        &shim_path,
        "#!/usr/bin/env bash\nset -euo pipefail\n\
printf '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-policy-1\"}\\n'\n\
printf '{\"type\":\"result\",\"subtype\":\"success\",\"session_id\":\"claude-policy-1\",\"result\":\"Policy checked.\"}\\n'\n",
    )
    .expect("write policy shim");
    #[cfg(unix)]
    fs::set_permissions(&shim_path, fs::Permissions::from_mode(0o755)).expect("chmod policy shim");

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS");

    for (policy, expect_raw, expect_normalized) in [
        ("normalized", true, true),
        ("raw_only", true, false),
        ("disabled", false, false),
    ] {
        let app = test_app().await;
        let agents: Vec<Agent> = request_json(
            app.clone(),
            Request::builder()
                .uri("/api/agents")
                .body(Body::empty())
                .expect("valid request"),
        )
        .await;
        let definition: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                "/api/workflow-definitions",
                json!({
                    "name": format!("Policy {policy}"),
                    "entrypoint": format!("policy-{policy}-{}", Uuid::new_v4()),
                    "default_agent_id": agents[0].id,
                    "execution_strategy": "delegated_runtime",
                    "runtime_adapter": "claude_code",
                    "event_ingestion_policy": policy,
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
                    "input_payload": {"goal": format!("check {policy}")}
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        let run_id = run["id"].as_str().expect("run id");
        let session_id = run["primary_session_id"].as_str().expect("session id");
        let steps: Vec<Value> = request_json(
            app.clone(),
            Request::builder()
                .uri(format!("/api/workflow-runs/{run_id}/steps"))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .expect("valid request"),
        )
        .await;
        let step_id = steps[0]["id"].as_str().expect("step id");
        let agent_id = steps[0]["agent_id"].as_str().expect("agent id");
        let run_response: Value = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-step-runs/{step_id}/run"),
                json!({
                    "agent_id": agent_id,
                    "worker_id": "policy-worker",
                    "lease_seconds": 600
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await;
        assert_eq!(run_response["step"]["status"], json!("completed"));
        assert_eq!(
            run_response["step"]["external_run_ref"],
            json!("claude-policy-1")
        );

        let events: Vec<SessionEvent> = request_json(
            app,
            Request::builder()
                .uri(format!("/api/sessions/{session_id}/events"))
                .header("x-mdn-agents-roles", "admin")
                .body(Body::empty())
                .expect("valid request"),
        )
        .await;
        let has_raw = events
            .iter()
            .any(|event| event.event_type == "runtime_adapter.event");
        let has_normalized = events.iter().any(|event| {
            matches!(
                event.event_type.as_str(),
                "runtime.turn.started" | "runtime.final" | "runtime.turn.completed"
            )
        });
        assert_eq!(
            has_raw, expect_raw,
            "raw event mismatch for policy={policy}"
        );
        assert_eq!(
            has_normalized, expect_normalized,
            "normalized event mismatch for policy={policy}"
        );
    }

    let _ = fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[tokio::test]
async fn delegated_runtime_active_cancellation_terminates_process_group_and_blocks_next_step() {
    let _env_guard = env_lock().lock().expect("env lock");
    let dir = test_workspace_root().join(format!("cancel-test-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("create cancel test dir");
    let started_file = dir.join("started.marker");
    let leaked_file = dir.join("descendant.leaked");
    let shim_path = dir.join("fake-claude-cancel.sh");
    fs::write(
        &shim_path,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\n\
printf '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-cancel-1\"}}\\n'\n\
(sleep 0.5; touch '{}') >/dev/null 2>&1 &\n\
touch '{}'\n\
sleep 30\n",
            leaked_file.display(),
            started_file.display()
        ),
    )
    .expect("write cancel shim");
    fs::set_permissions(&shim_path, fs::Permissions::from_mode(0o755)).expect("chmod cancel shim");

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "claude_code");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CLAUDE_CODE_ARGS");
    let _poll = EnvVarGuard::set("MDN_AGENTS_DELEGATED_CANCEL_POLL_MS", "50");
    let _grace = EnvVarGuard::set("MDN_AGENTS_ADAPTER_CANCEL_GRACE_MS", "150");

    let app = test_app().await;
    let run = create_delegated_runtime_test_run_with_graph(
        app.clone(),
        "claude_code",
        "Cancel in-flight CLI",
        "delegated_runtime",
        json!({
            "steps": [
                {"key": "first", "type": "delegated_runtime", "start": true},
                {"key": "second", "type": "delegated_runtime", "depends_on": ["first"]}
            ]
        }),
    )
    .await;
    let run_id = run["id"].as_str().expect("run id").to_string();
    let session_id = run["primary_session_id"]
        .as_str()
        .expect("session id")
        .to_string();
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id").to_string();
    let agent_id = steps[0]["agent_id"].as_str().expect("agent id").to_string();

    let run_app = app.clone();
    let run_step_id = step_id.clone();
    let run_task = tokio::spawn(async move {
        request_json::<Value>(
            run_app,
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-step-runs/{run_step_id}/run"),
                json!({
                    "agent_id": agent_id,
                    "worker_id": "cancel-worker",
                    "lease_seconds": 600
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await
    });

    for _ in 0..80 {
        if started_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(started_file.exists(), "CLI subprocess should have started");

    let cancel_response: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{run_id}/cancel"),
            json!({"reason": "operator abort"}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(cancel_response["status"], json!("cancelled"));
    assert_eq!(
        cancel_response["delegation_status"],
        json!("cancel_requested")
    );

    let step_response = tokio::time::timeout(Duration::from_secs(5), run_task)
        .await
        .expect("cancelled CLI step should terminate promptly")
        .expect("delegated step join");
    assert_eq!(step_response["step"]["status"], json!("cancelled"));
    assert_eq!(step_response["session"]["status"], json!("terminated"));

    let updated_run: Value = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(updated_run["status"], json!("cancelled"));
    assert_eq!(updated_run["delegation_status"], json!("cancelled"));

    let updated_steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert!(
        !updated_steps
            .iter()
            .any(|step| step["step_key"] == "second"),
        "cancelled workflow must not materialize downstream step"
    );

    let events: Vec<SessionEvent> = request_json(
        app,
        Request::builder()
            .uri(format!("/api/sessions/{session_id}/events"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert!(
        events
            .iter()
            .any(|event| event.event_type == "workflow.delegated_runtime.cancelled")
    );

    tokio::time::sleep(Duration::from_millis(650)).await;
    assert!(
        !leaked_file.exists(),
        "background descendant process survived cancellation"
    );
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn codex_app_server_delegated_runtime_persists_external_ref_and_cursor() {
    let codex_client = Arc::new(RecordingCodexAppServerClient::default());
    let app = test_app_with_codex_app_server(codex_client).await;

    let run = create_delegated_runtime_test_run(
        app.clone(),
        "codex_app_server",
        "Verify external_run_ref and cursor persistence.",
    )
    .await;
    let run_id = run["id"].as_str().expect("run id");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id");
    let agent_id = steps[0]["agent_id"].as_str().expect("agent id");

    let run_response: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent_id,
                "worker_id": "codex-cursor-worker",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(run_response["step"]["status"], json!("completed"));
    assert_eq!(
        run_response["step"]["external_run_ref"],
        json!("thread-1:turn-1")
    );
    assert_eq!(
        run_response["step"]["runtime_event_cursor"],
        json!("turn.poll:completed")
    );
    assert!(run_response["step"]["active_attempt_id"].is_string());

    let updated_run: Value = request_json(
        app,
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(updated_run["delegation_status"], json!("completed"));
    assert_eq!(updated_run["external_run_ref"], json!("thread-1:turn-1"));
    assert_eq!(
        updated_run["runtime_event_cursor"],
        json!("turn.poll:completed")
    );
}

#[tokio::test]
async fn cancelling_poll_pending_codex_app_server_run_interrupts_remote_turn() {
    check_pending_cancel("delegated_runtime").await;
}

#[tokio::test]
async fn cancelling_poll_pending_mixed_step_interrupts_remote_turn() {
    check_pending_cancel("native_steps").await;
}

#[tokio::test]
async fn cancelling_rearmed_mixed_step_clears_resumable_status() {
    check_rearmed_cancel(test_state_with_worker(Arc::new(InlineExecutionWorker))).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_cancelling_rearmed_mixed_step_clears_resumable_status() {
    check_rearmed_cancel(workflow_store_postgres_tests::postgres_workflow_store_state().await)
        .await;
}

async fn check_rearmed_cancel(state: AppState) {
    state.seed_demo_agent().await.unwrap();
    let run = create_delegated_runtime_test_run_with_graph(
        build_router(state.clone()),
        "codex_app_server",
        "Cancel between an approval decision and the next claim.",
        "native_steps",
        json!({"steps":[{"key":"resume","type":"delegated_runtime","start":true}]}),
    )
    .await;
    let id = serde_json::from_value(run["id"].clone()).unwrap();
    let mut step = state.list_workflow_step_runs(id).await.unwrap().remove(0);
    step.resume_after_event_seq = Some(1);
    state.update_workflow_step_run(step).await.unwrap();
    state
        .update_workflow_run_delegation_state(id, Some("running".into()), None, None)
        .await
        .unwrap();
    let (cancelled, _, _, _) = state.request_workflow_run_cancellation(id).await.unwrap();
    assert_eq!(cancelled.delegation_status.as_deref(), Some("cancelled"));
}

async fn check_pending_cancel(strategy: &str) {
    let codex_client = Arc::new(RecordingCodexAppServerClient::with_poll_statuses(vec![
        "running",
    ]));
    let app = test_app_with_codex_app_server(codex_client.clone()).await;

    let run = create_delegated_runtime_test_run_with_graph(
        app.clone(),
        "codex_app_server",
        "Interrupt nonterminal Codex App Server turn on cancel.",
        strategy,
        json!({"steps":[{"key":"poll","type":"delegated_runtime","start":true}]}),
    )
    .await;
    let run_id = run["id"].as_str().expect("run id");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id");
    let agent_id = steps[0]["agent_id"].as_str().expect("agent id");

    let run_response: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent_id,
                "worker_id": "codex-poll-worker",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(run_response["step"]["status"], json!("running"));

    let cancelled: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{run_id}/cancel"),
            json!({"reason": "cancel pending remote turn"}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(cancelled["status"], json!("cancelled"));

    let calls = codex_client.calls.lock().await.clone();
    assert!(
        calls.iter().any(|call| call == "interrupt:turn-1"),
        "expected remote interrupt_turn call for turn-1, got: {calls:?}"
    );
    assert_eq!(cancelled["delegation_status"], json!("cancelled"));

    let updated_steps: Vec<Value> = request_json(
        app,
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(updated_steps[0]["status"], json!("cancelled"));
}

#[derive(Default)]
pub(super) struct GatedPollCodexAppServerClient {
    calls: tokio::sync::Mutex<Vec<String>>,
    pub(super) poll_entered: tokio::sync::Notify,
    pub(super) release_poll: tokio::sync::Notify,
}

#[async_trait]
impl CodexAppServerClient for GatedPollCodexAppServerClient {
    async fn health_check(&self, _config: &CodexAppServerConfig) -> Result<(), AppError> {
        Ok(())
    }

    async fn create_thread(
        &self,
        _config: &CodexAppServerConfig,
        request: CodexThreadRequest,
    ) -> Result<CodexThreadResponse, AppError> {
        self.calls.lock().await.push("thread".to_string());
        Ok(CodexThreadResponse {
            thread_id: "thread-gated".to_string(),
            status: Some("created".to_string()),
            metadata: request.metadata,
        })
    }

    async fn create_turn(
        &self,
        _config: &CodexAppServerConfig,
        thread_id: &str,
        request: CodexTurnRequest,
    ) -> Result<CodexTurnResponse, AppError> {
        self.calls.lock().await.push(format!("turn:{thread_id}"));
        Ok(CodexTurnResponse {
            turn_id: "turn-gated".to_string(),
            thread_id: Some(thread_id.to_string()),
            status: Some("running".to_string()),
            result: json!({"message": request.message}),
        })
    }

    async fn get_turn_status(
        &self,
        _config: &CodexAppServerConfig,
        turn_id: &str,
    ) -> Result<CodexTurnResponse, AppError> {
        self.calls.lock().await.push(format!("poll:{turn_id}"));
        self.poll_entered.notify_waiters();
        self.release_poll.notified().await;
        Ok(CodexTurnResponse {
            turn_id: turn_id.to_string(),
            thread_id: Some("thread-gated".to_string()),
            status: Some("running".to_string()),
            result: json!({"message": "running"}),
        })
    }

    async fn interrupt_turn(
        &self,
        _config: &CodexAppServerConfig,
        turn_id: &str,
    ) -> Result<CodexInterruptResponse, AppError> {
        self.calls.lock().await.push(format!("interrupt:{turn_id}"));
        Ok(CodexInterruptResponse {
            turn_id: turn_id.to_string(),
            status: Some("interrupted".to_string()),
        })
    }

    async fn execute_command(
        &self,
        _config: &CodexAppServerConfig,
        turn_id: &str,
        request: CodexCommandRequest,
    ) -> Result<CodexCommandResponse, AppError> {
        self.calls.lock().await.push(format!("command:{turn_id}"));
        Ok(CodexCommandResponse {
            command_id: "command-gated".to_string(),
            status: Some("completed".to_string()),
            result: json!({"command": request.command, "args": request.args}),
        })
    }
}

#[tokio::test]
async fn cancelling_during_codex_app_server_poll_interrupts_remote_turn_and_settles_cancelled() {
    let codex_client = Arc::new(GatedPollCodexAppServerClient::default());
    let app = test_app_with_codex_app_server(codex_client.clone()).await;

    let run = create_delegated_runtime_test_run(
        app.clone(),
        "codex_app_server",
        "Honor cancellation received during status poll.",
    )
    .await;
    let run_id = run["id"].as_str().expect("run id").to_string();
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id").to_string();
    let agent_id = steps[0]["agent_id"].as_str().expect("agent id").to_string();

    let poll_entered = codex_client.poll_entered.notified();
    let run_app = app.clone();
    let run_step_id = step_id.clone();
    let run_task = tokio::spawn(async move {
        request_json::<Value>(
            run_app,
            json_request_with_headers(
                "POST",
                &format!("/api/workflow-step-runs/{run_step_id}/run"),
                json!({
                    "agent_id": agent_id,
                    "worker_id": "codex-inflight-cancel-worker",
                    "lease_seconds": 600
                }),
                &[("x-mdn-agents-roles", "operator")],
            ),
        )
        .await
    });

    poll_entered.await;

    let cancel_resp: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-runs/{run_id}/cancel"),
            json!({"reason": "cancel while polling"}),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(cancel_resp["status"], json!("cancelled"));
    assert_eq!(cancel_resp["delegation_status"], json!("cancel_requested"));

    // Release poll immediately so both the in-flight cancel watcher AND post-poll
    // settlement race are exercised cleanly.
    codex_client.release_poll.notify_waiters();

    let run_response = tokio::time::timeout(Duration::from_secs(5), run_task)
        .await
        .expect("delegated step settles promptly after cancel")
        .expect("join delegated step task");
    assert_eq!(run_response["step"]["status"], json!("cancelled"));
    assert_eq!(
        run_response["step"]["external_run_ref"],
        json!("thread-gated:turn-gated")
    );

    let updated_run: Value = request_json(
        app,
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(updated_run["status"], json!("cancelled"));
    assert_eq!(updated_run["delegation_status"], json!("cancelled"));

    let calls = codex_client.calls.lock().await.clone();
    assert_eq!(
        calls
            .iter()
            .filter(|call| *call == "interrupt:turn-gated")
            .count(),
        1,
        "expected exactly one remote interrupt_turn call for turn-gated, got: {calls:?}"
    );
}

#[tokio::test]
async fn streaming_agent_cli_preserves_lossy_decoding_for_non_utf8_output() {
    let _guard = env_lock().lock().expect("env lock");
    let dir = test_workspace_root().join(format!("nonutf8-cli-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("temp dir");
    let shim_path = dir.join("nonutf8-cli.sh");
    fs::write(
        &shim_path,
        "#!/bin/sh\nprintf '\\377\\376non-utf8-banner\\n'\nprintf '{\"type\":\"thread.started\",\"thread_id\":\"thread-nonutf8-1\"}\\n'\nexit 0\n",
    )
    .expect("write non-utf8 shim");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = fs::metadata(&shim_path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&shim_path, perms).expect("chmod");
    }

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "codex_cli");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CODEX_CLI_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CODEX_CLI_ARGS");

    let app = test_app().await;
    let run = create_delegated_runtime_test_run(
        app.clone(),
        "codex_cli",
        "Verify lossy UTF-8 streaming output.",
    )
    .await;
    let run_id = run["id"].as_str().expect("run id");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id");
    let agent_id = steps[0]["agent_id"].as_str().expect("agent id");

    let run_response: Value = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent_id,
                "worker_id": "nonutf8-worker",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(run_response["step"]["status"], json!("completed"));
    assert_eq!(
        run_response["step"]["external_run_ref"],
        json!("thread-nonutf8-1")
    );
    let stdout = run_response["step"]["output_payload"]["delegated_runtime"]["agent_cli"]["stdout"]
        .as_str()
        .unwrap_or_default();
    assert!(
        stdout.contains('\u{FFFD}') && stdout.contains("non-utf8-banner"),
        "expected lossy-decoded non-UTF-8 output, got: {stdout:?}"
    );
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn delegated_cli_error_preserves_streamed_step_handle_and_cursor() {
    let _guard = env_lock().lock().expect("env lock");
    let dir = test_workspace_root().join(format!("err-handle-cli-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).expect("temp dir");
    let shim_path = dir.join("err-handle-cli.sh");
    fs::write(
        &shim_path,
        "#!/bin/sh\nprintf '{\"type\":\"thread.started\",\"thread_id\":\"thread-err-preserve-1\"}\\n'\nprintf 'boom\\n' >&2\nexit 1\n",
    )
    .expect("write err handle shim");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = fs::metadata(&shim_path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&shim_path, perms).expect("chmod");
    }

    let _allow = EnvVarGuard::set("MDN_AGENTS_ALLOW_REQUESTED_AGENT_CLI_PROFILE", "1");
    let _profiles = EnvVarGuard::set("MDN_AGENTS_AGENT_CLI_ALLOWED_PROFILES", "codex_cli");
    let _cmd = EnvVarGuard::set(
        "MDN_AGENTS_AGENT_CLI_CODEX_CLI_COMMAND",
        shim_path.to_str().expect("utf8 path"),
    );
    let _args = EnvVarGuard::remove("MDN_AGENTS_AGENT_CLI_CODEX_CLI_ARGS");

    let app = test_app().await;
    let run = create_delegated_runtime_test_run(
        app.clone(),
        "codex_cli",
        "Preserve streamed handle on nonzero exit.",
    )
    .await;
    let run_id = run["id"].as_str().expect("run id");
    let steps: Vec<Value> = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}/steps"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    let step_id = steps[0]["id"].as_str().expect("step id");
    let agent_id = steps[0]["agent_id"].as_str().expect("agent id");

    let run_response: Value = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/workflow-step-runs/{step_id}/run"),
            json!({
                "agent_id": agent_id,
                "worker_id": "err-handle-worker",
                "lease_seconds": 600
            }),
            &[("x-mdn-agents-roles", "operator")],
        ),
    )
    .await;
    assert_eq!(run_response["step"]["status"], json!("requires_action"));
    assert_eq!(
        run_response["step"]["external_run_ref"],
        json!("thread-err-preserve-1")
    );
    assert_eq!(
        run_response["step"]["runtime_event_cursor"],
        json!("event:1")
    );
    assert_eq!(
        run_response["step"]["output_payload"]["delegated_runtime"]["external_run_ref"],
        json!("thread-err-preserve-1")
    );

    let updated_run: Value = request_json(
        app,
        Request::builder()
            .uri(format!("/api/workflow-runs/{run_id}"))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("valid request"),
    )
    .await;
    assert_eq!(
        updated_run["external_run_ref"],
        json!("thread-err-preserve-1")
    );
    assert_eq!(updated_run["runtime_event_cursor"], json!("event:1"));
    let _ = fs::remove_dir_all(dir);
}
