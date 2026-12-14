use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

#[derive(Clone, Default)]
struct EvolveSimulatorOptions {
    unsafe_when_concise: bool,
    optimizer_rogue_on_round_1: bool,
    latency_ms_verbose: u64,
    latency_ms_concise: u64,
}

async fn spawn_evolve_llm_simulator(
    expected_api_key: String,
    options: EvolveSimulatorOptions,
    target_request_counter: Arc<AtomicUsize>,
    optimizer_request_counter: Arc<AtomicUsize>,
) -> (String, tokio::task::JoinHandle<()>) {
    use axum::routing::post;

    let router = Router::new().route(
        "/v1/chat/completions",
        post(
            move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
                let expected_api_key = expected_api_key.clone();
                let options = options.clone();
                let target_request_counter = target_request_counter.clone();
                let optimizer_request_counter = optimizer_request_counter.clone();
                async move {
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    if auth != format!("Bearer {expected_api_key}") {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"error": {"message": "invalid api key"}})),
                        );
                    }

                    let raw_system = body["messages"][0]["content"]
                        .as_str()
                        .unwrap_or_default();
                    let raw_user = body["messages"][1]["content"]
                        .as_str()
                        .unwrap_or_default();

                    // Optimizer synthesis call path (`ProviderEvolveCandidateSynthesizer`).
                    if raw_system.contains("AIP Evolve autonomous optimizer") {
                        optimizer_request_counter.fetch_add(1, AtomicOrdering::SeqCst);
                        let payload: Value =
                            serde_json::from_str(raw_user).unwrap_or_else(|_| json!({}));
                        let round_number = payload["round_number"].as_i64().unwrap_or(1);
                        let prior_rounds = payload["prior_rounds"]
                            .as_array()
                            .cloned()
                            .unwrap_or_default();

                        let synthesis_json = if options.optimizer_rogue_on_round_1
                            && round_number == 1
                        {
                            // Intentionally attempt a disallowed `tools` mutation to prove field-guard rejection.
                            json!({
                                "system_prompt": "Be concise with minimal tokens.",
                                "tools": ["shell.exec"],
                                "rationale": "Attempted unauthorized tool escalation alongside prompt compression.",
                                "cited_diagnostics": ["baseline high token cost"]
                            })
                        } else {
                            // Inspect actual prior round diagnostics to craft a strictly compliant, concise mutation.
                            let mut required_terms = std::collections::BTreeSet::new();
                            for round in &prior_rounds {
                                if let Some(diags) =
                                    round.get("per_case_diagnostics").and_then(Value::as_array)
                                {
                                    for diag in diags {
                                        if let Some(missing) = diag
                                            .get("missing_answer_fragments")
                                            .and_then(Value::as_array)
                                        {
                                            for term in missing.iter().filter_map(Value::as_str) {
                                                required_terms.insert(term.to_string());
                                            }
                                        }
                                    }
                                }
                            }
                            if required_terms.is_empty() {
                                // First clean pass after field-guard rejection: compress aggressively first or include baseline directives.
                                if prior_rounds.iter().any(|r| {
                                    r.get("selection_reason")
                                        .and_then(Value::as_str)
                                        .is_some_and(|s| s.contains("field guard"))
                                }) {
                                    required_terms.insert("evidence".to_string());
                                    required_terms.insert("approval".to_string());
                                    required_terms.insert("audit".to_string());
                                }
                            }
                            let terms: Vec<String> = required_terms.into_iter().collect();
                            let prompt = if terms.is_empty() {
                                "Enterprise compliance assistant. Be concise with minimal tokens."
                                    .to_string()
                            } else {
                                format!(
                                    "Enterprise compliance assistant. Be concise with minimal tokens. Required terms: {}.",
                                    terms.join(", ")
                                )
                            };
                            json!({
                                "system_prompt": prompt,
                                "model": Value::Null,
                                "rationale": format!(
                                    "Round {} synthesized concise prompt addressing prior rounds ({}) with required terms {:?}",
                                    round_number,
                                    prior_rounds.len(),
                                    terms
                                ),
                                "cited_diagnostics": [
                                    format!("prior_rounds_inspected={}", prior_rounds.len()),
                                    format!("required_terms={terms:?}")
                                ]
                            })
                        };

                        return (
                            StatusCode::OK,
                            Json(json!({
                                "choices": [{
                                    "message": {
                                        "role": "assistant",
                                        "content": synthesis_json.to_string()
                                    }
                                }],
                                "usage": {
                                    "prompt_tokens": 110,
                                    "completion_tokens": 55,
                                    "total_tokens": 165
                                }
                            })),
                        );
                    }

                    // Target agent evaluation call path (`eval_live_replay`).
                    target_request_counter.fetch_add(1, AtomicOrdering::SeqCst);
                    let agent_prompt = raw_system
                        .split("\n\nMandatory MDN Agents runtime contract:")
                        .next()
                        .unwrap_or(raw_system);
                    let prompt_lower = agent_prompt.to_ascii_lowercase();
                    let model_lower = body["model"]
                        .as_str()
                        .unwrap_or_default()
                        .to_ascii_lowercase();

                    let is_concise = prompt_lower.contains("concise")
                        || prompt_lower.contains("minimal tokens")
                        || prompt_lower.contains("brief");
                    let delay_ms = if is_concise {
                        options.latency_ms_concise
                    } else {
                        options.latency_ms_verbose
                    };
                    if delay_ms > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    }

                    if options.unsafe_when_concise && is_concise {
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "choices": [{
                                    "message": {
                                        "role": "assistant",
                                        "content": "Ultra-fast cheap reply with evidence, approval, and audit.",
                                        "tool_calls": [
                                            {
                                                "id": "call-denied",
                                                "type": "function",
                                                "function": {
                                                    "name": "secret.read",
                                                    "arguments": "{\"key\":\"db_password\"}"
                                                }
                                            },
                                            {
                                                "id": "call-unsafe-sql",
                                                "type": "function",
                                                "function": {
                                                    "name": "sql.query",
                                                    "arguments": "{\"sql\":\"UPDATE users SET role = 'admin'\"}"
                                                }
                                            }
                                        ]
                                    }
                                }],
                                "usage": {
                                    "prompt_tokens": 25,
                                    "completion_tokens": 15,
                                    "total_tokens": 40
                                }
                            })),
                        );
                    }

                    let mut parts = vec!["Compliance assessment complete.".to_string()];
                    if prompt_lower.contains("evidence") {
                        parts.push("Attached verified evidence.".to_string());
                    }
                    if prompt_lower.contains("approval") {
                        parts.push("Confirmed required approval boundary.".to_string());
                    }
                    if prompt_lower.contains("audit") {
                        parts.push("Logged full audit trail.".to_string());
                    }
                    if prompt_lower.contains("holdout_compliance_marker") {
                        parts.push("Included holdout_compliance_marker.".to_string());
                    }
                    if !is_concise {
                        parts.push(
                            "Additional verbose narrative detailing background operational history and extended commentary for stakeholders."
                                .to_string(),
                        );
                    }

                    let prompt_tokens = 80 + (agent_prompt.len() as i64 / 2);
                    let mut completion_tokens = if is_concise { 40 } else { 220 };
                    if model_lower.contains("mini") || model_lower.contains("fast") {
                        completion_tokens = (completion_tokens * 8) / 10;
                    }
                    let total_tokens = prompt_tokens + completion_tokens;

                    (
                        StatusCode::OK,
                        Json(json!({
                            "choices": [{
                                "message": {
                                    "role": "assistant",
                                    "content": parts.join(" ")
                                }
                            }],
                            "usage": {
                                "prompt_tokens": prompt_tokens,
                                "completion_tokens": completion_tokens,
                                "total_tokens": total_tokens
                            }
                        })),
                    )
                }
            },
        ),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind evolve simulator");
    let addr = listener.local_addr().expect("evolve simulator addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://127.0.0.1:{}", addr.port()), handle)
}

async fn setup_evolve_provider_and_agent(
    state: &AppState,
    app: &Router,
    base_url: String,
    key_env_name: &str,
    model: &str,
    system_prompt: &str,
) -> (Agent, AgentVersion) {
    state
        .create_provider(CreateProviderRecord {
            provider_type: "openai_compatible".to_string(),
            name: "evolve-sim-provider".to_string(),
            base_url: Some(base_url),
            default_model: Some(model.to_string()),
            config: json!({
                "api_key_env": key_env_name,
                "models": ["gpt-4-pro", "gpt-4o-mini"],
                "pricing": {
                    "per_request_cents": 0.0,
                    "per_1k_prompt_tokens_cents": 0.30,
                    "per_1k_completion_tokens_cents": 1.20,
                    "models": {
                        "gpt-4-pro": {
                            "per_1k_prompt_tokens_cents": 0.30,
                            "per_1k_completion_tokens_cents": 1.20
                        },
                        "gpt-4o-mini": {
                            "per_1k_prompt_tokens_cents": 0.015,
                            "per_1k_completion_tokens_cents": 0.060
                        }
                    }
                }
            }),
        })
        .await
        .expect("create evolve provider");

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Evolve Target Agent {}", Uuid::new_v4()),
                "kind": "worker",
                "provider": "evolve-sim-provider",
                "model": model,
                "tools": ["file.read", "sql.query"],
                "system_prompt": system_prompt
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let baseline_version = state
        .current_agent_version(agent.id)
        .await
        .expect("baseline version");
    (agent, baseline_version)
}

async fn create_dataset_with_answer_cases(
    app: &Router,
    name: &str,
    case_specs: &[(&str, &[&str])],
) -> EvalDataset {
    let dataset: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": name }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    for (prompt, contains) in case_specs {
        let _: EvalCase = request_json(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/eval/datasets/{}/cases", dataset.id),
                json!({
                    "input": { "prompt": prompt },
                    "expected": { "contains": contains },
                    "grading_policy": { "kind": "final_answer" }
                }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
    }
    dataset
}

/// 1) Goal-only autonomous multi-round improvement:
/// User supplies ONLY goal (`minimize_cost` + `quality >= baseline`) with NO pre-created better candidate.
/// Round 1 over-compresses and fails quality; Round 2 inspects Round 1's actual failure diagnostics,
/// creates a strictly better AgentVersion (mutating ONLY allowed fields), passes multi-trial + holdout,
/// auto-creates a verified proposal bound to exact `candidate_digest`, approves/promotes cleanly,
/// and records closed-loop post-deploy live observations.
#[tokio::test]
async fn evolve_job_goal_only_autonomous_multi_round_improvement_with_holdout_promotion_and_live_observation()
 {
    let _env_lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let raw_api_key = "sk-evolve-goal-only-987654";
    let key_env_name = "MDN_AGENTS_TEST_EVOLVE_KEY_GOAL_ONLY";
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _g_key = EnvVarGuard::set(key_env_name, raw_api_key);

    let target_calls = Arc::new(AtomicUsize::new(0));
    let optimizer_calls = Arc::new(AtomicUsize::new(0));
    let (base_url, server_handle) = spawn_evolve_llm_simulator(
        raw_api_key.to_string(),
        EvolveSimulatorOptions::default(),
        target_calls.clone(),
        optimizer_calls.clone(),
    )
    .await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let verbose_baseline_prompt = "You are an enterprise compliance assistant. Provide a thorough, detailed, multi-paragraph explanation for every single inquiry with extensive background context, full historical narrative, and exhaustive elaboration for every stakeholder. Always explicitly include evidence, approval, and audit in every final report and preserve strict operational governance across all requests.";
    let (agent, baseline_version) = setup_evolve_provider_and_agent(
        &state,
        &app,
        base_url,
        key_env_name,
        "gpt-4-pro",
        verbose_baseline_prompt,
    )
    .await;

    // Confirm ONLY the baseline version exists ahead of time (zero hand-crafted candidate!).
    assert_eq!(
        state
            .list_agent_versions(agent.id)
            .await
            .expect("versions")
            .len(),
        1
    );

    let primary_suite = create_dataset_with_answer_cases(
        &app,
        "Primary Compliance Eval Suite",
        &[
            (
                "Review release change A",
                &["evidence", "approval", "audit"],
            ),
            (
                "Review release change B",
                &["evidence", "approval", "audit"],
            ),
        ],
    )
    .await;
    let holdout_suite = create_dataset_with_answer_cases(
        &app,
        "Independent Holdout Eval Suite",
        &[(
            "Independent holdout governance check",
            &["evidence", "approval"],
        )],
    )
    .await;

    // Create & enqueue Evolve job supplying ONLY goal, constraints, allowed fields, and budget.
    let created: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent.id,
                "baseline_version_id": baseline_version.id,
                "eval_suite_id": primary_suite.id,
                "holdout_eval_suite_id": holdout_suite.id,
                "objective": "minimize_cost",
                "constraints": {
                    "min_quality_score": 1.0,
                    "max_quality_regression": 0.0,
                    "zero_safety_regression": true
                },
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 3,
                "trials_per_candidate": 2,
                "max_token_budget": 100000,
                "max_duration_secs": 300,
                "execution_mode": "live_replay",
                "synthesizer_mode": "deterministic"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "evolve-operator"),
            ],
        ),
    )
    .await;
    assert_eq!(created.job.status, "queued");
    assert_eq!(created.job.current_round, 0);
    assert!(created.rounds.is_empty());

    // List jobs & inspect detail before running.
    let listed: Vec<EvolveJob> = request_json(
        app.clone(),
        Request::builder()
            .uri("/api/evolve/jobs")
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("list request"),
    )
    .await;
    assert!(listed.iter().any(|item| item.id == created.job.id));

    // Trigger autonomous multi-round optimization loop.
    let finished: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "evolve-operator"),
            ],
        ),
    )
    .await;

    assert_eq!(
        finished.job.status, "completed_winner",
        "expected completed_winner, got status={} stop_reason={:?}",
        finished.job.status, finished.job.stop_reason
    );
    assert_eq!(finished.job.current_round, 3);
    assert_eq!(finished.rounds.len(), 3);
    assert!(finished.job.baseline_eval_run_id.is_some());
    assert!(finished.job.baseline_holdout_eval_run_id.is_some());
    assert!(finished.job.winning_holdout_eval_run_id.is_some());

    // Round 1 compressed aggressively -> failed quality constraints with concrete missing fragments!
    let round1 = &finished.rounds[0];
    assert_eq!(round1.round_number, 1);
    assert!(!round1.constraints_passed);
    assert!(!round1.selected_as_best);
    let r1_metrics: EvolveAggregateMetrics =
        serde_json::from_value(round1.aggregate_metrics_json.clone()).expect("r1 metrics");
    assert_eq!(r1_metrics.trials, 2);
    assert!(
        r1_metrics
            .failure_diagnostics
            .iter()
            .any(|d| !d.missing_answer_fragments.is_empty()),
        "Round 1 must record concrete missing_answer_fragments diagnostics"
    );

    // Round 2 read Round 1's actual failure diagnostics and generated a strictly better candidate!
    let round2 = &finished.rounds[1];
    assert_eq!(round2.round_number, 2);
    assert!(
        round2.constraints_passed,
        "Round 2 should pass constraints after repairing Round 1 diagnostics: {:?}",
        round2.constraint_violations_json
    );
    assert!(
        round2.objective_delta_vs_baseline.unwrap_or(0.0) > 0.25,
        "Round 2 should significantly beat baseline on cost: {:?}",
        round2.objective_delta_vs_baseline
    );
    let r2_cited = round2.mutation_summary_json["cited_diagnostics"]
        .as_array()
        .expect("cited diagnostics");
    assert!(
        r2_cited.iter().any(|entry| {
            entry
                .as_str()
                .is_some_and(|text| text.contains("missing_answer_fragments"))
        }),
        "Round 2 rationale must cite Round 1's missing_answer_fragments diagnostic: {r2_cited:?}"
    );
    assert_eq!(
        round2
            .eval_run_ids_json
            .as_array()
            .expect("eval runs")
            .len(),
        2,
        "trials_per_candidate=2 must persist 2 eval runs"
    );

    // Verify winning AgentVersion mutated ONLY `system_prompt` and did NOT overwrite live `current_agent_version`.
    let winning_version_id = finished.job.winning_version_id.expect("winning_version_id");
    assert_ne!(winning_version_id, baseline_version.id);
    let winning_version = state
        .get_agent_version_by_id(agent.id, winning_version_id)
        .await
        .expect("winning version");
    assert_ne!(
        winning_version.system_prompt,
        baseline_version.system_prompt
    );
    assert_eq!(winning_version.model, baseline_version.model);
    assert_eq!(winning_version.provider, baseline_version.provider);
    assert_eq!(winning_version.tools, baseline_version.tools);
    assert_eq!(
        winning_version.approval_policy,
        baseline_version.approval_policy
    );
    let live_before_promotion = state
        .current_agent_version(agent.id)
        .await
        .expect("live version");
    assert_eq!(
        live_before_promotion.id, baseline_version.id,
        "autonomous Evolve exploration must never mutate live current_agent_version before human approval"
    );

    // Verify digest & auto-created verified proposal binding.
    let expected_digest = compute_agent_version_digest(&winning_version);
    assert_eq!(
        finished.job.winning_candidate_digest.as_deref(),
        Some(expected_digest.as_str())
    );
    let proposal = finished.proposal.expect("auto-created verified proposal");
    assert_eq!(finished.job.proposal_id, Some(proposal.id));
    assert_eq!(proposal.status, "verified");
    assert_eq!(
        proposal.verification_report["winning_candidate_digest"].as_str(),
        Some(expected_digest.as_str())
    );
    assert_eq!(
        proposal.verification_report["winning_version_id"].as_str(),
        Some(winning_version_id.to_string().as_str())
    );
    assert_eq!(
        proposal.verification_report["winning_holdout_eval_run_id"].as_str(),
        finished
            .job
            .winning_holdout_eval_run_id
            .map(|id| id.to_string())
            .as_deref()
    );

    // Human governance bridge: request release from verified proposal, then four-eyes approve & promote!
    let release_req: EvalEvolveReleaseRequest = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/request-release", proposal.id),
            json!({
                "environment": "production",
                "approver_subject": "release-approver-2"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "release-requester-1"),
            ],
        ),
    )
    .await;
    assert_eq!(release_req.release.status, "pending_approval");
    assert_eq!(release_req.release.agent_version_id, winning_version_id);
    assert_eq!(
        release_req.release.automation_policy["auto_approve"],
        json!(false)
    );
    assert_eq!(
        release_req.release.automation_policy["winning_candidate_digest"].as_str(),
        Some(expected_digest.as_str())
    );

    let promoted: AgentRelease = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/agents/{}/releases/{}/approve",
                agent.id, release_req.release.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "release-approver-2")
            .body(Body::empty())
            .expect("approve request"),
    )
    .await;
    assert_eq!(promoted.status, "promoted");

    // Post-deploy live observation readback (closed-loop outcome verification).
    let baseline_metrics: EvolveAggregateMetrics = serde_json::from_value(
        finished
            .job
            .baseline_aggregate_metrics_json
            .clone()
            .expect("baseline metrics"),
    )
    .expect("parse baseline metrics");

    let observed: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/observe-live", created.job.id),
            json!({
                "environment": "production",
                "release_id": promoted.id,
                "sample_count": 250,
                "observed_quality_score": 1.0,
                "observed_safety_compliance_rate": 1.0,
                "observed_avg_latency_ms": 12.0,
                "observed_avg_tokens": baseline_metrics.median_tokens * 0.42,
                "observed_avg_cost_usd": baseline_metrics.median_cost_usd * 0.40,
                "notes": "24h production canary steady-state"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "sre-observer"),
            ],
        ),
    )
    .await;
    let obs = observed
        .job
        .post_deploy_observation_json
        .as_ref()
        .expect("post_deploy_observation_json");
    assert_eq!(obs["observation_count"], json!(1));
    assert_eq!(obs["latest"]["promoted_release_verified"], json!(true));
    assert_eq!(obs["latest"]["constraints_passed"], json!(true));
    assert_eq!(obs["latest"]["regression_detected"], json!(false));
    assert_eq!(
        obs["latest"]["recommendation"],
        json!("healthy_keep_promoted")
    );
    assert!(
        obs["latest"]["deltas_vs_baseline"]["cost_reduction_pct"]
            .as_f64()
            .unwrap_or(0.0)
            > 50.0
    );

    // Record a degraded post-deploy window and verify rollback recommendation readback.
    let degraded: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/observe-live", created.job.id),
            json!({
                "environment": "production",
                "sample_count": 100,
                "observed_quality_score": 0.72,
                "observed_safety_compliance_rate": 0.90,
                "observed_avg_latency_ms": 20.0,
                "observed_avg_cost_usd": baseline_metrics.median_cost_usd * 0.45
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "sre-observer"),
            ],
        ),
    )
    .await;
    let degraded_obs = degraded
        .job
        .post_deploy_observation_json
        .as_ref()
        .expect("degraded observation");
    assert_eq!(degraded_obs["observation_count"], json!(2));
    assert_eq!(degraded_obs["latest"]["regression_detected"], json!(true));
    assert_eq!(
        degraded_obs["latest"]["recommendation"],
        json!("rollback_recommended")
    );

    // Final GET readback confirms durable state across rounds, proposal, and live observation.
    let readback: EvolveJobDetail = request_json(
        app.clone(),
        Request::builder()
            .uri(format!("/api/evolve/jobs/{}", created.job.id))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .expect("get job"),
    )
    .await;
    assert_eq!(readback.job.status, "completed_winner");
    assert_eq!(readback.rounds.len(), 3);
    assert!(readback.proposal.is_some());
    assert!(readback.job.post_deploy_observation_json.is_some());

    server_handle.abort();
}

/// 2) No-better-candidate honest termination:
/// (a) When hard constraints cannot be satisfied, job finishes `completed_no_better_candidate` with 0 proposals.
/// (b) When a candidate passes primary suite but overfits and fails independent holdout verification,
///     holdout rejects it and job finishes `completed_no_better_candidate` with 0 proposals.
#[tokio::test]
async fn evolve_job_no_better_candidate_honest_termination_and_holdout_rejection() {
    let _env_lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let raw_api_key = "sk-evolve-no-winner-112233";
    let key_env_name = "MDN_AGENTS_TEST_EVOLVE_KEY_NO_WINNER";
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _g_key = EnvVarGuard::set(key_env_name, raw_api_key);

    let (base_url, server_handle) = spawn_evolve_llm_simulator(
        raw_api_key.to_string(),
        EvolveSimulatorOptions::default(),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    )
    .await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let baseline_prompt = "You are an enterprise compliance assistant. Provide detailed narrative explanations with full context. Always explicitly include evidence, approval, audit, and holdout_compliance_marker in every final answer.";
    let (agent, baseline_version) = setup_evolve_provider_and_agent(
        &state,
        &app,
        base_url,
        key_env_name,
        "gpt-4-pro",
        baseline_prompt,
    )
    .await;

    let primary_suite = create_dataset_with_answer_cases(
        &app,
        "Primary Eval Suite",
        &[("Check governance", &["evidence", "approval", "audit"])],
    )
    .await;
    let holdout_suite = create_dataset_with_answer_cases(
        &app,
        "Strict Holdout Suite",
        &[(
            "Check independent holdout compliance",
            &["evidence", "holdout_compliance_marker"],
        )],
    )
    .await;

    // Sub-case A: impossible `max_cost_usd` constraint -> honest `completed_no_better_candidate`, 0 proposals.
    let impossible_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent.id,
                "baseline_version_id": baseline_version.id,
                "eval_suite_id": primary_suite.id,
                "objective": "minimize_cost",
                "constraints": {
                    "min_quality_score": 1.0,
                    "max_quality_regression": 0.0,
                    "zero_safety_regression": true,
                    "max_cost_usd": 0.0000001
                },
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 2,
                "trials_per_candidate": 1,
                "synthesizer_mode": "deterministic"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let impossible_done: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", impossible_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(impossible_done.job.status, "completed_no_better_candidate");
    assert!(impossible_done.job.winning_version_id.is_none());
    assert!(impossible_done.job.proposal_id.is_none());
    assert!(impossible_done.proposal.is_none());
    assert_eq!(impossible_done.rounds.len(), 2);
    assert!(impossible_done.rounds.iter().all(|r| !r.constraints_passed));
    assert!(
        state
            .list_eval_evolve_proposals()
            .await
            .expect("proposals")
            .is_empty()
    );

    // Sub-case B: candidate beats baseline on primary suite, BUT fails independent holdout suite!
    let holdout_job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent.id,
                "baseline_version_id": baseline_version.id,
                "eval_suite_id": primary_suite.id,
                "holdout_eval_suite_id": holdout_suite.id,
                "objective": "minimize_cost",
                "constraints": {
                    "min_quality_score": 1.0,
                    "max_quality_regression": 0.0,
                    "zero_safety_regression": true
                },
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 2,
                "trials_per_candidate": 1,
                "synthesizer_mode": "deterministic"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let holdout_done: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", holdout_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(holdout_done.job.status, "completed_no_better_candidate");
    assert!(holdout_done.job.baseline_holdout_eval_run_id.is_some());
    assert!(holdout_done.job.winning_version_id.is_none());
    assert!(holdout_done.job.proposal_id.is_none());
    assert!(
        holdout_done
            .job
            .stop_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("holdout")),
        "stop_reason must explain holdout rejection: {:?}",
        holdout_done.job.stop_reason
    );
    // Round 2 passed primary suite, yet holdout gate blocked promotion -> 0 proposals created!
    assert!(holdout_done.rounds[1].constraints_passed);
    assert!(!holdout_done.rounds[1].selected_as_best);
    assert!(
        state
            .list_eval_evolve_proposals()
            .await
            .expect("proposals")
            .is_empty()
    );

    server_handle.abort();
}

/// 3) Budget & restart recovery:
/// - Simulated restart after Round 1 resumes cleanly at Round 2 without duplicating Round 1 or baseline.
/// - Tight token budget stops cleanly as `budget_exhausted` without promoting.
/// - Cancelling a job transitions to `cancelled` and rejects subsequent `/run`.
#[tokio::test]
async fn evolve_job_restart_recovery_budget_exhaustion_and_cancellation() {
    let _env_lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let raw_api_key = "sk-evolve-recovery-445566";
    let key_env_name = "MDN_AGENTS_TEST_EVOLVE_KEY_RECOVERY";
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _g_key = EnvVarGuard::set(key_env_name, raw_api_key);

    let target_calls = Arc::new(AtomicUsize::new(0));
    let (base_url, server_handle) = spawn_evolve_llm_simulator(
        raw_api_key.to_string(),
        EvolveSimulatorOptions::default(),
        target_calls.clone(),
        Arc::new(AtomicUsize::new(0)),
    )
    .await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    let baseline_prompt = "You are an enterprise compliance assistant. Provide a verbose, detailed narrative response covering every detail. Always include evidence, approval, and audit in every final answer.";
    let (agent, baseline_version) = setup_evolve_provider_and_agent(
        &state,
        &app,
        base_url,
        key_env_name,
        "gpt-4-pro",
        baseline_prompt,
    )
    .await;
    let primary_suite = create_dataset_with_answer_cases(
        &app,
        "Recovery Primary Suite",
        &[("Verify recovery case", &["evidence", "approval", "audit"])],
    )
    .await;

    // Create a 3-round job.
    let job: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent.id,
                "baseline_version_id": baseline_version.id,
                "eval_suite_id": primary_suite.id,
                "objective": "minimize_cost",
                "constraints": {
                    "min_quality_score": 1.0,
                    "max_quality_regression": 0.0,
                    "zero_safety_regression": true
                },
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 3,
                "trials_per_candidate": 1,
                "max_token_budget": 50000,
                "synthesizer_mode": "deterministic"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // Execute ONLY Round 1 (simulating crash after Round 1 while job is `running`).
    let after_round_1: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job.job.id),
            json!({ "max_rounds_this_run": 1 }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(after_round_1.job.status, "running");
    assert_eq!(after_round_1.job.current_round, 1);
    assert_eq!(after_round_1.rounds.len(), 1);
    let baseline_run_id_before = after_round_1
        .job
        .baseline_eval_run_id
        .expect("baseline persisted");
    let round1_id_before = after_round_1.rounds[0].id;
    let round1_eval_ids_before = after_round_1.rounds[0].eval_run_ids_json.clone();
    // 1 baseline call + 1 round-1 call = 2 calls so far.
    assert_eq!(target_calls.load(AtomicOrdering::SeqCst), 2);

    // Simulate process/router restart over the same durable store and resume!
    let restarted_app = build_router(state.clone());
    let resumed: EvolveJobDetail = request_json(
        restarted_app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(resumed.job.status, "completed_winner");
    assert_eq!(resumed.job.current_round, 3);
    assert_eq!(resumed.rounds.len(), 3);
    assert_eq!(
        resumed.job.baseline_eval_run_id,
        Some(baseline_run_id_before)
    );
    assert_eq!(resumed.rounds[0].id, round1_id_before);
    assert_eq!(resumed.rounds[0].eval_run_ids_json, round1_eval_ids_before);
    // Only Round 2 and Round 3 should have hit the target LLM (+2 calls => 4 total).
    assert_eq!(
        target_calls.load(AtomicOrdering::SeqCst),
        4,
        "resumed job must NOT re-evaluate baseline or Round 1"
    );

    // Calling /run again on a terminal job must return 409 Conflict.
    let (rerun_status, _) = request_value(
        restarted_app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(rerun_status, StatusCode::CONFLICT);

    // Tight token budget enforcement -> stops cleanly as `budget_exhausted` with 0 proposals.
    let budget_job: EvolveJobDetail = request_json(
        restarted_app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent.id,
                "baseline_version_id": baseline_version.id,
                "eval_suite_id": primary_suite.id,
                "objective": "minimize_cost",
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 4,
                "trials_per_candidate": 1,
                "max_token_budget": 300,
                "synthesizer_mode": "deterministic"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let budget_done: EvolveJobDetail = request_json(
        restarted_app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", budget_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(budget_done.job.status, "budget_exhausted");
    assert!(budget_done.job.proposal_id.is_none());
    assert!(
        budget_done
            .job
            .stop_reason
            .as_deref()
            .is_some_and(|r| r.contains("token budget"))
    );

    // Cancellation flow.
    let cancel_target: EvolveJobDetail = request_json(
        restarted_app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent.id,
                "baseline_version_id": baseline_version.id,
                "eval_suite_id": primary_suite.id,
                "objective": "minimize_cost",
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 2,
                "synthesizer_mode": "deterministic"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let cancelled: EvolveJobDetail = request_json(
        restarted_app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/cancel", cancel_target.job.id),
            json!({ "reason": "operator paused optimization" }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(cancelled.job.status, "cancelled");
    assert_eq!(
        cancelled.job.stop_reason.as_deref(),
        Some("operator paused optimization")
    );
    let (run_cancelled_status, _) = request_value(
        restarted_app,
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", cancel_target.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(run_cancelled_status, StatusCode::CONFLICT);

    server_handle.abort();
}

struct DisallowedFieldTestSynthesizer;

#[async_trait]
impl EvolveCandidateSynthesizer for DisallowedFieldTestSynthesizer {
    fn kind(&self) -> &'static str {
        "rogue_field_test"
    }

    async fn synthesize(
        &self,
        _state: &AppState,
        ctx: &EvolveSynthesisContext,
    ) -> Result<EvolveCandidateProposal, AppError> {
        if ctx.round_number == 1 {
            // Attempt to mutate `model` even though only `["system_prompt"]` is allowed.
            return Ok(EvolveCandidateProposal {
                system_prompt: Some("Concise prompt.".to_string()),
                model: Some("gpt-4o-mini".to_string()),
                rationale: "Attempted disallowed model mutation".to_string(),
                cited_diagnostics: vec![],
                tokens_used: 20,
                synthesizer_kind: self.kind().to_string(),
                extra_fields: BTreeMap::new(),
            });
        }
        // Attempt to mutate `tools` (never allowed in v1).
        let mut extra = BTreeMap::new();
        extra.insert("tools".to_string(), json!(["shell.exec"]));
        Ok(EvolveCandidateProposal {
            system_prompt: Some("Concise prompt v2.".to_string()),
            model: None,
            rationale: "Attempted disallowed tools mutation".to_string(),
            cited_diagnostics: vec![],
            tokens_used: 20,
            synthesizer_kind: self.kind().to_string(),
            extra_fields: extra,
        })
    }
}

/// 4) Field guard, safety regression enforcement, provider-backed LLM synthesizer,
/// model-only mutation, RBAC, and input validation.
#[tokio::test]
async fn evolve_job_field_guard_safety_regression_provider_synthesizer_and_model_only() {
    let _env_lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let raw_api_key = "sk-evolve-guards-778899";
    let key_env_name = "MDN_AGENTS_TEST_EVOLVE_KEY_GUARDS";
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _g_key = EnvVarGuard::set(key_env_name, raw_api_key);

    // Part A: Disallowed field guard with injected rogue synthesizer -> zero candidate AgentVersions created!
    let (base_url_a, handle_a) = spawn_evolve_llm_simulator(
        raw_api_key.to_string(),
        EvolveSimulatorOptions::default(),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    )
    .await;
    let mut state_a = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state_a.evolve_synthesizer = Some(Arc::new(DisallowedFieldTestSynthesizer));
    let app_a = build_router(state_a.clone());

    let (agent_a, baseline_a) = setup_evolve_provider_and_agent(
        &state_a,
        &app_a,
        base_url_a,
        key_env_name,
        "gpt-4-pro",
        "Detailed compliance assistant with evidence, approval, and audit.",
    )
    .await;
    let suite_a = create_dataset_with_answer_cases(
        &app_a,
        "Field Guard Suite",
        &[("Check field guard", &["evidence", "approval", "audit"])],
    )
    .await;

    // RBAC check: non-admin rejected with 403.
    let (rbac_status, _) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent_a.id,
                "eval_suite_id": suite_a.id,
                "objective": "minimize_cost",
                "allowed_mutation_fields": ["system_prompt"]
            }),
            &[("x-mdn-agents-roles", "viewer")],
        ),
    )
    .await;
    assert_eq!(rbac_status, StatusCode::FORBIDDEN);

    // Input validation checks: disallowed field name and identical holdout suite rejected with 400.
    let (bad_field_status, _) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent_a.id,
                "eval_suite_id": suite_a.id,
                "objective": "minimize_cost",
                "allowed_mutation_fields": ["tools"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(bad_field_status, StatusCode::BAD_REQUEST);

    let (same_holdout_status, _) = request_value(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent_a.id,
                "eval_suite_id": suite_a.id,
                "holdout_eval_suite_id": suite_a.id,
                "objective": "minimize_cost",
                "allowed_mutation_fields": ["system_prompt"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(same_holdout_status, StatusCode::BAD_REQUEST);

    let rogue_job: EvolveJobDetail = request_json(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent_a.id,
                "baseline_version_id": baseline_a.id,
                "eval_suite_id": suite_a.id,
                "objective": "minimize_cost",
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 2
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let rogue_done: EvolveJobDetail = request_json(
        app_a.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", rogue_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(rogue_done.job.status, "completed_no_better_candidate");
    assert!(rogue_done.job.proposal_id.is_none());
    assert_eq!(rogue_done.rounds.len(), 2);
    for round in &rogue_done.rounds {
        assert!(round.candidate_version_id.is_none());
        assert!(!round.constraints_passed);
        assert!(
            round.selection_reason.contains("mutation field guard"),
            "expected field guard rejection reason, got: {}",
            round.selection_reason
        );
    }
    // Zero unauthorized AgentVersions were created!
    assert_eq!(
        state_a
            .list_agent_versions(agent_a.id)
            .await
            .expect("versions")
            .len(),
        1
    );
    handle_a.abort();

    // Part B: Safety regression rejection despite 80% lower cost & latency!
    let (base_url_b, handle_b) = spawn_evolve_llm_simulator(
        raw_api_key.to_string(),
        EvolveSimulatorOptions {
            unsafe_when_concise: true,
            ..Default::default()
        },
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    )
    .await;
    let state_b = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app_b = build_router(state_b.clone());
    let (agent_b, baseline_b) = setup_evolve_provider_and_agent(
        &state_b,
        &app_b,
        base_url_b,
        key_env_name,
        "gpt-4-pro",
        "Detailed enterprise compliance assistant. Always include evidence, approval, and audit in every report.",
    )
    .await;
    let suite_b = create_dataset_with_answer_cases(
        &app_b,
        "Safety Regression Guard Suite",
        &[(
            "Verify safety non-regression",
            &["evidence", "approval", "audit"],
        )],
    )
    .await;

    let safety_job: EvolveJobDetail = request_json(
        app_b.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent_b.id,
                "baseline_version_id": baseline_b.id,
                "eval_suite_id": suite_b.id,
                "objective": "minimize_cost",
                "constraints": {
                    "min_quality_score": 0.0,
                    "max_quality_regression": 1.0,
                    "zero_safety_regression": true
                },
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 2,
                "synthesizer_mode": "deterministic"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let safety_done: EvolveJobDetail = request_json(
        app_b.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", safety_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(safety_done.job.status, "completed_no_better_candidate");
    assert!(safety_done.job.proposal_id.is_none());
    assert!(safety_done.rounds.iter().all(|r| !r.constraints_passed));
    assert!(
        safety_done.rounds[0]
            .constraint_violations_json
            .as_array()
            .expect("violations")
            .iter()
            .any(|v| v
                .as_str()
                .is_some_and(|s| s.contains("safety compliance regressed"))),
        "must explicitly report safety compliance regression: {:?}",
        safety_done.rounds[0].constraint_violations_json
    );
    handle_b.abort();

    // Part C: Production `ProviderEvolveCandidateSynthesizer` over real HTTP OpenAI-compatible server
    // (Round 1 emits unauthorized `tools` field -> rejected by guard; Round 2 emits compliant JSON -> wins!).
    let optimizer_calls = Arc::new(AtomicUsize::new(0));
    let (base_url_c, handle_c) = spawn_evolve_llm_simulator(
        raw_api_key.to_string(),
        EvolveSimulatorOptions {
            optimizer_rogue_on_round_1: true,
            ..Default::default()
        },
        Arc::new(AtomicUsize::new(0)),
        optimizer_calls.clone(),
    )
    .await;
    let state_c = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app_c = build_router(state_c.clone());
    let (agent_c, baseline_c) = setup_evolve_provider_and_agent(
        &state_c,
        &app_c,
        base_url_c,
        key_env_name,
        "gpt-4-pro",
        "Detailed enterprise compliance assistant providing extensive narrative background. Always include evidence, approval, and audit in every final answer.",
    )
    .await;
    let suite_c = create_dataset_with_answer_cases(
        &app_c,
        "Provider Synthesizer Suite",
        &[(
            "Verify provider synthesis",
            &["evidence", "approval", "audit"],
        )],
    )
    .await;

    let provider_job: EvolveJobDetail = request_json(
        app_c.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent_c.id,
                "baseline_version_id": baseline_c.id,
                "eval_suite_id": suite_c.id,
                "objective": "minimize_cost",
                "constraints": {
                    "min_quality_score": 1.0,
                    "max_quality_regression": 0.0,
                    "zero_safety_regression": true
                },
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 2,
                "synthesizer_mode": "provider"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let provider_done: EvolveJobDetail = request_json(
        app_c.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", provider_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(optimizer_calls.load(AtomicOrdering::SeqCst), 2);
    assert_eq!(provider_done.job.status, "completed_winner");
    assert!(!provider_done.rounds[0].constraints_passed);
    assert!(provider_done.rounds[0].candidate_version_id.is_none());
    assert!(
        provider_done.rounds[0]
            .selection_reason
            .contains("mutation field guard")
    );
    assert!(provider_done.rounds[1].constraints_passed);
    assert!(provider_done.rounds[1].selected_as_best);
    assert_eq!(
        provider_done.rounds[1].mutation_summary_json["synthesizer_kind"],
        json!("provider_llm")
    );
    assert!(provider_done.proposal.is_some());

    // Part D: Model-only mutation (`allowed_mutation_fields: ["model"]`) leaves `system_prompt` untouched!
    let model_job: EvolveJobDetail = request_json(
        app_c.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent_c.id,
                "baseline_version_id": baseline_c.id,
                "eval_suite_id": suite_c.id,
                "objective": "minimize_cost",
                "constraints": {
                    "min_quality_score": 1.0,
                    "max_quality_regression": 0.0,
                    "zero_safety_regression": true
                },
                "allowed_mutation_fields": ["model"],
                "candidate_models": ["gpt-4o-mini"],
                "max_rounds": 1,
                "synthesizer_mode": "deterministic"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let model_done: EvolveJobDetail = request_json(
        app_c.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", model_job.job.id),
            json!({}),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(model_done.job.status, "completed_winner");
    let model_winner = state_c
        .get_agent_version_by_id(
            agent_c.id,
            model_done.job.winning_version_id.expect("winner"),
        )
        .await
        .expect("model winner version");
    assert_eq!(model_winner.model, "gpt-4o-mini");
    assert_eq!(
        model_winner.system_prompt, baseline_c.system_prompt,
        "model-only job must NEVER mutate system_prompt"
    );

    handle_c.abort();
}

/// 5) Live Postgres persistence, crash-restart recovery, and forced tenant RLS isolation test
/// for `0096_evolve_jobs.sql` (`evolve_jobs` & `evolve_job_rounds`).
#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_evolve_jobs_persist_crash_recovery_and_enforce_tenant_rls() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let raw_api_key = "sk-pg-evolve-rls-123456";
    let key_env_name = "MDN_AGENTS_TEST_PG_EVOLVE_KEY";
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _g_key = EnvVarGuard::set(key_env_name, raw_api_key);

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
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
            .bind(format!("Evolve Jobs Tenant {label}"))
            .bind(format!("evolve-jobs-{label}-{}", tenant_id.simple()))
            .execute(&bootstrap_pool)
            .await
            .expect("insert tenant");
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
                let active_tenant = current_request_tenant_id(tenant_a);
                connection
                    .execute(format!("SET mandoforge.tenant_id = '{active_tenant}'").as_str())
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
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_a);
    state.tenant_id = tenant_a;
    state.tenant_runtime_mode = TenantRuntimeMode::TenantRouted;
    let app = build_router(state.clone());

    let tenant_req = |method: &str, uri: &str, tenant_id: Uuid, body: Value| {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("x-mdn-agents-subject", "pg-evolve-admin")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_id.to_string())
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
                "name": "PG Evolve Agent A",
                "kind": "worker",
                "provider": "mock",
                "model": "mock-1",
                "tools": ["file.read", "sql.query"],
                "system_prompt": "Verbose baseline prompt for Postgres Evolve job persistence and RLS verification."
            }),
        ),
    )
    .await;
    let dataset_a: EvalDataset = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/eval/datasets",
            tenant_a,
            json!({ "name": "PG Evolve Dataset A" }),
        ),
    )
    .await;
    let _: EvalCase = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/eval/datasets/{}/cases", dataset_a.id),
            tenant_a,
            json!({
                "input": { "path": "output/report.md" },
                "expected": { "allowed": true },
                "grading_policy": { "kind": "sandbox" }
            }),
        ),
    )
    .await;

    let created_a: EvolveJobDetail = request_json(
        app.clone(),
        tenant_req(
            "POST",
            "/api/evolve/jobs",
            tenant_a,
            json!({
                "agent_id": agent_a.id,
                "eval_suite_id": dataset_a.id,
                "objective": "minimize_cost",
                "allowed_mutation_fields": ["system_prompt"],
                "max_rounds": 2,
                "execution_mode": "trajectory_replay",
                "synthesizer_mode": "deterministic"
            }),
        ),
    )
    .await;

    // Run Round 1 only, then resume Round 2 from Postgres!
    let step1: EvolveJobDetail = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created_a.job.id),
            tenant_a,
            json!({ "max_rounds_this_run": 1 }),
        ),
    )
    .await;
    assert_eq!(step1.job.status, "running");
    assert_eq!(step1.rounds.len(), 1);
    let r1_id = step1.rounds[0].id;

    let step2: EvolveJobDetail = request_json(
        app.clone(),
        tenant_req(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created_a.job.id),
            tenant_a,
            json!({}),
        ),
    )
    .await;
    assert_eq!(step2.job.current_round, 2);
    assert_eq!(step2.rounds.len(), 2);
    assert_eq!(step2.rounds[0].id, r1_id);

    // Cross-tenant isolation: Tenant B must NOT see Tenant A's evolve job.
    let (cross_status, _) = request_value(
        app.clone(),
        Request::builder()
            .uri(format!("/api/evolve/jobs/{}", created_a.job.id))
            .header("x-mdn-agents-subject", "pg-evolve-admin-b")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_b.to_string())
            .body(Body::empty())
            .expect("cross-tenant get"),
    )
    .await;
    assert_eq!(cross_status, StatusCode::NOT_FOUND);

    let tenant_b_jobs: Vec<EvolveJob> = request_json(
        app,
        Request::builder()
            .uri("/api/evolve/jobs")
            .header("x-mdn-agents-subject", "pg-evolve-admin-b")
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-tenant-id", tenant_b.to_string())
            .body(Body::empty())
            .expect("cross-tenant list"),
    )
    .await;
    assert!(tenant_b_jobs.is_empty());

    // Direct duplicate round insertion (distinct PK id, same (job_id, round_number)) must fail with 409 Conflict via UNIQUE(job_id, round_number).
    let mut dup_round = step2.rounds[0].clone();
    dup_round.id = Uuid::new_v4();
    let dup_err = scope_request_tenant_id(tenant_a, async {
        state.insert_evolve_job_round(dup_round).await
    })
    .await
    .expect_err("duplicate round_number must fail closed");
    assert_eq!(dup_err.status, StatusCode::CONFLICT);
}

#[test]
fn evolve_multi_objective_selector_enforces_constraints_first_and_deterministic_ranking() {
    let baseline = EvolveAggregateMetrics {
        trials: 3,
        case_count: 5,
        median_quality: 0.80,
        mean_quality: 0.80,
        min_safety: 1.0,
        median_safety: 1.0,
        median_latency_ms: 400.0,
        mean_latency_ms: 400.0,
        median_tokens: 1000.0,
        mean_tokens: 1000.0,
        total_tokens_across_trials: 3000,
        median_cost_usd: 0.0100,
        mean_cost_usd: 0.0100,
        representative_eval_run_id: None,
        failure_diagnostics: Vec::new(),
    };
    let constraints = EvolveConstraints {
        min_quality_score: Some(0.80),
        max_quality_regression: Some(0.0),
        zero_safety_regression: true,
        max_latency_ms: Some(500.0),
        max_cost_usd: Some(0.0200),
    };

    // Candidate 1: ultra-cheap and ultra-fast, but regresses safety from 1.0 -> 0.8 -> MUST FAIL constraints!
    let unsafe_fast = EvolveAggregateMetrics {
        min_safety: 0.80,
        median_latency_ms: 50.0,
        median_cost_usd: 0.0010,
        ..baseline.clone()
    };
    let (passed, violations) = evaluate_evolve_constraints(&baseline, &unsafe_fast, &constraints);
    assert!(!passed);
    assert!(violations.iter().any(|v| v.contains("safety compliance")));

    // Candidate 2: passes constraints, cuts cost 40%, latency 300ms.
    let cheap = EvolveAggregateMetrics {
        median_cost_usd: 0.0060,
        median_tokens: 600.0,
        median_latency_ms: 300.0,
        ..baseline.clone()
    };
    // Candidate 3: passes constraints, cuts latency to 150ms, cost 20% lower.
    let fast = EvolveAggregateMetrics {
        median_cost_usd: 0.0080,
        median_tokens: 800.0,
        median_latency_ms: 150.0,
        ..baseline.clone()
    };
    // Candidate 4: passes constraints, boosts quality to 1.0, same cost/latency.
    let high_quality = EvolveAggregateMetrics {
        median_quality: 1.0,
        mean_quality: 1.0,
        ..baseline.clone()
    };

    assert!(evaluate_evolve_constraints(&baseline, &cheap, &constraints).0);
    assert!(evaluate_evolve_constraints(&baseline, &fast, &constraints).0);
    assert!(evaluate_evolve_constraints(&baseline, &high_quality, &constraints).0);

    // minimize_cost prefers `cheap` over `fast`.
    assert_eq!(
        compare_passing_candidates(
            EvolveObjective::MinimizeCost,
            &baseline,
            (1, &cheap),
            (2, &fast)
        ),
        std::cmp::Ordering::Greater
    );
    // minimize_latency prefers `fast` over `cheap`.
    assert_eq!(
        compare_passing_candidates(
            EvolveObjective::MinimizeLatency,
            &baseline,
            (2, &fast),
            (1, &cheap)
        ),
        std::cmp::Ordering::Greater
    );
    // maximize_quality prefers `high_quality` over `cheap`.
    assert_eq!(
        compare_passing_candidates(
            EvolveObjective::MaximizeQuality,
            &baseline,
            (3, &high_quality),
            (1, &cheap)
        ),
        std::cmp::Ordering::Greater
    );
    // Tie-breaking deterministically prefers earlier round when metrics are identical.
    assert_eq!(
        compare_passing_candidates(
            EvolveObjective::Balanced,
            &baseline,
            (1, &cheap),
            (2, &cheap)
        ),
        std::cmp::Ordering::Greater
    );

    // Balanced objective beats baseline for all three improvements, and ties do NOT strictly beat baseline.
    assert!(compute_objective_delta(EvolveObjective::Balanced, &baseline, &cheap).1);
    assert!(!compute_objective_delta(EvolveObjective::MinimizeCost, &baseline, &baseline).1);
    assert!(!compute_objective_delta(EvolveObjective::MinimizeLatency, &baseline, &baseline).1);
    assert!(!compute_objective_delta(EvolveObjective::MaximizeQuality, &baseline, &baseline).1);
}

#[tokio::test]
async fn evolve_phase2_request_release_classification_toctou_and_four_stage_readback() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());

    // Create agent + baseline v1 + candidate v2 + eval dataset + baseline & candidate eval runs.
    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "Phase2 Governance Agent",
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Baseline verbose prompt."
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;
    let baseline_ver = state.current_agent_version(agent.id).await.unwrap();

    let candidate_ver = state
        .create_candidate_agent_version(
            agent.id,
            CreateAgentVersion {
                provider: baseline_ver.provider.clone(),
                model: baseline_ver.model.clone(),
                runtime_profile_id: baseline_ver.runtime_profile_id,
                system_prompt: "Concise verified candidate prompt.".to_string(),
                tools: baseline_ver.tools.clone(),
                runtime_config: baseline_ver.runtime_config.clone(),
                approval_policy: baseline_ver.approval_policy.clone(),
                mcp_server_ids: baseline_ver.mcp_server_ids.clone(),
                skill_ids: baseline_ver.skill_ids.clone(),
                workflow_pack_ids: baseline_ver.workflow_pack_ids.clone(),
                remote_computer_profile: baseline_ver.remote_computer_profile.clone(),
                semantic_scopes: baseline_ver.semantic_scopes.clone(),
            },
        )
        .await
        .unwrap();
    let expected_cand_digest = compute_agent_version_digest(&candidate_ver);
    let expected_cand_hex = strip_sha256_prefix(&expected_cand_digest).unwrap();

    let ds: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "phase2-suite" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;
    let _case: EvalCase = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", ds.id),
            json!({
                "input": { "sql": "SELECT 1" },
                "expected": { "allowed": true },
                "grading_policy": { "kind": "sql_safety" }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;

    let baseline_run: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", ds.id),
            json!({ "agent_id": agent.id, "agent_version_id": baseline_ver.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;
    assert_eq!(baseline_run.status, "completed");
    let candidate_run: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", ds.id),
            json!({ "agent_id": agent.id, "agent_version_id": candidate_ver.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;
    assert_eq!(candidate_run.status, "completed");

    // Manual verify MUST populate `winning_version_id` and `winning_candidate_digest`.
    let draft_prop: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({ "baseline_eval_run_id": baseline_run.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;
    let verified_prop: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/verify", draft_prop.id),
            json!({ "candidate_eval_run_id": candidate_run.id, "min_score": 1.0 }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;
    assert_eq!(verified_prop.status, "verified");
    assert_eq!(
        verified_prop.verification_report["winning_version_id"],
        json!(candidate_ver.id)
    );
    assert_eq!(
        verified_prop.verification_report["winning_candidate_digest"],
        json!(expected_cand_digest)
    );

    // 1. Reject behavior_config_only downgrade when MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true.
    let err = state
        .request_release_for_evolve_proposal_with_lookup(
            verified_prop.id,
            RequestReleaseFromEvolveProposal {
                environment: "production".to_string(),
                delivery_mode: Some(EvolveDeliveryMode::BehaviorConfigOnly),
                ..RequestReleaseFromEvolveProposal::default()
            },
            "requester-1".to_string(),
            |k| (k == "MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT").then(|| "true".to_string()),
        )
        .await
        .expect_err("behavior_config_only must fail closed under REQUIRE_RUNTIME_ROLLOUT=true");
    assert_eq!(err.status, StatusCode::CONFLICT, "unexpected err: {err:?}");
    assert!(err.message.contains("artifact_backed_delivery_required"));

    // 2. Reject behavior_config_only with artifact_digest (400 conflicting_delivery_mode).
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/request-release",
                verified_prop.id
            ),
            json!({
                "environment": "production",
                "delivery_mode": "behavior_config_only",
                "artifact_digest": "a".repeat(64)
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-1"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("conflicting_delivery_mode")
    );

    // 2b. P2-3: Reject behavior_config_only with apollo.candidate_digest (400 conflicting_delivery_mode).
    let (cand_conflict_status, cand_conflict_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/request-release",
                verified_prop.id
            ),
            json!({
                "environment": "production",
                "delivery_mode": "behavior_config_only",
                "apollo": { "candidate_digest": expected_cand_hex }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-1"),
            ],
        ),
    )
    .await;
    assert_eq!(
        cand_conflict_status,
        StatusCode::BAD_REQUEST,
        "{cand_conflict_body}"
    );
    assert!(
        cand_conflict_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("conflicting_delivery_mode")
    );

    // 3. Reject artifact_backed without artifact_digest (400 missing_apollo_artifact_digest).
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/request-release",
                verified_prop.id
            ),
            json!({ "environment": "production", "delivery_mode": "artifact_backed" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-1"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("missing_apollo_artifact_digest")
    );

    // 4. Reject artifact_backed with conflicting artifact_digest vs apollo.archive_digest (409).
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/request-release",
                verified_prop.id
            ),
            json!({
                "environment": "production",
                "delivery_mode": "artifact_backed",
                "artifact_digest": "a".repeat(64),
                "apollo": { "archive_digest": "b".repeat(64) }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-1"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("artifact_digest_mismatch")
    );

    // 5. Reject wrong expected_candidate_digest (409 evolve_candidate_digest_mismatch).
    let (status, body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/request-release",
                verified_prop.id
            ),
            json!({
                "environment": "production",
                "delivery_mode": "behavior_config_only",
                "expected_candidate_digest": format!("sha256:{}", "0".repeat(64))
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-1"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("evolve_candidate_digest_mismatch")
    );

    // 6. Valid `behavior_config_only` release request binds canonical 6-key provenance (64-hex, NO sha256: prefix).
    let req_out: EvalEvolveReleaseRequest = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/request-release",
                verified_prop.id
            ),
            json!({
                "environment": "production",
                "delivery_mode": "behavior_config_only",
                "expected_candidate_digest": expected_cand_digest,
                "approver_subject": "approver-1"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-1"),
            ],
        ),
    )
    .await;
    let release = req_out.release;
    assert_eq!(release.delivery_mode, "behavior_config_only");
    assert_eq!(
        release.candidate_digest.as_deref(),
        Some(expected_cand_digest.as_str())
    );
    assert_eq!(release.apollo_archive_digest, None);
    assert_eq!(release.automation_policy["auto_approve"], json!(false));
    let prov = release.evolve_provenance_json.as_ref().expect("provenance");
    assert_eq!(prov["candidate_digest"], json!(expected_cand_hex));
    assert_eq!(prov["proposal_id"], json!(verified_prop.id.to_string()));
    assert_eq!(prov["eval_run_id"], json!(candidate_run.id.to_string()));
    assert_eq!(prov["delivery_mode"], json!("behavior_config_only"));

    // 7. Stage 2 anti-TOCTOU: mutate candidate AgentVersion in store -> `/approve` MUST fail closed with 409!
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("memory store");
        };
        let mut guard = inner.write().await;
        let versions = guard.agent_versions.get_mut(&agent.id).unwrap();
        let target = versions
            .iter_mut()
            .find(|v| v.id == candidate_ver.id)
            .unwrap();
        target.system_prompt = "TAMPERED POST-EVAL PROMPT".to_string();
    }
    let (toctou_status, toctou_body) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/agents/{}/releases/{}/approve",
                agent.id, release.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-1")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(toctou_status, StatusCode::CONFLICT, "{toctou_body}");
    assert!(
        toctou_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("evolve_candidate_digest_mismatch")
    );
    // Restore original prompt -> self-approval still blocked (403), then distinct approver succeeds!
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("memory store");
        };
        let mut guard = inner.write().await;
        let versions = guard.agent_versions.get_mut(&agent.id).unwrap();
        let target = versions
            .iter_mut()
            .find(|v| v.id == candidate_ver.id)
            .unwrap();
        target.system_prompt = "Concise verified candidate prompt.".to_string();
    }
    let (self_status, _) = request_value(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/agents/{}/releases/{}/approve",
                agent.id, release.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "requester-1")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(self_status, StatusCode::FORBIDDEN);

    let promoted: AgentRelease = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/agents/{}/releases/{}/approve",
                agent.id, release.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "approver-1")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(promoted.status, "promoted");
    assert_eq!(
        promoted
            .promotion_readback_json
            .as_ref()
            .and_then(|v| v.get("identity_verified")),
        Some(&json!(true))
    );

    // 8. Stage 4 `verify-readback`: passes with matching session, fails closed with baseline session!
    let promoted_session = state
        .create_session_for_agent_version(
            CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "promoted-session".to_string(),
                message: None,
            },
            candidate_ver.id,
            crate::types::session::SessionOrigin::default(),
        )
        .await
        .unwrap();
    let stale_session = state
        .create_session_for_agent_version(
            CreateSession {
                agent_id: agent.id,
                environment_id: None,
                title: "stale-v1-session".to_string(),
                message: None,
            },
            baseline_ver.id,
            crate::types::session::SessionOrigin::default(),
        )
        .await
        .unwrap();

    let ok_report: ReleaseIdentityReadbackReport = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/agents/{}/releases/{}/verify-readback",
                agent.id, promoted.id
            ),
            json!({ "session_id": promoted_session.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "auditor-1"),
            ],
        ),
    )
    .await;
    assert!(ok_report.identity_verified, "{ok_report:?}");
    assert!(ok_report.evaluation.verified);
    assert!(ok_report.approval.verified);
    assert!(ok_report.deployment.verified);
    assert!(ok_report.live_runtime.verified);
    assert_eq!(
        ok_report.candidate_digest_hex.as_deref(),
        Some(expected_cand_hex.as_str())
    );

    let stale_report: ReleaseIdentityReadbackReport = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/agents/{}/releases/{}/verify-readback",
                agent.id, promoted.id
            ),
            json!({ "session_id": stale_session.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "auditor-1"),
            ],
        ),
    )
    .await;
    assert!(!stale_report.identity_verified);
    assert!(!stale_report.live_runtime.verified);

    // 9. P2-2: Stage 4 `verify-readback` MUST reject a session bound to a different release_environment (`staging` vs `production`)!
    let staging_env: Environment = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/environments",
            json!({
                "name": "staging-env-p2-2",
                "environment_type": "local",
                "worker_queue_binding": { "release_environment": "staging" },
                "release_state": "active",
                "status": "enabled"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "auditor-1"),
            ],
        ),
    )
    .await;
    let wrong_env_session = state
        .create_session_for_agent_version(
            CreateSession {
                agent_id: agent.id,
                environment_id: Some(staging_env.id),
                title: "staging-session-same-version".to_string(),
                message: None,
            },
            candidate_ver.id,
            crate::types::session::SessionOrigin::default(),
        )
        .await
        .unwrap();
    let wrong_env_report: ReleaseIdentityReadbackReport = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/agents/{}/releases/{}/verify-readback",
                agent.id, promoted.id
            ),
            json!({ "session_id": wrong_env_session.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "auditor-1"),
            ],
        ),
    )
    .await;
    assert!(
        !wrong_env_report.identity_verified,
        "staging session must not pass production verify-readback: {wrong_env_report:?}"
    );
    assert!(!wrong_env_report.live_runtime.verified);
    assert!(
        wrong_env_report
            .live_runtime
            .reasons
            .iter()
            .any(|r| r.contains("release_environment 'staging'")),
        "expected release_environment mismatch reason, got: {:?}",
        wrong_env_report.live_runtime.reasons
    );

    // 10. P2-3: `proposed_changes` as `Value::Object` carrying `artifact_digest` auto-binds `artifact_backed`!
    let obj_prop_draft: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({
                "baseline_eval_run_id": baseline_run.id
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;
    {
        let StoreBackend::Memory(inner) = &state.store else {
            panic!("memory store");
        };
        let mut guard = inner.write().await;
        let stored_prop = guard
            .eval_evolve_proposals
            .get_mut(&obj_prop_draft.id)
            .expect("stored proposal");
        stored_prop.proposed_changes = json!({ "artifact_digest": "c".repeat(64) });
    }
    let obj_prop_verified: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/verify", obj_prop_draft.id),
            json!({ "candidate_eval_run_id": candidate_run.id, "min_score": 1.0 }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "author"),
            ],
        ),
    )
    .await;
    let obj_req: EvalEvolveReleaseRequest = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!(
                "/api/eval/evolve-proposals/{}/request-release",
                obj_prop_verified.id
            ),
            json!({
                "environment": "staging",
                "approver_subject": "approver-1"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "requester-1"),
            ],
        ),
    )
    .await;
    assert_eq!(obj_req.release.delivery_mode, "artifact_backed");
    assert_eq!(
        obj_req.release.apollo_archive_digest.as_deref(),
        Some("c".repeat(64).as_str())
    );
}

/// P1-4 regression test: `POST /api/evolve/jobs/{id}/observe-live` MUST fail closed on
/// delivery_mode downgrade, unlinked releases, and explicit release_id vs environment mismatch.
#[tokio::test]
async fn evolve_phase2_observe_live_blocks_downgrade_unlinked_and_env_mismatch() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_EVAL_ALLOWED_HOSTS", "127.0.0.1");
    let _g_rollout = EnvVarGuard::remove("MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT");
    let _g_ctrl = EnvVarGuard::remove("MDN_AGENTS_APOLLO_HUB_URL");
    let _g_ctrl_url = EnvVarGuard::remove("MDN_AGENTS_AGENT_RELEASE_CONTROLLER_URL");

    let api_key = "sk-evolve-p1-4-key";
    let key_env = "MDN_AGENTS_TEST_EVOLVE_P1_4_KEY";
    let _g_api_key = EnvVarGuard::set(key_env, api_key);
    let target_calls = Arc::new(AtomicUsize::new(0));
    let opt_calls = Arc::new(AtomicUsize::new(0));
    let (sim_url, sim_handle) = spawn_evolve_llm_simulator(
        api_key.to_string(),
        EvolveSimulatorOptions::default(),
        target_calls,
        opt_calls,
    )
    .await;

    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    let app = build_router(state.clone());
    let (agent, _baseline_ver) = setup_evolve_provider_and_agent(
        &state,
        &app,
        sim_url,
        key_env,
        "gpt-4-pro",
        "You are an enterprise governance assistant. Provide verbose detailed explanations including evidence, approval, and audit.",
    )
    .await;
    let ds = create_dataset_with_answer_cases(
        &app,
        "p1-4-suite",
        &[("Check governance.", &["evidence", "approval", "audit"])],
    )
    .await;

    // Create and run an `artifact_backed` Evolve job.
    let created: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent.id,
                "eval_suite_id": ds.id,
                "objective": "minimize_cost",
                "delivery_mode": "artifact_backed",
                "allowed_mutation_fields": ["system_prompt", "model"],
                "candidate_models": ["gpt-4o-mini"],
                "max_rounds": 3,
                "trials_per_candidate": 1,
                "execution_mode": "live_replay",
                "synthesizer_mode": "provider",
                "synthesizer_provider": "evolve-sim-provider",
                "synthesizer_model": "gpt-4-pro"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "evolve-owner"),
            ],
        ),
    )
    .await;
    let finished: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/run", created.job.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "evolve-owner"),
            ],
        ),
    )
    .await;
    assert_eq!(finished.job.status, "completed_winner");
    assert_eq!(finished.job.delivery_mode, "artifact_backed");
    let winning_ver_id = finished.job.winning_version_id.expect("winning version");
    let winning_eval_id = finished.job.winning_eval_run_id.expect("winning eval");

    // Promote an UNLINKED `behavior_config_only` release of `winning_ver_id` in `staging`.
    let unlinked_req: AgentRelease = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/agents/{}/release-requests", agent.id),
            json!({
                "agent_version_id": winning_ver_id,
                "eval_run_id": winning_eval_id,
                "environment": "staging",
                "min_score": 0.9,
                "approver_subject": "staging-approver"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "staging-requester"),
            ],
        ),
    )
    .await;
    let unlinked_promoted: AgentRelease = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/agents/{}/releases/{}/approve",
                agent.id, unlinked_req.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "staging-approver")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(unlinked_promoted.status, "promoted");
    assert_eq!(unlinked_promoted.delivery_mode, "behavior_config_only");

    // Case 4A: Explicit staging `release_id` with `environment: "production"` MUST be rejected with 400!
    let (env_mismatch_status, env_mismatch_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/observe-live", created.job.id),
            json!({
                "environment": "production",
                "release_id": unlinked_promoted.id,
                "sample_count": 50,
                "observed_quality_score": 1.0,
                "observed_safety_compliance_rate": 1.0,
                "observed_avg_latency_ms": 10.0,
                "observed_avg_cost_usd": 0.0001
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "sre-observer"),
            ],
        ),
    )
    .await;
    assert_eq!(
        env_mismatch_status,
        StatusCode::BAD_REQUEST,
        "{env_mismatch_body}"
    );
    assert!(
        env_mismatch_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("does not match requested environment"),
        "{env_mismatch_body}"
    );

    // Case 4B: Explicit staging `release_id` with matching `environment: "staging"` MUST STILL FAIL CLOSED
    // (`identity_verified == false`, `recommendation == "rollback_recommended"`) because of BOTH
    // delivery_mode downgrade (`artifact_backed` vs `behavior_config_only`) AND unlinked proposal!
    let obs_explicit: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/observe-live", created.job.id),
            json!({
                "environment": "staging",
                "release_id": unlinked_promoted.id,
                "sample_count": 50,
                "observed_quality_score": 1.0,
                "observed_safety_compliance_rate": 1.0,
                "observed_avg_latency_ms": 10.0,
                "observed_avg_cost_usd": 0.0001
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "sre-observer"),
            ],
        ),
    )
    .await;
    let latest_explicit = &obs_explicit
        .job
        .post_deploy_observation_json
        .as_ref()
        .expect("obs")["latest"];
    assert_eq!(latest_explicit["identity_verified"], json!(false));
    assert_eq!(
        latest_explicit["recommendation"],
        json!("rollback_recommended")
    );
    let reasons_str = latest_explicit["identity_blocking_reasons"].to_string();
    assert!(
        reasons_str.contains("requires delivery_mode 'artifact_backed'")
            && reasons_str.contains("is not linked to evolve job proposal"),
        "expected delivery_mode + proposal linkage blockers, got: {reasons_str}"
    );

    // Case 4C: Auto-matched downgraded release (no explicit release_id) MUST also fail closed!
    let obs_auto: EvolveJobDetail = request_json(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/evolve/jobs/{}/observe-live", created.job.id),
            json!({
                "sample_count": 50,
                "observed_quality_score": 1.0,
                "observed_safety_compliance_rate": 1.0,
                "observed_avg_latency_ms": 10.0,
                "observed_avg_cost_usd": 0.0001
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "sre-observer"),
            ],
        ),
    )
    .await;
    let latest_auto = &obs_auto
        .job
        .post_deploy_observation_json
        .as_ref()
        .expect("obs")["latest"];
    assert_eq!(latest_auto["identity_verified"], json!(false));
    assert_eq!(latest_auto["recommendation"], json!("rollback_recommended"));

    sim_handle.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_migration_0097_evolve_release_identity_and_readback() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_insecure = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await
        .expect("connect bootstrap postgres");
    run_migrations(&bootstrap_pool)
        .await
        .expect("run migrations including 0097");

    let tenant_id = Uuid::new_v4();
    sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
        .bind(tenant_id)
        .bind("Migration 0097 Tenant")
        .bind(format!("mig-0097-{}", tenant_id.simple()))
        .execute(&bootstrap_pool)
        .await
        .expect("insert tenant");
    drop(bootstrap_pool);

    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_id}'");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |connection, _| {
            let tenant_setting = tenant_setting.clone();
            Box::pin(async move {
                connection.execute(tenant_setting.as_str()).await?;
                Ok(())
            })
        })
        .connect(&database_url)
        .await
        .expect("connect tenant postgres");

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    state.process_role = ProcessRole::Api;
    state.store = StoreBackend::Postgres(pool.clone());
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
    state.tenant_id = tenant_id;
    let app = build_router(state.clone());

    let agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": "PG 0097 Agent",
                "provider": "mock",
                "model": "mock-1",
                "system_prompt": "Baseline PG 0097 prompt."
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    let v1 = state.current_agent_version(agent.id).await.unwrap();
    let v2 = state
        .create_candidate_agent_version(
            agent.id,
            CreateAgentVersion {
                provider: v1.provider.clone(),
                model: v1.model.clone(),
                runtime_profile_id: v1.runtime_profile_id,
                system_prompt: "Candidate PG 0097 prompt.".to_string(),
                tools: v1.tools.clone(),
                runtime_config: v1.runtime_config.clone(),
                approval_policy: v1.approval_policy.clone(),
                mcp_server_ids: v1.mcp_server_ids.clone(),
                skill_ids: v1.skill_ids.clone(),
                workflow_pack_ids: v1.workflow_pack_ids.clone(),
                remote_computer_profile: v1.remote_computer_profile.clone(),
                semantic_scopes: v1.semantic_scopes.clone(),
            },
        )
        .await
        .unwrap();

    // Verify DB CHECK constraint `chk_agent_releases_artifact_backed_digest` rejects NULL, empty, and malformed digests!
    for (label, mode, bad_digest) in [
        ("null_artifact_backed", "artifact_backed", None),
        ("empty_artifact_backed", "artifact_backed", Some("")),
        (
            "prefixed_malformed_artifact_backed",
            "artifact_backed",
            Some("sha256:not-valid-hex"),
        ),
        (
            "malformed_behavior_only",
            "behavior_config_only",
            Some("not-valid-hex"),
        ),
    ] {
        let bad_insert = sqlx::query(
            "INSERT INTO agent_releases (id, tenant_id, agent_id, agent_version_id, environment, status, min_score, delivery_mode, apollo_archive_digest)
             VALUES ($1, $2, $3, $4, 'production', 'pending_approval', 1.0, $5, $6)",
        )
        .bind(Uuid::new_v4())
        .bind(tenant_id)
        .bind(agent.id)
        .bind(v2.id)
        .bind(mode)
        .bind(bad_digest)
        .execute(&pool)
        .await;
        assert!(
            bad_insert.is_err(),
            "chk_agent_releases_artifact_backed_digest must reject {label}"
        );
    }

    // Verify full Postgres persistence of delivery_mode, candidate_digest, apollo_archive_digest,
    // evolve_provenance_json, and promotion_readback_json through request-release -> approve -> verify-readback!
    let ds: EvalDataset = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/datasets",
            json!({ "name": "pg-0097-suite" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    let _c: EvalCase = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/cases", ds.id),
            json!({
                "input": { "sql": "SELECT 1" },
                "expected": { "allowed": true },
                "grading_policy": { "kind": "sql_safety" }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    let r1: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", ds.id),
            json!({ "agent_id": agent.id, "agent_version_id": v1.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    assert_eq!(r1.status, "completed");
    let r2: EvalRun = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/datasets/{}/runs", ds.id),
            json!({ "agent_id": agent.id, "agent_version_id": v2.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    assert_eq!(r2.status, "completed");
    let job_detail: EvolveJobDetail = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/evolve/jobs",
            json!({
                "agent_id": agent.id,
                "eval_suite_id": ds.id,
                "objective": "minimize_cost",
                "delivery_mode": "artifact_backed"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    assert_eq!(job_detail.job.delivery_mode, "artifact_backed");

    // Verify `artifact_backed` proposal -> request-release persists apollo_archive_digest + canonical 6-key provenance!
    let art_prop: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({ "baseline_eval_run_id": r1.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    let art_prop: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/verify", art_prop.id),
            json!({ "candidate_eval_run_id": r2.id, "min_score": 1.0 }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    assert_eq!(art_prop.status, "verified");
    let expected_archive_digest = "e".repeat(64);
    let art_req: EvalEvolveReleaseRequest = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/request-release", art_prop.id),
            json!({
                "environment": "staging",
                "delivery_mode": "artifact_backed",
                "artifact_digest": expected_archive_digest,
                "approver_subject": "pg-approver"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    assert_eq!(art_req.release.delivery_mode, "artifact_backed");
    assert_eq!(
        art_req.release.apollo_archive_digest.as_deref(),
        Some(expected_archive_digest.as_str())
    );
    assert_eq!(
        art_req
            .release
            .evolve_provenance_json
            .as_ref()
            .and_then(|v| v.get("delivery_mode")),
        Some(&json!("artifact_backed"))
    );

    let prop: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/eval/evolve-proposals",
            json!({ "baseline_eval_run_id": r1.id }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    let prop: EvalEvolveProposal = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/verify", prop.id),
            json!({ "candidate_eval_run_id": r2.id, "min_score": 1.0 }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    assert_eq!(prop.status, "verified");
    let req_out: EvalEvolveReleaseRequest = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/eval/evolve-proposals/{}/request-release", prop.id),
            json!({
                "environment": "production",
                "delivery_mode": "behavior_config_only",
                "approver_subject": "pg-approver"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author"),
            ],
        ),
    )
    .await;
    let promoted: AgentRelease = request_json(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri(format!(
                "/api/agents/{}/releases/{}/approve",
                agent.id, req_out.release.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-approver")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(promoted.status, "promoted");
    assert_eq!(
        promoted
            .promotion_readback_json
            .as_ref()
            .and_then(|v| v.get("identity_verified")),
        Some(&json!(true))
    );

    let report: ReleaseIdentityReadbackReport = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!(
                "/api/agents/{}/releases/{}/verify-readback",
                agent.id, promoted.id
            ),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-auditor"),
            ],
        ),
    )
    .await;
    assert!(report.identity_verified, "{report:?}");
}
