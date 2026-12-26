# Runtime Truth Audit

This audit fixes the current Agent OS boundary after the architecture refocus.
It answers one question: what runtime behavior is implemented and evidenced
inside MDN Agents today, and what core runtime work remains.

## Fixed Boundary

MDN Agents is the Agent OS managed runtime. It owns sessions, events, tool
routing, policy, approvals, audit, artifacts, threads, resume cursors,
streaming, worker leases, eval/evolve governance, and release approval gates.

Codex CLI, Claude Code CLI, Codex App Server, Pi (`pi`), and future
hosted runtimes are runtime adapters called and supervised by MDN Agents via
the unified `RuntimeAdapter` contract and Scoped MCP/Tool Governance Bridge.
They are not the Agent OS itself.

Manager Agents are managed agents running on MDN Agents. They coordinate
WorkItems, Assignments, Reviews, escalations, delegated runtime runs, and child
threads. They do not own a second execution stack.

The legacy built-in Ontology engine / Builder / OSDK stack has been removed
(`db/migrations/0084_drop_legacy_ontology_engine.sql`); semantic context stays
scoped to external semantic objects, links, and context packets layered on top
of the managed runtime.

## Implemented Runtime Facts

| Area | Current status | Evidence |
| --- | --- | --- |
| Durable session input | `POST /api/sessions/:id/events` persists incoming session events and wakes the session loop. | Session-event tests cover `user.message`, `user.custom_tool_result`, and session goal events driving loop jobs. |
| Session-loop cursor | Session-loop jobs store `pending_event_seq_start`, `pending_event_seq_end`, and `processed_event_seq`. Workers process explicit event windows and advance the high-water mark on completion. | `db/migrations/0041_session_loop_event_cursor.sql` and `store_session_loop_jobs.rs`. |
| Unified `RuntimeAdapter` & capability catalog | `RuntimeAdapterRegistry` exposes adapter contracts (`codex_cli`, `claude_code`, `codex_app_server`, `pi`, `grok_cli`) and `GET /api/runtime-adapters` readback for capability-gated delegation, pre-action interception, active cancel, and native resume. `grok_cli` enforces fail-closed release-gate checks (`validate_grok_cli_profile_contract` rejecting `--yolo`/`--always-approve`/`--permission-mode bypassPermissions`/`--include-partial-messages`, requiring `--output-format streaming-messages-json` and trailing `-p`/`--single`) and `grok_cli_launch_args` ordering. | `runtime_adapter.rs`, `agent_runtime_profile_release.rs`, `cli_input.rs`, `runtime_adapter_contract_tests.rs`, `pi_runtime_conformance_tests.rs`, `agent_manager_delegation_tests.rs`, and `core_gaps_tests.rs`. |
| Scoped MCP/Tool Governance Bridge | External harnesses receive scoped, short-lived, single-attempt bridge tokens (`runtime_bridge_tokens`) and route side-effecting tool calls and subgrants through `/api/runtime-bridge/*` (`runtime_delegated_actions`) with idempotency, policy/approval enforcement, and zero-split-brain Postgres delegated wakeup guards. | `db/migrations/0085_runtime_bridge_and_delegation_actions.sql`, `handlers/runtime_bridge.rs`, `store_runtime_bridge.rs`, and `runtime_bridge_tests.rs`. |
| Dual-backend Pi conformance | Pi (`pi`) runs through the same `RuntimeAdapter` trait, normalized event taxonomy, MCP governance bridge, approval resume, and active cancel contract as Codex/Claude adapters. | `pi_runtime_conformance_tests.rs` and `runtime_adapter.rs`. |
| Agent Manager session center | `GET /api/sessions` filters visible sessions by agent version and origin. Direct API, workflow (primary and graph step), and new handoff specialist session creation paths record origin independently of FDE mode while reuse preserves the existing session origin. The read-only console replays events and typed interaction state through a selected sequence. Current context packets, tool calls, audit rows and threads are available in Current view. | [Session origin contract](session-origin-contract.md), `db/migrations/0102_session_origin.sql`, `session_origin_tests.rs`, `session_interaction_tests.rs`, and `web-ui/src/agent_manager_model.rs`. |
| Agent Manager delegation readback & active cancel | `GET /api/workflow-runs/{id}`, `GET /api/workflow-runs/{id}/delegation`, and Web UI surfaces expose live delegation status, bridge token/action ledger, runtime adapter/cursor readback, and active cancel (`POST /api/workflow-runs/{id}/cancel`) backed by durable state and adapter cancellation. | `db/migrations/0083_runtime_adapter_delegation_state.sql`, `agent_manager_delegation_tests.rs`, and `web-ui/src/views/workflows.rs`. |
| Runtime adapter event ingest | CLI JSONL or stream output is preserved as `runtime_adapter.event` session events with sensitive fields redacted. | `record_runtime_adapter_events` in `execution.rs`. |
| Normalized runtime turn metadata & `runtime_turns` projection | Codex CLI, Claude Code CLI, Pi (`pi`), Grok CLI (`grok_cli`), and Codex App Server (`agent_cli.exec` / `record_runtime_adapter_turn_metadata`) output is mapped into `runtime.turn.started`, `runtime.item`, `runtime.tool_call`, `runtime.usage`, `runtime.final`, and `runtime.turn.completed` (source of truth in `session_events`), projected durably into tenant-scoped `runtime_turns` with forced RLS (`0105_runtime_turns_projection.sql`), and served via `GET /api/sessions/{id}/runtime-turns` with tenant/team visibility checks. Delegated `CodexAppServerRuntimeAdapter` and bridge-ingested turn events remain recorded on `session_events` directly. Final messages are stored as artifacts. | `db/migrations/0105_runtime_turns_projection.sql`, `store_runtime_turns.rs`, `handlers/sessions.rs`, `record_runtime_adapter_turn_metadata`, `core_gaps_tests.rs`, and `scripts/verify-runtime-adapter-turn-metadata.sh`. |
| Ontology-read-before-Action runtime guard (Issue `#39`) | Before proposing or executing governed MCP Ontology write actions (`apply_ontology_action`, `complete_with_action`, `execute_ontology_action`, `ontology_apply_action_batch`), `ontology_read_guard.rs` verifies fresh same-session Ontology read provenance (`query_ontology`/`execute_ontology`/fresh `ContextPacket` covering target ontology & object within freshness bounds) unless a server-governed policy override or approved emergency grant exists; fails closed with structured error and `ontology.read_before_action_blocked` session event + audit log. | `ontology_read_guard.rs`, `mcp_gateway.rs`, `context_packet_runtime.rs`, `execution.rs`, and `core_gaps_tests.rs`. |
| Shared FDE mode & Evolve provenance contract registry | `contracts/fde-modes/mdn-fde-modes-v1.json` defines the canonical cross-repo FDE mode IDs (including `evolve`), artifact kinds (including `workflow_revision`), safety boundaries, and strict 6-key `evolve_provenance` schema with Rust conformance tests keeping `fde_modes.rs` and `ApolloEvolveProvenance` synchronized. | `contracts/fde-modes/mdn-fde-modes-v1.json`, `fde_modes.rs`, `types/eval.rs`, and `core_gaps_tests.rs`. |
| Runtime adapter audit summary | Completed `agent_cli.exec` adapter runs write `tool.completed` audit rows with profile, runtime type, runner, adapter-event count, normalized-turn count, and final-artifact count. | `execute_approved_agent_cli` / Remote Computer agent CLI audit details and `scripts/verify-runtime-adapter-turn-metadata.sh`. |
| Codex App Server taxonomy | App Server turn create, poll, and finalize paths emit the same normalized runtime event family with thread and turn lineage. | Codex App Server runtime recording paths in `execution.rs` and `codex_app_server_tests.rs`. |
| Approval and tool-result loopback | Approval decisions and queued execution completion write durable events and enqueue session-loop continuation (guarded against delegated split-brain wakeups). | Approval, execution job, session-loop, and `runtime_bridge_tests.rs` suites. |
| Streaming replay and reconnect | `/api/sessions/:id/stream` supports `?after_seq=`, `Last-Event-ID`, SSE event ids, replay, and live push for newly appended events. | `stream_events`, `stream_after_seq`, and `postgres_event_stream_tests.rs`. |
| Environment worker binding | Workers can bind session-loop and execution-job claim/run paths to an Environment id or worker pool/queue. | `WORKER_ENVIRONMENT_ID`, `WORKER_POOL`, `WORKER_QUEUE`, and worker binding route guards. |
| AIP Evolve trajectory, multi-turn sandbox & Foundry-native AIP Eval platform | Real workflow trajectories can be captured into `trajectory_replay` eval cases (`POST /api/eval/datasets/{id}/cases/from-workflow-run`) or generated from failed workflows, recent sessions, and Foundry object sets (`POST /api/eval/datasets/{id}/generate-cases`), and evaluated deterministically (`trajectory_replay`), via isolated live sandbox provider re-execution (`live_replay`, including `stateful_trajectory_replay` and declarative `multi_turn_sandbox` with `customer_grade: false`), OR via Foundry-native `foundry_trial` execution across `agent_version`, `model_config`, `foundry_workflow_revision`, and `foundry_function` targets with fail-closed `mdn-jcs-v1` + `ontology_get_trial_workflow_receipt` readback verification, multi-trial `eval_run_case_trials` (`0103`, forced RLS) statistics (`pass@1`, `pass@k`, `pass_all_k`, latency percentiles), governed External HTTP and built-in LLM provider judges with Foundry clearance checks, pre-persistence + readback/export secret redaction, admin-only detail/trace/export/metrics-history APIs (`GET /api/eval/runs/{id}`, `/traces`, `/export`, `/api/eval/datasets/{id}/metrics-history`), and multi-candidate A/B matrices (`POST /api/eval/datasets/{id}/compare`), feeding gate-verified `eval_evolve_proposals` and Foundry `CandidateBundle` `agent_eval` attestations. | `db/migrations/0086_eval_evolve_proposals.sql`, `db/migrations/0103_aip_eval_platform.sql`, `eval_foundry_trial.rs`, `eval_live_replay.rs`, `eval_judge.rs`, `eval_runtime.rs`, `handlers/eval.rs`, `store_eval.rs`, `eval_evolve_tests.rs`, and `eval_aip_platform_tests.rs` (including live Postgres 17 `0103` + `NOBYPASSRLS` coverage). |
| Approval-gated Evolve governance bridge | Evolve proposals can atomically materialize strictly tightening-only `draft` `PolicyRevision` rows (`POST /api/eval/evolve-proposals/{id}/draft-policy-revision`) and, once `verified`, create `pending_approval` `AgentRelease` requests (`POST /api/eval/evolve-proposals/{id}/request-release`) with `auto_approve=false` and four-eyes release approval; neither auto-activates policy nor auto-promotes releases. | `db/migrations/0087_eval_evolve_proposal_links.sql`, `policy.rs`, `handlers/eval.rs`, `store_eval.rs`, and `eval_evolve_tests.rs`. |
| Tenant-scoped durable policy runtime | Runtime policy activation, `<100%` staged canary rollouts, rollout cancellation, and rollback persist per tenant in `tenant_policy_runtime_state` with forced RLS and fail-closed reads, staying isolated across tenants and consistent across API restarts, multiple replicas, standalone workers, MCP governance bridge calls, and eval graders. | `db/migrations/0088_tenant_policy_runtime_state.sql`, `policy_runtime.rs`, `store_policy_revisions.rs`, and `policy_runtime_tests.rs`. |
| Direct Streamable HTTP MCP transport & Ontology seam | Team-scoped `McpServerRecord` entries support `transport = "streamable_http"` speaking MCP JSON-RPC 2.0 (`initialize`, `notifications/initialized`, paginated `tools/list`, `tools/call`, session `DELETE` teardown, JSON + SSE responses) directly with catalog-authorized (`secret_records`) Vault Bearer auth (`auth_secret_ref`), no-proxy zero-redirect SSRF/DNS-pinning defense (same-origin `health_url`, IMDS/CGNAT/IPv6-transition/query/unallowlisted-loopback blocks), `read_only` discovery (`annotations.readOnlyHint`), fail-closed `pinned_ontology` / `pinned_organization_id` scoping, and `ApprovalCommitToken` target binding across both approved execution and delegated `runtime_bridge` calls. | `mcp_gateway.rs`, `provider_mcp_runtime.rs`, `handlers/mcp.rs`, `execution.rs`, `context_packet_runtime.rs`, `approval_runtime.rs`, `streamable_http_mcp_tests.rs`, and `docs/three-repo-integration-architecture.md`. |
| MDN Foundry trace correlation, Evolve D2 bundle gate, time/revision-bounded Ontology projection sync & pre-action dependency gate | Governed `streamable_http` MCP servers bridge MDN Agents `WorkflowRun` execution traces (`POST /api/workflow-runs/{id}/foundry-trace-correlation` -> `ontology_record_trace_correlation`), AIP Evolve verified/rejected-by-gate proposals (`POST /api/eval/evolve-proposals/{id}/foundry-bundle-evaluation` -> `ontology_record_bundle_evaluation` with `evaluatorKind: "agent_eval"`, server-reverified checks/digest requiring `completed` candidate runs for `passed=true`, and `{ evaluation, bundleState }` response extraction), and single-session bounded paginated MDN Foundry `query_ontology` projections (`POST /api/semantic-sources/{id}/sync-foundry` -> atomic transactional `SemanticObject` upserts recording `observed_at`, `source_revision`, `release_id`, `max_staleness_secs`, and `valid_until`), dynamically degrading expired `valid_until <= now` projections to `"stale"` (`freshness_ttl_expired`) on readback and `ContextPacket` gates even if background sync halted, and enforcing fail-closed pre-action dependency freshness & source-revision checks (`POST /api/foundry/pre-action-check` and `mcp.call` `apply_ontology_action` / `complete_with_action` hooks across transitive `SemanticLink` dependencies, surfacing `freshness_ttl_expired` and `source_revision_drift`). Live multi-process verification (`local_live_three_repo_e2e`, `customer_grade: false`) proves the real HTTP/JSON-RPC wire loop across synthetic Operation Forge CRM `.ttl` -> `Forge/mdn-foundry` (`MDNCompany 0.3.0`) -> real `MDN-Foundry` `v0.10.0+` Gateway -> real `mdn-agents-api` + HashiCorp Vault KV v2 + Postgres 17. | `foundry_bridge.rs`, `handlers/workflows.rs`, `handlers/eval.rs`, `handlers/foundry.rs`, `handlers/semantic.rs`, `context_packet_runtime.rs`, `execution.rs`, `request_auth.rs`, `store_semantic_kernel.rs`, `mcp_gateway.rs`, `foundry_bridge_tests.rs`, `scripts/verify-three-repo-foundry-live-e2e.sh`, `scripts/lib/mdn-foundry-e2e-harness.mjs`, and `docs/three-repo-integration-architecture.md`. |
| Cross-repo Foundry impact analysis, persistent dependency linkage, unified bundles & Palantir-aligned Multi-Mode AI FDE delivery lifecycle (P0–P2) | Tenant-scoped `foundry_ontology_dependencies` (`0089`, forced RLS) bind MDN Foundry Ontology resources to `WorkflowDefinition`s and `EvalDataset`s (`GET/POST /api/foundry/dependencies`, `DELETE /api/foundry/dependencies/{id}`). Shared `resolve_foundry_dependency_impact` drives both `POST /api/foundry/impact-analysis` and `plan_foundry_impact_evolve` (`POST /api/eval/foundry-impact-plan`, `POST /api/eval/foundry-impact-evolve`, and `POST /api/fde/proposals`) as the primary blast-radius graph (direct + transitive `eval_gate_refs` and captured trajectories) with heuristic scope/tool/eval-case matching as a deduplicated additive fallback (`match_sources`, `matched_reasons`, `matched_targets`). Tenant-scoped `fde_proposals` (`0090`, `0093`, `0094`, `0095`, `0104`, forced RLS) support 8 canonical FDE modes (`data_integration`, `ontology_editing`, `governance_triage`, `exploration`, active `functions_editing`, active `workshop_builder`, `ontology_assistant`, and `evolve`) served via `GET /api/fde/modes`, the `foundry_fde` agent profile, fail-closed `wasm_function`, `workshop_view`, and `workflow_revision` artifact validation, server-side canonical SHA-256 `artifact_digest` (`mdn-jcs-v1`), and a fail-closed four-eyes human delivery lifecycle (`GET/POST /api/fde/proposals`, `GET /api/fde/proposals/{id}`, `/approve`, `/reject`, `/continue`, `/cancel`, plus constant-time anti-TOCTOU `POST /api/fde/proposals/{id}/apply-receipt` verifying artifact consistency and atomically syncing linked `evolve_fleet_runs`). `web-ui/src/views/workflows.rs` renders `PersistedFdeProposalsPanel` with XSS-safe mode pills, structured diff viewer, artifact cards, applied receipt chips, status filters, `matched_targets`, chronological `audit_history`, and explicit four-eyes guards (`viewer_subject_id`, `viewer_can_approve`, `viewer_approval_block_reason`). Verified live across real `MDN-Foundry` + `mdn-agents-api` + Vault KV v2 + Postgres 17 in `scripts/verify-three-repo-foundry-live-e2e.sh` (`local_live_three_repo_e2e`, `customer_grade: false`). | `db/migrations/0089_foundry_ontology_dependencies.sql`, `db/migrations/0090_fde_proposals.sql`, `db/migrations/0093_fde_modes_and_proposal_artifacts.sql`, `db/migrations/0094_fde_proposal_apply_receipts.sql`, `db/migrations/0095_aifde_blocked_loop_scoping_and_assistant.sql`, `db/migrations/0104_aip_evolve_fleet.sql`, `fde_modes.rs`, `store_foundry_dependencies.rs`, `store_fde_proposals.rs`, `foundry_impact.rs`, `handlers/foundry.rs`, `foundry_bridge.rs`, `rid.rs`, `handlers/eval.rs`, `web-ui/src/views/workflows.rs`, `foundry_bridge_tests.rs`, `migration_tests.rs`, `scripts/verify-three-repo-foundry-live-e2e.sh`, `scripts/lib/live-replay-mock-server.mjs`, and `docs/three-repo-integration-architecture.md`. |
| AIP Evolve workflow optimization fleet & Agent Graph (deterministic orchestrator scaffold) | Admin-only `/api/evolve/runs*` (`preview-brief`, create, list, detail, `/execute`, `/graph`, `/resume`, `/cancel`) and tenant-scoped forced-RLS tables (`evolve_fleet_runs`, `evolve_fleet_nodes`, `evolve_fleet_insights`, `evolve_fleet_artifacts` in `0104_aip_evolve_fleet.sql`) coordinate a Palantir-aligned 6-stage deterministic/templated orchestrator scaffold (`analysis`, `test_creation`, `model_swapping`, `prompt_engineering`, `evaluation`, `proposal_writing`) backed by real Foundry MCP calls (`inspect_workflow_revisions`, fail-closed `check_model_clearance` on both baseline and candidates, `evaluation_cases_from_set`, isolated `trial_workflow_step`, fail-closed `create_workflow_candidate_revision`), Rust scoring (`score_foundry_trial_receipt_tool`), requester-owned four-eyes `workflow_revision` proposals, atomic CAS execution locking, non-triggering session events (avoiding split-brain `session_loop_jobs`), and installable `packs/aip-evolve/` pack artifacts with `customer_grade` connector readiness contracts. Individual specialist nodes currently record durable graph/thread/handoff telemetry around deterministic template synthesis rather than running autonomous multi-turn specialist LLM sessions or live `eval_judge` rubric turns. | `db/migrations/0104_aip_evolve_fleet.sql`, `evolve_fleet.rs`, `handlers/evolve_fleet.rs`, `store_evolve_fleet.rs`, `types/evolve_fleet.rs`, `packs/aip-evolve/`, and `evolve_fleet_tests.rs`. |
| Governed Ontology workflow improvement lifecycle (`#163`, extending `#161`/`#162`) | Admin-only `/api/evolve/workflow-improvements*` (`diagnose`, list, detail, `/trials`, `/approve-promotion`, `/promote`, `/verify-outcomes`, `/cancel`) and tenant-scoped forced-RLS tables (`evolve_workflow_improvements`, `evolve_workflow_improvement_trials`, `evolve_workflow_improvement_outcomes` in `0109_governed_workflow_improvements.sql`) drive zero-training diagnosis from scoped Foundry observations and pre-LLM intake-triage cursors, compare competing whole-workflow edits (deterministic Action graphs and Wave 1 A2 budget-gated mixed full workflows) on paired isolated trials with untouched holdout veto, stop execution fail-closed on unsafe edits (`blocked_unsafe`) or stale baselines (`blocked_stale`), enforce independent tenant `PolicyRuntime` + four-eyes/three-party promotion (`proposer != evaluator != approver`), and verify post-adoption non-fixture executions and independent outcome reviewers to establish `outcome_verified_benefit` or trigger `regression_quarantined` + a four-eyes rollback FDE proposal without silent mutation, strictly separating `simulation`, `real_readback`, and `deployment` (`customer_grade: false`) evidence. | `db/migrations/0109_governed_workflow_improvements.sql`, `evolve_workflow_improvement.rs`, `store_workflow_improvements.rs`, `handlers/evolve_fleet.rs`, and `governed_workflow_improvement_tests.rs`. |
| Native dependency-aware `/readyz` & in-process Vault token reload / AppRole renewal | Unauthenticated `GET /readyz` verifies PostgreSQL connectivity (`SELECT 1` with 3s bounded timeout) + `schema_migrations` readiness and, when Vault is configured, Vault health (`/v1/sys/health`) + token validity (`/v1/auth/token/lookup-self`) without leaking secrets, returning HTTP `200` (`ready`) or `503` (`not_ready`); `deploy/k8s/api.yaml` sets `readinessProbe` to `/readyz` while keeping `livenessProbe` on fast process-only `GET /healthz`. `secrets.rs` supports dynamic Vault token sources (`MDN_AGENTS_VAULT_TOKEN_FILE`, `MDN_AGENTS_VAULT_ENV_JSON`, and Vault AppRole `MDN_AGENTS_VAULT_ROLE_ID` / `MDN_AGENTS_VAULT_SECRET_ID` + `*_FILE` / `MDN_AGENTS_VAULT_APPROLE_MOUNT`) alongside static `MDN_AGENTS_VAULT_TOKEN`, with mtime change detection, redacted `Debug` output, and automatic in-process token reload/re-login + single retry on Vault `403`/`401`. | `handlers/deployment.rs`, `secrets.rs`, `vault_readiness_runtime.rs`, `deploy/k8s/api.yaml`, and `main_tests.rs`. |
| Live Postgres 17 CI & restart/resume core drill | GitHub Actions runs live Postgres 17 integration tests (`--ignored`) including migrations, RLS isolation, delegated wakeup guard SQL trigger, and Evolve persistence. A local Postgres-backed gate also verifies API/worker restart-resume cursor advancement, thread lineage, stale-worker rejection, and runtime adapter final-message evidence. | `.github/workflows/ci.yml` (`postgres` / `Postgres tests`), `migration_tests.rs`, `eval_evolve_tests.rs`, and `scripts/managed-session-restart-resume-core-gate.sh`. |
| Production-like target deployment drill (pilot) | A repeatable Docker Postgres 17 + HashiCorp Vault 1.17 + RS256 OIDC verifying ingress drill exercises split `MDN_AGENTS_PROCESS_ROLE=api` and external `MDN_AGENTS_PROCESS_ROLE=worker` (`MDN_AGENTS_EXECUTION_WORKER=queue`, API without worker token), `MDN_AGENTS_INSECURE_DEV_AUTH=false`, `MDN_AGENTS_TENANT_ROUTING_MODE=tenant_routed` with a distinct `NOBYPASSRLS` runtime Postgres role, Postgres `memberships` RBAC without trusted role headers, Vault KV v2 secret creation/rotation, worker stop/replacement restart-resume cursor advancement + SSE `?after_seq=` / `Last-Event-ID` replay, Postgres `pg_dump`/restore parity, and static K8s deployment safety gates. Emits `evidence_class: "production_like_pilot"` with `customer_grade: false` (does not substitute for managed K8s/HSM/enterprise IdP/SIEM customer target drills). | `scripts/verify-production-like-target-drill.sh`, `scripts/lib/oidc-ingress-drill-proxy.mjs`, and `.github/workflows/ci.yml` (`Static gates`). |

## Task Execution Flow

The deployed worker in `deploy/k8s/worker.yaml` runs `mdn-agents-api` with
`MDN_AGENTS_PROCESS_ROLE=worker`. `worker_daemon.rs` calls the governed worker
entrypoints directly. The separate `mdn-agents-worker` binary is the HTTP
compatibility transport; production API role restrictions still apply to it.
Both transports use `worker_scheduler.rs`, so session exclusion, bounded
concurrency, queue fairness, and finite-batch outcomes share one implementation.

- `WORKER_CONCURRENCY` defaults to 4 and accepts 1–32. Independent sessions may
  progress concurrently; a session retains exclusive execution. Store-level
  workflow/loop claims also fence competing workers. An unresolved HTTP-work
  identity is run exclusively rather than guessed.
- `RUN_ONCE=1` processes one discovered snapshot. `MAX_JOBS` limits handled
  attempts, including failures (claim rejections do not consume the budget); a finite batch with failed or uncertain attempts
  exits unsuccessfully. Neither exit code nor an acknowledged turn replaces the
  task's persisted completion status.
- Pending approvals, tools, and execution outcomes prevent a new model-turn
  claim without consuming its cursor or budget. The accumulated input resumes
  after the decision and execution are resolved.
- A managed turn settles its result and workflow state before acknowledging its
  queue job. A recorded `complete_task` result finishes the relevant step; shared
  primary sessions stay open between steps and close after the graph completes.
  Recovery consumes existing completion evidence without rerunning the model or
  tools, and later cancellation prevents graph continuation.
- After a partial handoff assignment, the same authenticated caller can resend
  the original assignment request. The endpoint returns HTTP 200 with the
  original assignment and specialist session IDs after recovering initialization.
  A conflicting request, a fully initialized assignment, or a legacy assignment
  without an original request digest retains the duplicate-request error.
- Both managed and delegated paths receive the full task and step input as data;
  the console summary is only used for control metadata, not as the task itself.
- Harness input reads the current event window plus historical task markers and
  completion witnesses. Counts still describe the durable timeline; diagnostic
  payloads are not fetched into every context-building pass. Execution records and workflow
  reconciliation are scoped to the exact session, including child sessions.
- The task page submits the existing `/api/workflow-runs` contract and shows
  progress, delegation/runtime adapter readback, session results, child-session
  artifacts, and relevant approvals. Operators receive a visible, published
  capability catalog; full workflow configuration, eval/evolve governance, and
  management remain admin-only. Starting a run also checks access to its default
  agent. This is a read-catalog projection, not a new workflow or authorization
  service.

These are implementation boundaries. Local mock-provider and Postgres 17 CI
tests establish their tested behavior; target-specific production readiness
still requires deployment and runtime evidence per
`docs/enterprise-product-completion-contract.md`.

## Important Gaps

- `runtime_turns` (`0105_runtime_turns_projection.sql`) now provides a durable, tenant-scoped, forced-RLS query projection alongside the append-only `session_events` source of truth via `GET /api/sessions/{id}/runtime-turns`. Historical sessions prior to `0105` remain queryable via `session_events` unless explicitly backfilled.
- `MDN_AGENTS_EXECUTION_WORKER` still defaults to inline execution for local
  development. Production-like drains should run with
  `MDN_AGENTS_EXECUTION_WORKER=queue` and external workers.
- Codex App Server uses the normalized taxonomy, but richer native payload
  support can still be added as that adapter surface grows.
- Live sandbox replay evals (`execution_mode: "live_replay"`) support both
  single-turn dry-run policy/SQL/sandbox inspection and multi-turn stateful
  business trajectory simulation inside an isolated ephemeral in-memory sandbox
  store (`customer_grade: false`) with optional HTTP `EvalJudge` grading;
  containerized multi-service external target staging drills remain
  target-specific (`customer_grade: false`).
- A capped live replay reserves each OpenAI-compatible call against the remaining
  run budget before dispatch. Configure positive prompt and completion rates in
  cents per 1,000 tokens and any per-request fee. Pricing uses the stored tariff,
  one token per serialized request byte plus 128 framing tokens, and the maximum
  output token count. This bounds admission under those assumptions. It cannot
  enforce a remote vendor invoice. Capped runs disable stream-options retry and
  reject external judges because their contracts lack a bounded charge.
  Unresolved usage or a cost above the reservation blocks further capped calls.
  Match trial `provider_receipts` to `GET /v1/budgets/ledger?run_id=<eval-run-id>`
  by reservation and entry IDs. A held reservation is not settled usage.
- Any specific deployment readiness claim still needs live target-environment
  restart/resume, TLS/OIDC, durable storage, and controller evidence against
  that deployment target, not only CI or local core drills.
- Customer-grade enterprise OIDC / multi-tenant target drills remain open next
  slices beyond `MDN-Agents v0.3.0` + `MDN-Foundry v0.19.0` + `MDN-Apollo v0.10.0`.

## Next Core Work

1. Keep runtime correctness stable: session event log, cursor, queue worker,
   `RuntimeAdapter` / MCP governance bridge, approval/tool-result loopback,
   streaming, and audit.
2. Expand Evolve & release governance toward automated staging-sandbox replay
   and richer rollout telemetry while keeping policy activation and production
   release promotion strictly approval-gated.
3. Continue moving productization upward into WorkItem, Project, Assignment,
   Review, Agent Teammate, Squad, Activity Feed, and Manager Agent workflows on
   top of the single managed runtime.
