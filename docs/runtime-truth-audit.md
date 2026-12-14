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
| Agent Manager delegation readback & active cancel | `GET /api/workflow-runs/{id}`, `GET /api/workflow-runs/{id}/delegation`, and Web UI surfaces expose live delegation status, bridge token/action ledger, runtime adapter/cursor readback, and active cancel (`POST /api/workflow-runs/{id}/cancel`) backed by durable state and adapter cancellation. | `db/migrations/0083_runtime_adapter_delegation_state.sql`, `agent_manager_delegation_tests.rs`, and `web-ui/src/views/workflows.rs`. |
| Runtime adapter event ingest | CLI JSONL or stream output is preserved as `runtime_adapter.event` session events with sensitive fields redacted. | `record_runtime_adapter_events` in `execution.rs`. |
| Normalized runtime turn metadata & `runtime_turns` projection | Codex CLI, Claude Code CLI, Pi (`pi`), Grok CLI (`grok_cli`), and Codex App Server (`agent_cli.exec` / `record_runtime_adapter_turn_metadata`) output is mapped into `runtime.turn.started`, `runtime.item`, `runtime.tool_call`, `runtime.usage`, `runtime.final`, and `runtime.turn.completed` (source of truth in `session_events`), projected durably into tenant-scoped `runtime_turns` with forced RLS (`0105_runtime_turns_projection.sql`), and served via `GET /api/sessions/{id}/runtime-turns` with tenant/team visibility checks. Delegated `CodexAppServerRuntimeAdapter` and bridge-ingested turn events remain recorded on `session_events` directly. Final messages are stored as artifacts. | `db/migrations/0105_runtime_turns_projection.sql`, `store_runtime_turns.rs`, `handlers/sessions.rs`, `record_runtime_adapter_turn_metadata`, `core_gaps_tests.rs`, and `scripts/verify-runtime-adapter-turn-metadata.sh`. |
| Ontology-read-before-Action runtime guard (Issue `#39`) | Before proposing or executing governed MCP Ontology write actions (`apply_ontology_action`, `complete_with_action`), `ontology_read_guard.rs` verifies fresh same-session Ontology read provenance (`query_ontology`/`execute_ontology`/fresh `ContextPacket` covering target ontology & object within freshness bounds) unless a server-governed policy override or approved emergency grant exists; fails closed with structured error and `ontology.read_before_action_blocked` session event + audit log. | `ontology_read_guard.rs`, `mcp_gateway.rs`, `context_packet_runtime.rs`, `execution.rs`, and `core_gaps_tests.rs`. |
| Shared FDE mode & Evolve provenance contract registry | `contracts/fde-modes/mdn-fde-modes-v1.json` defines the canonical cross-repo FDE mode IDs (including `evolve`), artifact kinds (including `workflow_revision`), safety boundaries, and strict 6-key `evolve_provenance` schema with Rust conformance tests keeping `fde_modes.rs` and `ApolloEvolveProvenance` synchronized. | `contracts/fde-modes/mdn-fde-modes-v1.json`, `fde_modes.rs`, `types/eval.rs`, and `core_gaps_tests.rs`. |
| Runtime adapter audit summary | Completed `agent_cli.exec` adapter runs write `tool.completed` audit rows with profile, runtime type, runner, adapter-event count, normalized-turn count, and final-artifact count. | `execute_approved_agent_cli` / Remote Computer agent CLI audit details and `scripts/verify-runtime-adapter-turn-metadata.sh`. |
| Codex App Server taxonomy | App Server turn create, poll, and finalize paths emit the same normalized runtime event family with thread and turn lineage. | Codex App Server runtime recording paths in `execution.rs` and `codex_app_server_tests.rs`. |
| Approval and tool-result loopback | Approval decisions and queued execution completion write durable events and enqueue session-loop continuation (guarded against delegated split-brain wakeups). | Approval, execution job, session-loop, and `runtime_bridge_tests.rs` suites. |
| Streaming replay and reconnect | `/api/sessions/:id/stream` supports `?after_seq=`, `Last-Event-ID`, SSE event ids, replay, and live push for newly appended events. | `stream_events`, `stream_after_seq`, and `postgres_event_stream_tests.rs`. |
| Environment worker binding | Workers can bind session-loop and execution-job claim/run paths to an Environment id or worker pool/queue. | `WORKER_ENVIRONMENT_ID`, `WORKER_POOL`, `WORKER_QUEUE`, and worker binding route guards. |
| AIP Evolve trajectory & multi-turn stateful sandbox replay A/B evals | Real workflow trajectories can be captured into `trajectory_replay` eval cases (`POST /api/eval/datasets/{id}/cases/from-workflow-run`), evaluated deterministically (`execution_mode: "trajectory_replay"`, default) OR via isolated live sandbox provider re-execution (`execution_mode: "live_replay"`, including multi-turn `stateful_trajectory_replay` suites bootstrapped via `POST /api/eval/suites/stateful-business-replay` exercising `inquiry -> info_supplement -> user_approval -> execute -> lost_response -> original_order_readback -> result_writeback` across post-approval terms drift, worker restart reconciliation, duplicate/out-of-order callbacks, mid-flight cancellation, authorization revocation, and mid-flight release upgrade in an ephemeral in-memory sandbox store with `customer_grade: false`) with SSRF/DNS-pinned provider & `EvalJudge` HTTP clients, fail-closed timeout/case/token budgets, exact API-key + Bearer secret redaction, zero-external-side-effect policy/SQL/sandbox-path inspection on proposed tool calls, and aggregate latency/token/judge/stateful metrics across multi-candidate A/B matrices (`POST /api/eval/datasets/{id}/compare`), feeding gate-verified `eval_evolve_proposals` (`draft` / `verified` / `rejected_by_gate` / `rejected`, blocking offline `trajectory_replay` bypass of `live_replay` baselines) and Foundry `CandidateBundle` `agent_eval` attestations. | `db/migrations/0086_eval_evolve_proposals.sql`, `eval_live_replay.rs`, `eval_judge.rs`, `eval_runtime.rs`, `handlers/eval.rs`, `store_eval.rs`, and `eval_evolve_tests.rs`. |
| Approval-gated Evolve governance bridge | Evolve proposals can atomically materialize strictly tightening-only `draft` `PolicyRevision` rows (`POST /api/eval/evolve-proposals/{id}/draft-policy-revision`) and, once `verified`, create `pending_approval` `AgentRelease` requests (`POST /api/eval/evolve-proposals/{id}/request-release`) with `auto_approve=false` and four-eyes release approval; neither auto-activates policy nor auto-promotes releases. | `db/migrations/0087_eval_evolve_proposal_links.sql`, `policy.rs`, `handlers/eval.rs`, `store_eval.rs`, and `eval_evolve_tests.rs`. |
| Tenant-scoped durable policy runtime | Runtime policy activation, `<100%` staged canary rollouts, rollout cancellation, and rollback persist per tenant in `tenant_policy_runtime_state` with forced RLS and fail-closed reads, staying isolated across tenants and consistent across API restarts, multiple replicas, standalone workers, MCP governance bridge calls, and eval graders. | `db/migrations/0088_tenant_policy_runtime_state.sql`, `policy_runtime.rs`, `store_policy_revisions.rs`, and `policy_runtime_tests.rs`. |
| Direct Streamable HTTP MCP transport & Ontology seam | Team-scoped `McpServerRecord` entries support `transport = "streamable_http"` speaking MCP JSON-RPC 2.0 (`initialize`, `notifications/initialized`, paginated `tools/list`, `tools/call`, session `DELETE` teardown, JSON + SSE responses) directly with catalog-authorized (`secret_records`) Vault Bearer auth (`auth_secret_ref`), no-proxy zero-redirect SSRF/DNS-pinning defense (same-origin `health_url`, IMDS/CGNAT/IPv6-transition/query/unallowlisted-loopback blocks), `read_only` discovery (`annotations.readOnlyHint`), fail-closed `pinned_ontology` / `pinned_organization_id` scoping, and `ApprovalCommitToken` target binding across both approved execution and delegated `runtime_bridge` calls. | `mcp_gateway.rs`, `provider_mcp_runtime.rs`, `handlers/mcp.rs`, `execution.rs`, `context_packet_runtime.rs`, `approval_runtime.rs`, `streamable_http_mcp_tests.rs`, and `docs/three-repo-integration-architecture.md`. |
| MDN Foundry trace correlation, Evolve D2 bundle gate, time/revision-bounded Ontology projection sync & pre-action dependency gate | Governed `streamable_http` MCP servers bridge MDN Agents `WorkflowRun` execution traces (`POST /api/workflow-runs/{id}/foundry-trace-correlation` -> `ontology_record_trace_correlation`), AIP Evolve verified/rejected-by-gate proposals (`POST /api/eval/evolve-proposals/{id}/foundry-bundle-evaluation` -> `ontology_record_bundle_evaluation` with `evaluatorKind: "agent_eval"`, server-reverified checks/digest requiring `completed` candidate runs for `passed=true`, and `{ evaluation, bundleState }` response extraction), and single-session bounded paginated MDN Foundry `query_ontology` projections (`POST /api/semantic-sources/{id}/sync-foundry` -> atomic transactional `SemanticObject` upserts recording `observed_at`, `source_revision`, `release_id`, `max_staleness_secs`, and `valid_until`), dynamically degrading expired `valid_until <= now` projections to `"stale"` (`freshness_ttl_expired`) on readback and `ContextPacket` gates even if background sync halted, and enforcing fail-closed pre-action dependency freshness & source-revision checks (`POST /api/foundry/pre-action-check` and `mcp.call` `apply_ontology_action` / `complete_with_action` hooks across transitive `SemanticLink` dependencies, surfacing `freshness_ttl_expired` and `source_revision_drift`). Live multi-process verification (`local_live_three_repo_e2e`, `customer_grade: false`) proves the real HTTP/JSON-RPC wire loop across synthetic Operation Forge CRM `.ttl` -> `Forge/mdn-foundry` (`MDNCompany 0.3.0`) -> real `MDN-Foundry` `v0.10.0+` Gateway -> real `mdn-agents-api` + HashiCorp Vault KV v2 + Postgres 17. | `foundry_bridge.rs`, `handlers/workflows.rs`, `handlers/eval.rs`, `handlers/foundry.rs`, `handlers/semantic.rs`, `context_packet_runtime.rs`, `execution.rs`, `request_auth.rs`, `store_semantic_kernel.rs`, `mcp_gateway.rs`, `foundry_bridge_tests.rs`, `scripts/verify-three-repo-foundry-live-e2e.sh`, `scripts/lib/mdn-foundry-e2e-harness.mjs`, and `docs/three-repo-integration-architecture.md`. |
| Cross-repo Foundry impact analysis, persistent dependency linkage, unified bundles & Palantir-aligned Multi-Mode AI FDE delivery lifecycle (P0–P2) | Tenant-scoped `foundry_ontology_dependencies` (`0089`, forced RLS) bind MDN Foundry Ontology resources to `WorkflowDefinition`s and `EvalDataset`s (`GET/POST /api/foundry/dependencies`, `DELETE /api/foundry/dependencies/{id}`). Shared `resolve_foundry_dependency_impact` drives both `POST /api/foundry/impact-analysis` and `plan_foundry_impact_evolve` (`POST /api/eval/foundry-impact-plan`, `POST /api/eval/foundry-impact-evolve`, and `POST /api/fde/proposals`) as the primary blast-radius graph (direct + transitive `eval_gate_refs` and captured trajectories) with heuristic scope/tool/eval-case matching as a deduplicated additive fallback (`match_sources`, `matched_reasons`, `matched_targets`). Tenant-scoped `fde_proposals` (`0090`, `0093`, `0094`, forced RLS) support 6 canonical FDE modes (`data_integration`, `ontology_editing`, `governance_triage`, `exploration`, active `functions_editing`, and active `workshop_builder`) served via `GET /api/fde/modes`, the `foundry_fde` agent profile, fail-closed `wasm_function` and `workshop_view` artifact validation, server-side canonical SHA-256 `artifact_digest`, and a fail-closed four-eyes human delivery lifecycle (`GET/POST /api/fde/proposals`, `GET /api/fde/proposals/{id}`, `/approve`, `/reject`, `/continue`, `/cancel`, plus constant-time anti-TOCTOU `POST /api/fde/proposals/{id}/apply-receipt` recording `applied_by`, `applied_at`, `execution_receipt`, and `applied`/`execution_failed` audit-chain states). `web-ui/src/views/workflows.rs` renders `PersistedFdeProposalsPanel` with XSS-safe mode pills, structured diff viewer, artifact cards, applied receipt chips, status filters, `matched_targets`, chronological `audit_history`, and explicit four-eyes guards (`viewer_subject_id`, `viewer_can_approve`, `viewer_approval_block_reason`). Verified live across real `MDN-Foundry` + `mdn-agents-api` + Vault KV v2 + Postgres 17 in `scripts/verify-three-repo-foundry-live-e2e.sh` (`local_live_three_repo_e2e`, `customer_grade: false`). | `db/migrations/0089_foundry_ontology_dependencies.sql`, `db/migrations/0090_fde_proposals.sql`, `db/migrations/0093_fde_modes_and_proposal_artifacts.sql`, `db/migrations/0094_fde_proposal_apply_receipts.sql`, `fde_modes.rs`, `store_foundry_dependencies.rs`, `store_fde_proposals.rs`, `foundry_impact.rs`, `handlers/foundry.rs`, `foundry_bridge.rs`, `rid.rs`, `handlers/eval.rs`, `web-ui/src/views/workflows.rs`, `foundry_bridge_tests.rs`, `migration_tests.rs`, `scripts/verify-three-repo-foundry-live-e2e.sh`, `scripts/lib/live-replay-mock-server.mjs`, and `docs/three-repo-integration-architecture.md`. |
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
