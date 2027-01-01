# Three-Repository Platform & Solution Integration Architecture

For platform-wide ownership and installation evidence, see [Foundry platform acceptance](foundry-platform-acceptance.md). For the pinned zero-skip release matrix, see [release/three-repo-manifest.json](../release/three-repo-manifest.json).

This document defines the code-verified architectural boundary and integration contract across the **three generic platform repositories** (`MDN-Foundry`, `MDN-Apollo`, `MDN-Agents`) and **independent business Solution repositories** (`Forge`, `monday-foundry-solution`, `operation-forge-ontology`):

| Layer | Repository | Version / Role | Source of Truth |
| --- | --- | --- | --- |
| **Platform: Agent OS** | **`MDN-Agents`** (this repo) | **`v0.3.0`** (base `2a4063af`, PRs `#112`–`#114`) — Agent OS Control Plane & Managed Runtime | Sessions, append-only `session_events`, cursor/resume, worker scheduler, multi-harness `RuntimeAdapter` (`codex_cli`, `claude_code`, `codex_app_server`, `pi`), Scoped MCP Governance Bridge, tenant-scoped durable Policy Runtime (`tenant_policy_runtime_state`), 4-eyes Approvals & `ApprovalCommitToken`, Audit Logs, native `/readyz` + in-process Vault token reload/AppRole renewal, AIP Evolve & Palantir-aligned Multi-Mode AI FDE (P0–P2) |
| **Platform: Data & Ontology Engine** | **`MDN-Foundry`** | **`v0.19.0`** (`24f7c254`) — Enterprise Data & Ontology Engine | Authoritative Objects, Links, Interfaces, Shared Properties, Value Types, Bitemporal History, Rust `eigos-kernel` Query Kernel (`kernel/src/`), WASM Function Host (`function-host/src/`), Transactional Actions + Submission Criteria, Scenarios, Machinery, D1 Pipelines / Expectations / Quarantine / Lineage, D2 `CandidateBundle` + synchronous activation gate, D4a `SolutionPackage` / `SolutionOverlay`, Palantir-aligned AI FDE Workbench (P0–P2), and commercial sealed-bundle / Ed25519 license gate |
| **Platform: Fleet Delivery** | **`MDN-Apollo`** | **`v0.10.0`** (`c7f37dc6`) — Fleet Deployment & Release Controller | Signed release verification (`mdn-apollo-release-signature-v1`), Hub/Spoke reconciliation, VM / Kubernetes / launchd rollout adapters, rollback governance, Console v0.8, and offline Ed25519 licensing / per-customer envelope encryption |
| **Independent Business Solutions** | **`Forge`** (`MDNCompany 0.3.0`) + **`operation-forge-ontology`** (`v0.18.0+`), **`monday-foundry-solution`**, etc. | Domain Ontology Packs, Formal Verifiers & Business Solutions | Domain semantic & kinetic models (`of-crm*.ttl`, `of-ontology.palantir.json`), OWL 2 DL reasoning, BFO/FIBO alignment, SHACL verification (R1–R9), `Forge/mdn-foundry` (`ADR-001`) `MDNCompany 0.3.0` + `sync/sync-crm-state.mjs`, and independent business solutions installed as versioned `SolutionPackage` / `SolutionOverlay` artifacts |

> The three generic platform repositories and independent business Solution repositories stay independently versioned and deployable. Integration happens exclusively through versioned wire protocols (MCP Streamable HTTP JSON-RPC 2.0, HTTP/A2A, OIDC/JWT) and immutable package artifacts (`eigos-ontology-package-v1`, `mdn-solution-package-v1`, `mdn-apollo-release-signature-v1`)—never by merging business solutions into platform cores or sharing private database tables.

---

## 1. End-to-End Architecture

```mermaid
flowchart TB
    subgraph Authoring["1. operation-forge-ontology (Domain Pack & Formal Verification)"]
        TTL["OWL 2 (.ttl) + SHACL + BFO/FIBO + Pack"]
        Verify["OWL DL / pySHACL / Parity Checks"]
        Compiler["Package Compiler (planned)\n-> eigos-ontology-package-v1 / mdn-solution-package-v1"]
        TTL --> Verify --> Compiler
    end

    subgraph ControlPlane["2. mdn-agents (Agent OS Control Plane)"]
        Session["Sessions / Events / Workflows / Manager Agents"]
        Harnesses["RuntimeAdapter (Codex / Claude Code / Pi)\n+ Scoped MCP Governance Bridge"]
        Governance["Tenant Policy Runtime (RLS) + 4-Eyes Approvals\n+ ApprovalCommitToken + Audit"]
        McpClient["Direct Streamable HTTP MCP Client\n(Vault Bearer Auth + SSRF/DNS Pinning + Scope Pinning)"]
        Evolve["AIP Evolve Trajectory Replay & Compare Matrix"]
        Session --> Harnesses --> Governance --> McpClient
        Session --> Evolve
    end

    subgraph DataPlane["3. MDN-Foundry (Enterprise Ontology Engine)"]
        Gateway["Gateway: POST /mcp (Streamable HTTP JSON-RPC 2.0)\n+ /ontology/* + /a2a + /health"]
        Runtime["Ontology Runtime + Access/Markings + Rust Query Kernel\n+ WASM Function Host + Actions + Scenarios + Machinery"]
        Pipelines["D1 Pipelines / Lineage / Inbound Listeners"]
        Bundles["D2 CandidateBundle Activation Gate\n(pipeline_diff / agent_eval / static_check / human_signoff)"]
        Trace["Append-only Execution Trace\n(recordTraceCorrelation: externalRunId)"]
        Gateway --> Runtime
        Gateway --> Pipelines
        Gateway --> Bundles
        Gateway --> Trace
    end

    Compiler -. "Versioned SolutionPackage\n+ Customer SolutionOverlay" .-> Gateway
    McpClient -- "Streamable HTTP MCP\nBearer JWT (Vault)\nX-MDN Agents-Tenant/Session/ToolCall-Id" --> Gateway
    Evolve -- "Phase 8B: ontology_record_bundle_evaluation\n(evaluatorKind: agent_eval)" --> Bundles
    Governance -- "Phase 8B: ontology_record_trace_correlation\n(externalRunId = mdn-agents:workflow_run:<id>)" --> Trace
```

---

## 2. Ownership Rules (Preventing Split-Brain)

**Add each feature to the repository that owns the concept.** Other repositories call the owner and may record its answer for audit. They do not make or store a second decision.

| Concept | Owner | How the repositories work together |
| --- | --- | --- |
| Business objects, links, history, row and property access | MDN-Foundry | Agents queries Foundry for authoritative data and keeps the classification on labelled MCP results. |
| Data classification and model clearance | MDN-Foundry | Session checks default to `off` (`oag_policy.model_clearance`). Agents logs violations in `audit` mode and enforces clearance in `strict` mode. [Agent Evals](model-clearance.md#agent-evals) always checks live replay models and judges before sending them identified Foundry data. |
| Business processes, including Machinery, saved workflows, Scenarios and Actions | MDN-Foundry | Agents can invoke a workflow or call an Action through MCP. |
| Business approval, including Scenario review, branch review and bundle sign-off | MDN-Foundry | Foundry checks the required approvals when applying the change. A client registered for delegation cannot approve, reject, publish or sign off, even when acting as the service. |
| Permission for a session to call a tool with specific arguments | MDN-Agents | Agents checks policy and collects any required human approval. If Foundry also requires business approval, both approvals are necessary. |
| Agent sessions, runtimes, tools, provider selection and budget | MDN-Agents | Foundry uses its own provider slots and model grants for the model steps it runs. |
| Agent evaluation cases, graders, scores and Evolve | MDN-Agents | Foundry runs workflow trials against objects in isolated Scenarios and returns receipts for Agents to score. |
| Platform releases, installed versions, rollout and recall | MDN-Apollo | Agents can publish signed releases to Apollo. Foundry publishes verified release packs with SHA-256 digests. |
| Audit | Each repository for its own decisions | Use session, tool call and request IDs where available. Agents can link a workflow run to a Foundry request, task or Scenario through trace correlation. |

For example, under a `commit_write` TaskGrant, Agents checks the `ApprovalCommitToken` before sending `apply_ontology_action` or `complete_with_action` with the caller's `requestId`. The token covers only that tool call, including its arguments, endpoint and scope pins. Foundry enforces permissions and `submissionCriteria` in the write transaction. Agents does not yet send `X-Foundry-On-Behalf-Of` for a person.

Keep these existing overlaps in place without adding new uses.

- **Foundry** runs its existing model steps through `AgentDriver` and `Tasks`.
- **Foundry** maintains its saved Scenario evaluation suites.
- **Agents** stores synchronized objects for semantic context. These copies lack Foundry classification labels. Agents [removed its built-in ontology engine](../db/migrations/0084_drop_legacy_ontology_engine.sql) and stores no authoritative business data.

**Domain Semantics Authoring & Formal Proof (`operation-forge-ontology`)**

- Operation Forge Ontology owns formal domain semantics (OWL 2 DL, BFO/FIBO alignment, SHACL rules) that Foundry-style engines do not natively reason over.
- For enterprise multi-tenant runtime deployment, Operation Forge Ontology compiles its domain pack into `eigos-ontology-package-v1` / `mdn-solution-package-v1` artifacts deployed onto MDN Foundry, rather than running a parallel flat-file `data/state.ttl` production database. (Local CLI / stdio `of_mcp.py` remains valid for personal/offline single-user mode.)

---

## 3. Code-Verified Integration Contract & Gap Ledger

| Seam | Current Status | Concrete Code Contract |
| --- | --- | --- |
| **1. MDN Agents → MDN Foundry MCP Transport** | **Implemented (Phase 8 / Issue #65)** | MDN Agents `McpServerRecord` supports `transport = "streamable_http"` speaking MCP JSON-RPC 2.0 (`initialize`, `notifications/initialized`, paginated `tools/list`, `tools/call`, session `DELETE` teardown, JSON + SSE responses) directly to MDN Foundry `POST /mcp` (`apps/gateway/host.ts`), with catalog-authorized Vault Bearer auth (`auth_secret_ref` verified against tenant/team-scoped `secret_records`), no-proxy zero-redirect SSRF + DNS-pinning defense (blocking cloud IMDS, CGNAT, IPv6 transition/embedded prefixes, query strings, and unallowlisted loopback/ULA), `health_url` exact-origin binding, `discovery_mode: "read_only"` (`annotations.readOnlyHint == true`), and fail-closed `pinned_ontology` / `pinned_organization_id` scoping (`pinned_ontology` permits only `MDN_FOUNDRY_ONTOLOGY_ARG_TOOLS` + `ontology_*` services and rejects non-parameterized tools such as `execute_ontology`; `pinned_organization_id` permits only `ontology_*` service tools because built-in object tools derive organization access from the JWT Principal). |
| **2. Identity & Multi-Tenant Mapping** | **Compatible (OIDC/JWT + Secret Catalog + Scope Pinning)** | MDN Agents scopes MCP servers per `(tenant_id, team_id)` and enforces tenant/team-scoped `secret_records` ownership before reading any Vault `auth_secret_ref`. MDN Foundry verifies Bearer JWT (`iss`, `aud`, `sub`, `tenant_id`, `scope` -> `owner = digest([issuer, tenant, sub])`) and scopes org services via `_organization` (`^[a-z0-9][a-z0-9_-]{0,63}$`). Both systems share an OIDC issuer or team-scoped Vault `auth_secret_ref` service token plus optional `pinned_ontology` / `pinned_organization_id`. |
| **3. Cross-System Execution Trace & Evolve → D2 Bundle Gate** | **Implemented (Phase 8B / Issue #67)** | MDN Agents exposes `POST /api/workflow-runs/{id}/foundry-trace-correlation` (calling MDN Foundry's `ontology_record_trace_correlation` with server-derived `externalRunId = "mdn-agents:workflow_run:<id>"` and durable session event + audit logging) and `POST /api/eval/evolve-proposals/{id}/foundry-bundle-evaluation` (calling `ontology_record_bundle_evaluation` with `evaluatorKind: "agent_eval"`, deterministic `evalSuiteDigest`, server-reverified `passed` requiring `candidate.status == "completed"` + 5 structured checks derived strictly from persisted baseline/candidate `EvalRun` records, and extracting `evaluation.id` / `bundleState` from MDN Foundry's wrapped response). Both enforce team alignment, explicit MCP server `tool_allowlist`, Vault secret catalog auth, fail-closed scope pinning, and exact Bearer redaction on both error and success payloads. |
| **4. Live External Ontology → MDN Agents Context Packets** | **Implemented (Phase 8B / Issue #67)** | MDN Agents exposes `POST /api/semantic-sources/{id}/sync-foundry` for active `mcp_source` semantic sources, reusing a single `StreamableHttpMcpSession` with shared deadline across bounded paginated MDN Foundry `query_ontology` calls (`max_pages`, `max_objects`, `filter`/`properties` byte caps, cursor-cycle/size checks, strict `ObjectData` validation), atomically upserting `source_attested` / `current` `SemanticObject` rows in a single Postgres transaction (with Unicode `lower(object_key)` dedup, cross-source `409 Conflict` guards, per-key `semantic_scopes` anti-spoofing, and optional `mark_missing_stale`), and surfacing synced objects into `ContextPacket.retrieved_objects` while enforcing team/project/session visibility across `ContextPacket`, `semantic_object.fetch`, scoped search, and the semantic context gate. |
| **5. `operation-forge-ontology` → MDN Foundry Bridge & Live 3-Repo Drill** | **Operational (`Forge/mdn-foundry` ADR-001) + Verified Live (`Issue #69`, `local_live_three_repo_e2e`, `customer_grade: false`)** | `Forge/mdn-foundry` (`MDNCompany 0.3.0` + `sync/sync-crm-state.mjs`) ingests `operation-forge-ontology` Turtle snapshots (`data/state.ttl`) into `MDN-Foundry` `v0.10.0+` via Backing DataSources (`CrmOrganizationSource`/`CrmPersonSource` with `submit_index` + `edit_policy: user_wins`), `LinkCrmRelationships`, and controlled `Opportunity` Machinery Actions. `scripts/verify-three-repo-foundry-live-e2e.sh` executes the full live multi-process drill using synthetic fixtures (`local_live_three_repo_e2e`, `customer_grade: false`). |
| **6. Canonical RIDs, Persistent Dependency Registry & Unified Impact-Driven Evolve Routing** | **Implemented (Phase 9 + `v0.2.1` PR `#110` `5376d3bc`) + Verified Live (`Issue #84`, `local_live_three_repo_e2e`, `customer_grade: false`)** | Shared canonical RID format `rid.mdn.<foundry\|agents>.main.<type>.<locator>` (`packages/core/rid.ts` in MDN Foundry, `rid.rs` in MDN Agents). Persists tenant-scoped `foundry_ontology_dependencies` (`0089`, forced RLS) via `GET/POST /api/foundry/dependencies` and `DELETE /api/foundry/dependencies/{id}`. Shared `resolve_foundry_dependency_impact` (`foundry_impact.rs`) resolves direct (`workflow_definition` / `eval_dataset`) + transitive (`eval_gate_refs`, captured workflow trajectories) impacted workflows & datasets via `POST /api/foundry/impact-analysis`, and now drives `plan_foundry_impact_evolve` (`POST /api/eval/foundry-impact-plan`, `POST /api/eval/foundry-impact-evolve`, and `POST /api/fde/proposals`) as the primary blast-radius graph, keeping heuristic scope/tool/eval-case matching as a deduplicated additive fallback tagged via `match_sources` (`foundry_ontology_dependencies` / `heuristic`) and `matched_reasons` while preserving team alignment and Admin RBAC / resource scope enforcement. |
| **7. Unified Cross-Repo CandidateBundle, Palantir-Aligned Multi-Mode AI FDE (P0–P2) & Operational Readiness** | **Implemented (Phase 10 + `v0.2.1` PR `#110` + `v0.3.0` PRs `#112`–`#114`); Verified Live (`local_live_three_repo_e2e`, `customer_grade: false`)** | MDN Foundry `v0.19.0` provides governed `ComputeRegistry`, `CandidateBundle` `externalArtifacts` + `diff_candidate_bundles`, Rust `eigos-kernel`, commercial sealed-bundle / Ed25519 license gate, and Palantir-aligned AI FDE Workbench (P0–P2: multi-mode drawer, structured diff review, anti-TOCTOU four-eyes governed apply, Functions Editing sandbox loop, and Workshop Builder live preview). MDN Agents `v0.3.0` exposes `POST /api/eval/foundry-unified-bundle`, `GET /api/fde/modes` (6 canonical FDE modes + `foundry_fde` profile + active `functions_editing` and `workshop_builder` mode contracts with fail-closed `wasm_function` / `workshop_view` validation), and persisted proposal-only AI FDE orchestration (`GET/POST /api/fde/proposals`, `GET /api/fde/proposals/{id}`, `/approve`, `/reject`, `/continue`, `/cancel`, plus constant-time anti-TOCTOU `POST /api/fde/proposals/{id}/apply-receipt` backed by migrations `0093_fde_modes_and_proposal_artifacts.sql` and `0094_fde_proposal_apply_receipts.sql` with server-side canonical SHA-256 `artifact_digest` and four-eyes audit chain — always leaving active Foundry ontology releases unchanged until governed apply). `web-ui/src/views/workflows.rs` renders `PersistedFdeProposalsPanel` with XSS-safe mode pills, structured diff viewer, artifact cards, applied receipt chips, status filters, `matched_targets`, chronological `audit_history`, and explicit four-eyes approval guards (`viewer_subject_id`, `viewer_can_approve`, `viewer_approval_block_reason`). Operational readiness includes native unauthenticated `GET /readyz` (Postgres `SELECT 1` + `schema_migrations` + Vault `/v1/sys/health` & `/v1/auth/token/lookup-self`, wired into `deploy/k8s/api.yaml` `readinessProbe`) and in-process Vault token reload / AppRole renewal on `403`/`401` (`crates/mdn-agents-api/src/secrets.rs`). |
| **8. Customer-Grade Enterprise Drills** | **Open Enterprise Track** | Customer-grade production OIDC, HSM/KMS, SIEM, and multi-tenant target-environment drills remain open and are tracked separately from `local_live_three_repo_e2e` (`customer_grade: false`). |

### Reading existing Foundry event streams

`POST /api/foundry/bridge/ingest` reads one `foundry_event_page.v1` per call. Supply `mcp_server_id`, `session_id`, `stream_kind`, and the UUID of an existing source as `stream_key`. The page limit defaults to 50 and is bounded to 1–100. The server allowlist must include the corresponding read tool. The standard MCP transport applies the configured ontology and organization pins.

| Stream kind | Source UUID | MCP read tool |
| --- | --- | --- |
| `subscribe_changes` | Subscription | `ontology_list_change_subscriptions` |
| `watch_machinery_process` | Watch subscription | `ontology_list_change_subscriptions` |
| `inbound_listeners` | Listener | `ontology_inbound_listener_deliveries` |

The default Foundry `agent-core` catalog does not expose both reads. To use a single server for all three streams, select the `/mcp/admin` catalog, discover in `read_only` mode, then allowlist only the two tools above. Keep the caller's ontology, task, ownership and listener grants scoped to its sources. The catalog itself grants no access.

For `allowed_object_types`, a change wake matches if any changed type or geofence transition object matches. A watch uses its validated `payload.object.type`. Receipts carry no object type. Native v1 pages carry no field snapshots. The API returns HTTP 400 before polling if the policy requires changed fields, state transitions, or an object type on a receipt. Events with no priority use normal priority (50). A replay counts as a duplicate and does not refresh the entity's last dispatch time, digest or cooldown.

Wake identifiers and summaries preserve their full Unicode values. Length limits use UTF-16 code units to match Foundry. No value is truncated during ingestion.

Omit `tool_name` and `stream_params`. The bridge rejects alternate tools and custom arguments. For a first read, omit `initial_cursor` to start at the beginning or provide an exclusive `v1:<stream_kind>:<stream_key>:<position>` cursor from the same source. A persisted cursor takes precedence. Legacy opaque cursors require reconciliation with the source before resuming. A degraded page holds the cursor. A malformed page fails before any events are appended.

Subscription and watch reads enforce the same wake ingress policy as push, including `MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS`, in addition to bridge permissions. Both paths use the same session-scoped wake ID and acceptance audit. The bridge cannot target a bound read-only wake session.

### Canonical JSON contract (`mdn-jcs-v1`)

Every digest or signature that another repository recomputes is taken over RFC 8785 (JCS) canonical JSON: object keys sorted by UTF-16 code units, numbers formatted like ECMAScript `Number::toString`, and strings escaped like `JSON.stringify`. This covers AI FDE proposal `artifact_digest`, release envelopes, license payloads and fleet reports.

`contracts/canonical-json/mdn-jcs-v1.json` holds the conformance vectors. The file is byte-identical in all three repositories, and each implementation is tested against every vector:

| Repository | Implementations |
| --- | --- |
| MDN Agents | `crates/mdn-agents-api/src/canonical_json.rs` (`jcs_string`), `scripts/pack-apollo-release.mjs` (`canonicalJson`) |
| MDN Foundry | `packages/core/canonical-json.ts` (`jcsCanonicalJson`), used by the AI FDE artifact digest, the workbench drawer and the license gate |
| MDN Apollo | `fleet-report.mjs` (`canonicalJson`), `adapters/agents-descriptor.mjs` (`canonicalJsonString`), `spoke-rs/src/crypto.rs` (`canonical_json`) |

Change the contract only by adding a new version, with new vectors, in all three repositories. Internal identities that are recomputed against persisted values keep their own versioned serialization and are outside this contract: MDN Agents `compute_agent_version_digest` (`mdn-agents-evolve-candidate-v1`) and MDN Foundry `packages/core/identity.ts` `canonical()`.

---

## 4. Configuring MDN Foundry as a MDN Agents `streamable_http` MCP Server

1. Register an active tenant- or team-scoped `SecretRecord` (via `POST /api/vault/secrets`) for `mcp/mdn-foundry` key `bearer_token` so `auth_secret_ref` is catalog-authorized for the team.
2. Register a team-scoped MCP server via `POST /api/teams/{team_id}/mcp-servers` (note: use `pinned_ontology` for built-in object tools + `ontology_*` services, and use a dedicated `ontology_*` server with `pinned_organization_id` when wire-level `_organization` pinning is required; for local loopback endpoints, explicitly list the host in `MDN_AGENTS_MCP_ALLOWED_HOSTS`):

```json
{
  "name": "mdn-foundry-crm",
  "transport": "streamable_http",
  "config": {
    "endpoint": "https://foundry.internal/mcp",
    "health_url": "https://foundry.internal/health",
    "auth_secret_ref": "vault:mcp/mdn-foundry#bearer_token",
    "timeout_seconds": 15,
    "discovery_mode": "read_only",
    "pinned_ontology": "OperationForge"
  },
  "tool_allowlist": []
}
```

PATCH, discovery, rollout requests, apply and rollback return HTTP 409 (`mcp_server_changed`) if the write detects a changed server.
Read the server again with `GET /api/teams/{team_id}/mcp-servers`, check the new values and repeat the change if still appropriate.
Scheduled runs read each server at its turn. If a server cannot be read or stored at its turn, only that server fails.
A change detected after controller approval or at the write skips that server with the same code.

A new health result alone does not block a change.
Without a replacement configuration, the store keeps the latest result or reset.
A replacement inherits a concurrent result only if transport, status, checked settings and whether the allowlist is empty all stay the same.
Checked settings exclude rollout metadata and the four probe result fields.
Switching to `streamable_http` supplies a normalized configuration after the team secret checks.
An explicit `health_check` in a PATCH replaces that section.

A pending rollout with `config` replaces the whole configuration on apply, including later edits, and rollback restores the snapshot taken at request time.
A controller may have acted before a conflict. A retry can send the same rollout ID again.

Recommended activation workflow:
1. Run `POST /api/teams/{team_id}/mcp-servers/{server_id}/discover` with `"discovery_mode": "read_only"` to verify MCP reachability under the fail-closed default (note: on MDN Foundry `v0.10.0` operator `/mcp`, only `execute_ontology` carries `readOnlyHint: true`, whereas `query_ontology` and `ontology_*` services omit `readOnlyHint`; verify full catalog visibility with `"discovery_mode": "all"` only during controlled onboarding, then tighten back to `"discovery_mode": "read_only"` with an explicit minimal `tool_allowlist`).
2. Run `GET /api/teams/{team_id}/mcp-servers/{server_id}/health` to verify same-origin endpoint reachability and catalog-authorized Vault secret resolvability (secret values are never exposed).
3. Explicitly allowlist ONLY the required read/write/governance tools (e.g. `query_ontology`, `apply_ontology_action`, `ontology_record_trace_correlation`, `ontology_record_bundle_evaluation`) via `PATCH` or governed MCP rollout (`POST /api/teams/{team_id}/mcp-servers/{server_id}/rollouts`) and keep write `mcp.call` operations behind a `commit_write` `TaskGrant` + tenant `PolicyRevision` requiring approval + MDN Agents 4-eyes `ApprovalCommitToken`.
4. Wire Phase 8B bridges on demand:
   - Correlate a MDN Agents `WorkflowRun` to an MDN Foundry task/scenario/action via `POST /api/workflow-runs/{id}/foundry-trace-correlation`.
   - Publish a server-verified AIP Evolve proposal attestation (`evaluatorKind: "agent_eval"`) into MDN Foundry's D2 CandidateBundle gate via `POST /api/eval/evolve-proposals/{id}/foundry-bundle-evaluation`.
   - Project live MDN Foundry `query_ontology` objects into a `SemanticSource` (`source_type: "mcp_source"`) for `ContextPacket` retrieval via `POST /api/semantic-sources/{id}/sync-foundry`.
   - Register Ontology resource dependencies (`POST /api/foundry/dependencies`) and run cross-repo impact analysis + required EvalDataset triggering via `POST /api/foundry/impact-analysis` (calling `ontology_analyze_change_impact`).

## 5. Reproducible Live Multi-Process Verification

Run `./scripts/verify-three-repo-foundry-live-e2e.sh` (fails closed unless `Forge/mdn-foundry` is present; explicitly set `FORCE_STANDALONE=1` to run the 2-repo standalone `OperationForge` fallback classified as `local_live_two_repo_standalone_e2e`; `STATIC_ONLY=1` checks script/doc wiring only). The live harness starts disposable loopback Docker `postgres:17` and `hashicorp/vault:1.17` (dev mode) containers plus real `MDN-Foundry`, `mdn-agents-api`, and loopback `live-replay-mock-server.mjs` processes using synthetic fixtures only. It verifies discovery, semantic sync, governed `commit_write` + 4-eyes `ApprovalCommitToken`, execution trace correlation, D2 bundle gate attestation, isolated `execution_mode: "live_replay"` A/B compare with Vault `api_key_ref` + HTTP `EvalJudge` + pre-judge `[REDACTED_PROVIDER_KEY]` secret redaction + zero-side-effect dry-run checks, Phase 9 persistent `foundry_ontology_dependencies` CRUD + `/api/foundry/impact-analysis` (direct & transitive match) + `/api/eval/foundry-impact-plan` / `foundry-impact-evolve`, and Phase 10 `/api/eval/foundry-unified-bundle` + proposal-only `/api/fde/proposals` (confirming `approval_required: true`, HTTP `409` draft-policy refusal, distinct chained `baseBundleDigest` staging, unchanged active Foundry `ontologyRelease` on `/health`, and clean process-log secret scans), and emits an evidence summary classified as `local_live_three_repo_e2e` (or `local_live_two_repo_standalone_e2e` in standalone mode) with `customer_grade: false`.
