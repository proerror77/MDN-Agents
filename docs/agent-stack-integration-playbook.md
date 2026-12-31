# Agent Stack Cross-Repo Integration & Merge-Order Playbook

- **Baseline audited**: Originally authored against `MDN-Agents` `origin/main` at `530540d7` (`0098_evolve_compute_ml_loop.sql`); migration ledger below reconciled to `origin/main` through `0104_aip_evolve_fleet.sql` plus PR `#137` (`0105_runtime_turns_projection.sql`).
- **Scope**: Landing all 6 open `MDN-Agents` PRs (`#124`, `#126`, `#127`, `#129`, `#130`, `#131`), target `MDN-Foundry` PRs (`#85`, `#117`), and the parallel Agent Stack / AIP Eval / AIP Evolve swarm branches across `MDN-Agents`, `MDN-Foundry`, and `Forge` (`mdn-foundry/`) without migration collisions, RLS gaps, or cross-repo contract regressions.
- **Delivery authority rule**: This playbook governs branch integration order and verification checklists. Report `Code`, `CI`, `Review`, `Merge`, `Publish`, `Deploy`, `Runtime`, and `Readback` separately. Do **not** push, merge, publish releases, or execute live company Foundry production cutovers without explicit owner authorization and exact-head approval.

---

## 1. Open PR Triage Matrix (Verified Read-Only via GitHub API)

### 1.1 `proerror77/MDN-Agents` Open PRs

| PR | State | Branch -> Base | Head SHA | Claimed Migrations | CI Status | Blockers / Findings | Disposition |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `#126` | READY | `feat/125-wave1-budgets-and-loop-brakes` -> `main` | `23aa5dd4` | `0099_execution_jobs_retry_backoff.sql` | 5/5 SUCCESS | 0 unresolved threads (`reviewDecision` empty; needs human approval). Base for `#127` & `#131`. | **Wave 1 — merge first** |
| `#129` | DRAFT | `proerror77/128-distributed-query-budget-contract` -> `main` | `a4501bae` | *(none)* | 5/5 SUCCESS | Draft only; needs ready-for-review + review/approval. | **Wave 1 — independent, merge any time** |
| `#131` | DRAFT | `feat/wave1-a2-unified-budget-ledger` -> `feat/125-wave1-budgets-and-loop-brakes` | `85b50acb` | `0100_unified_budget_ledger.sql` | 5/5 SUCCESS | Draft; Fix Round 2 applied. **Collides on `0100` with `#130` (and `#124`)**. Pairs with Foundry `#117`. | **Wave 2 — keep `0100`**, retarget to `main` after `#126` |
| `#127` | READY | `proerror77/42-handoff-result-port` -> `feat/125-wave1-budgets-and-loop-brakes` | `1cc5e20d` | `0105_agent_handoff_completion.sql`, `0106_agent_handoff_assignment_request_digest.sql` | 5/5 SUCCESS | 0 unresolved threads; needs human approval. Required prerequisite for Evolve specialist handoff result delivery (`#42`). | **Wave 2 — merge after `#126`** |
| `#130` | READY | `proerror77/agents-session-origin-handoff-integration` -> `proerror77/42-handoff-result-port` | `34447b4a` | `0100_session_origin.sql` | 5/5 SUCCESS | **1) Collides with `#131` on `0100`** (must renumber to `0101_session_origin.sql`). **2) 1 unresolved P2 Codex finding** at `db/migrations/0100_session_origin.sql:37` (require creation evidence before backfilling handoff origin). **Supersedes `#124`**. | **Wave 3 — fix P2 + renumber `0100 -> 0101`**, retarget to `main` after `#127` & `#131` |
| `#124` | DRAFT | `proerror77/121-agent-manager-session-foundation` -> `main` | `036ce966` | `0100_session_origin.sql` | 5/5 SUCCESS | **Superseded by `#130`** (which combines `#124` session origin foundation with `#127` atomic handoffs). | **Close as superseded** once `#130` lands |

### 1.2 `proerror77/MDN-Foundry` Target Open PRs

| PR | State | Branch -> Base | Head SHA | Migrations | CI Status | Blockers / Findings | Disposition |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `#85` | READY | `feat/wave1-follow-links-errors-mcp-profiles` -> `main` | `e415a16c` | *(none)* | 5/5 SUCCESS | Codex clean on `819b4805` (hit Codex review limit afterward); needs human approval. Base for `#117` (and `#91`, `#92`). | **Wave 1 — merge before `#117`** |
| `#117` | DRAFT | `feat/wave1-f2-resilience-model-egress` -> `feat/wave1-follow-links-errors-mcp-profiles` | `b55a0f8c` | *(none)* | `IN_PROGRESS` (UNSTABLE) | Stacked on Foundry `#85`; calls MDN-Agents Wave 1 A2 budget ledger (`#131`). Wait for CI green + mark ready + approve. | **Wave 3 — merge after Foundry `#85` + Agents `#131`** |

---

## 2. Migration Number Allocation Ledger (`MDN-Agents`)

`db_bootstrap.rs` executes `db/migrations/*.sql` in strict lexicographical filename order and verifies content-addressed SHA-256 checksums in `schema_migrations`. Numbering gaps are supported (already proven in CI by `#127` advancing `0099 -> 0105`). Every tenant-scoped table **must** enable and force RLS (`ENABLE ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY` + `mandoforge_current_tenant_id()`) and be listed in `tenant_isolation_tracked_tables()` and `migration_tests.rs`.

| Number | Migration File | Owner / PR / Branch | Status |
| --- | --- | --- | --- |
| `<= 0098` | `0001_core.sql` .. `0098_evolve_compute_ml_loop.sql` | `origin/main` (`530540d7`) | Merged |
| `0099` | `0099_execution_jobs_retry_backoff.sql` | Agents PR `#126` | Merged to `main` |
| `0100` | `0100_unified_budget_ledger.sql` | Agents PR `#142` (continuation of `#131`) | Merged to `main` |
| `0101` | `0101_agent_handoff_completion_and_assignment_digest.sql` | Agents PR `#143` (continuation of `#127`) | Merged to `main` |
| `0102` | `0102_session_origin.sql` | Agents PR `#130` (supersedes `#124`) | Merged to `main` |
| `0103` | `0103_aip_eval_platform.sql` | Agents PR `#140` (`feat/aip-eval-platform`) | Merged to `main` |
| `0104` | `0104_aip_evolve_fleet.sql` | Agents PR `#141` (`feat/aip-evolve-fleet`) | Merged to `main` |
| `0105` | `0105_runtime_turns_projection.sql` | Agents PR `#137` (`feat/agent-stack-core-gaps`) | Ready for merge |

> **Reconciled numbering note**: During integration, migrations `0099`–`0105` were consolidated into a contiguous, collision-free sequence on `main` (eliminating the earlier `0100` collision and `0105–0109` draft placeholders).

---

## 3. Shared Cross-Repo Contract Invariants

Before merging any swarm branch, confirm byte-level / schema-level parity across repositories:

1. **Canonical JSON Digest (`mdn-jcs-v1`)**: `contracts/canonical-json/mdn-jcs-v1.json` (RFC 8785 JCS) stays identical across `MDN-Agents`, `MDN-Foundry`, and `MDN-Apollo`. Used for FDE `artifact_digest` (including `workflow_revision`) and Foundry `trial_workflow_step` receipt digests.
2. **FDE Modes & Evolve Provenance (`mdn-fde-modes-v1`)**: `contracts/fde-modes/mdn-fde-modes-v1.json` defines:
   - 8 canonical FDE mode IDs: `data_integration`, `ontology_editing`, `governance_triage`, `exploration`, `functions_editing`, `workshop_builder`, `ontology_assistant`, `evolve`.
   - 6 canonical artifact kinds: `pipeline_draft`, `ontology_branch`, `wasm_function`, `workshop_view`, `read_only_analysis`, `workflow_revision`.
   - Strict 6-key `snake_case` `evolve_provenance` (`candidate_digest`, `proposal_id`, `eval_run_id`, `holdout_eval_run_id`, `agent_version_id`, `delivery_mode`, `deny_unknown_fields: true`).
3. **Foundry <-> Agents Eval/Evolve Wire Contract**:
   - Foundry MCP tools: `ontology_check_model_clearance`, `ontology_list_cleared_models`, `ontology_trial_workflow_step`, `ontology_get_trial_workflow_receipt`, `ontology_list_trial_workflow_receipts`, `ontology_inspect_workflow_revisions`, `ontology_create_workflow_candidate_revision`.
   - Publishing candidate revisions remains `httpOnly: true` (`publish_workflow_candidate`) behind human four-eyes approval (`approver != requester`) and actor `manage_definition` apply (`stale_base` fails closed with HTTP 409).
4. **UI-to-API Route Truth Parity**: `node scripts/verify-ui-api-truth-gate.mjs` must pass after merging `@eval-backend`, `@evolve-fleet`, `@core-gaps`, and `@agent-stack-ui` together (and `web/` compiled Trunk output must never be committed unless required by a dedicated release step).

---

## 4. Exact Merge Order & Execution Checklist

### Wave 1 — Foundation PRs (No Upstream PR Dependencies)

1. **`MDN-Agents` PR `#126`** (`feat/125-wave1-budgets-and-loop-brakes`, migration `0099`)
   - Verify exact-head review approval on `23aa5dd4` and CI 5/5 green.
   - Merge to `MDN-Agents` `main`.
2. **`MDN-Agents` PR `#129`** (`proerror77/128-distributed-query-budget-contract`, 0 migrations)
   - Mark ready for review, record exact-head approval, merge to `MDN-Agents` `main`.
3. **`MDN-Foundry` PR `#85`** (`feat/wave1-follow-links-errors-mcp-profiles`, 0 migrations)
   - Record exact-head review approval on `e415a16c`, merge to `MDN-Foundry` `main`.

### Wave 2 — Authoritative Budget Ledger & Handoff Result Delivery

4. **`MDN-Agents` PR `#131`** (`feat/wave1-a2-unified-budget-ledger`, migration `0100`)
   - Retarget base from `feat/125-wave1-budgets-and-loop-brakes` -> `main`, rebase cleanly onto updated `main`.
   - Mark ready for review, re-run CI (including Postgres 17 tests), record exact-head approval, merge to `main`.
5. **`MDN-Agents` PR `#143` (continuation of `#127`)** (`proerror77/42-handoff-result-port`, consolidated migration `0101_agent_handoff_completion_and_assignment_digest.sql`)
   - Rebased onto `main`, verified with full CI + exact-head approval, merged to `main`.

### Wave 3 — Cross-Repo Budget Gate & Session Origin (Collision Resolution)

6. **`MDN-Foundry` PR `#117`** (`feat/wave1-f2-resilience-model-egress`)
   - Retarget base -> `MDN-Foundry` `main` (after `#85`), ensure CI passes cleanly, align with landed Agents `#131`, mark ready, approve, merge.
7. **`MDN-Agents` PR `#130`** (`proerror77/agents-session-origin-handoff-integration`)
   - **Pre-merge required fixes**:
     1. Resolve the P2 Codex review finding on `db/migrations/0100_session_origin.sql:37` (require creation evidence before backfilling handoff origin).
     2. Rename `db/migrations/0100_session_origin.sql` -> `db/migrations/0101_session_origin.sql` and update `migration_tests.rs` references so `0100` belongs exclusively to `#131`.
     3. Retarget base -> `main` and rebase on top of `#127` + `#131`.
   - Re-review new head SHA, verify CI 5/5 green, merge to `main`.
   - **Close `MDN-Agents` PR `#124`** with note: superseded by merged `#130`.

### Wave 4 — Foundry & Forge AIP Eval / AIP Evolve Phase 1–4 Prerequisites

8. **`MDN-Foundry` Swarm Branch `feat/aip-eval-evolve-foundry-stack`** (`@foundry-eval-trial`)
   - Rebase onto `MDN-Foundry` `main` (post-`#85`, `#117`).
   - Verify `npm test`, `trial_workflow_step`, `check_model_clearance`, `workflow_revision` apply (`stale_base` fail-closed), and Workbench `aip-evolve.js` tests.
   - Open draft PR -> review exact head -> merge to `MDN-Foundry` `main`.
9. **`Forge` Swarm Branch `feat/evolve-phase1-migration`** (`@forge-evolve-migrate`)
   - Rebase onto `Forge` `origin/main`.
   - Verify `mdn-foundry` unit/integration tests (`runConfigured`, fail-closed unsupported model, per-turn egress callback, non-destructive `ensurePublishedWorkflow`, `--dry-run` migration parity).
   - Open draft PR -> review exact head -> merge to `Forge` `main`. *(Do NOT run `--apply` against live company Foundry without explicit owner cutover authorization.)*

### Wave 5 — `MDN-Agents` Agent Stack Swarm Branches (Strict Additive Order)

10. **`feat/aip-eval-platform`** (PR `#140`, migration `0103_aip_eval_platform.sql`)
    - Merged to `main` after `0102_session_origin.sql` with forced RLS and full Rust + Postgres 17 checks.
11. **`feat/aip-evolve-fleet`** (PR `#141`, migration `0104_aip_evolve_fleet.sql`)
    - Merged to `main` after `0103_aip_eval_platform.sql` with `packs/aip-evolve/` skill materialization, four-eyes workflow revision governance, and forced RLS.
12. **`feat/agent-stack-core-gaps`** (PR `#137`, migration `0105_runtime_turns_projection.sql`)
    - Rebase/merge onto `MDN-Agents` `main` (post-`0104`).
    - Brings in `contracts/fde-modes/mdn-fde-modes-v1.json` (verified 1:1 with all 8 FDE modes and 6 artifact kinds including `evolve` / `workflow_revision`), Issue `#39` `ontology_read_guard.rs`, `0105_runtime_turns_projection.sql` + `GET /api/sessions/{id}/runtime-turns`, and Issue `#41` `grok_cli`.
    - Run full Rust fmt/clippy/test + Postgres 17 `NOBYPASSRLS` migration/RLS tests -> approve exact head -> merge.
13. **`feat/agent-stack-web-ui`** (`@agent-stack-ui`, `web-ui/` only)
    - Rebase onto updated `MDN-Agents` `main` (which now exposes ALL Eval, Evolve Fleet, Session Origin `#130`, and `runtime-turns` routes!).
    - **Critical gate**: run `node scripts/verify-ui-api-truth-gate.mjs` to prove 100% of `/api/...` routes called in `web-ui/src/` exist literally in backend routers!
    - Run `cargo test --manifest-path web-ui/Cargo.toml`, `cargo check --manifest-path web-ui/Cargo.toml`, `(cd web-ui && env -u NO_COLOR trunk build --release)` (restore dirty `web/` before commit unless release build explicitly requested) -> approve exact head -> merge.
14. **`feat/agent-sdk-and-alignment`** (`@agent-sdk`, `sdk/typescript/`, `sdk/python/`, `docs/palantir-agent-stack-alignment.md`)
    - Rebase onto updated `MDN-Agents` `main`.
    - Verify TypeScript `tsc --noEmit` + `node --test` AND Python `unittest`/`pytest` against final merged route contracts -> approve exact head -> merge.

---

## 5. Mandatory Verification Commands per Merge Gate

### `MDN-Agents` (Every Wave 1–5 PR Head)

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test -p mdn-agents-api --lib
cargo test -p mdn-agents-api core_gaps
cargo test -p mdn-agents-api migration_tests
# With live PostgreSQL 17 (DATABASE_URL / TEST_DATABASE_URL):
cargo test -p mdn-agents-api -- --ignored postgres_runtime_turns_projection_and_rls_isolation
cargo test -p mdn-agents-api -- --ignored tenant_rls
# After UI merge (Wave 5 step 13):
node scripts/verify-ui-api-truth-gate.mjs
# Pack validation (Wave 5 step 12):
./scripts/verify-workflow-pack-manifest.sh
# Cross-repo live gate (CI zero-skip):
node scripts/verify-three-repo-live-gate.mjs
```

CI runs ten scenarios twice with the same Agents binaries. The
`three-repo-live-gate-report` artifact checks the released Foundry and Apollo
revisions in `release/three-repo-manifest.json`, the oldest that Agents
supports. The `three-repo-candidate-gate-report` artifact checks the candidate:

| Run | Foundry and Apollo |
| --- | --- |
| Pull request, push | The pins in `.github/workflows/three-repo-live-gate.yml` |
| Daily | `main` of both repositories |
| Manual | The commits in the inputs, or the pins |

Before a cutover, test the exact commits that will run together:

```bash
gh workflow run three-repo-live-gate.yml --ref <branch or tag of the Agents build> \
  -f foundry_sha=<commit of the Foundry build> -f apollo_sha=<commit of the Apollo build>
```

The summary of the run and the report name the three commits.
Both runs use the candidate Foundry for native event pages. The runs have
separate disposable databases, workspaces and Vault paths. The temporary
candidate manifest contains contracts, entrypoints and source revisions
only. Neither report establishes a production rollout.

For a local comparison, build the Agents API and worker with `cargo build
-p mdn-agents-api --bin mdn-agents-api --bin mdn-agents-worker --locked`.
Set `MDN_FOUNDRY_DIR` and `MDN_APOLLO_DIR` to the released checkouts.
Export `MDN_EVENT_PAGE_FOUNDRY_SHA` and `MDN_CANDIDATE_APOLLO_SHA` with the
candidate commits, and point `MDN_EVENT_PAGE_FOUNDRY_DIR` and
`MDN_CANDIDATE_APOLLO_DIR` to those checkouts. Run `npm ci` in each sibling
checkout and `npm run build` in both Foundry checkouts. The gate starts its
own disposable PostgreSQL and Vault containers when run without CI services.
The gate creates one Apollo database per run. In scenarios 2.2 and 2.3 it sets
`APOLLO_TEST_DATABASE_URL` for the Apollo test processes to that database,
overriding any inherited value. Packer, rollout and Evolve Hubs use separate
schemas. The report records Hub storage for rollout and Evolve.

For `node --test scripts/pack-apollo-release.test.mjs` with `MDN_APOLLO_DIR`,
set `MDN_PACKER_POSTGRES_URL` to a disposable PostgreSQL 17 database.
Use `postgres://postgres:synthetic-only@127.0.0.1:<port>/mdn_apollo_gate`.
Discard the database after the test. The full gate manages this itself.

```bash
set -e
qa="$(mktemp -d)"
matrix=scripts/lib/three-repo-live-gate-matrix.mjs
node "$matrix" candidate-manifest > "$qa/candidate.json"
node scripts/verify-three-repo-live-gate.mjs --report-path "$qa/release-report.json"
node "$matrix" verify release "$qa/release-report.json"
node scripts/verify-three-repo-live-gate.mjs --manifest "$qa/candidate.json" \
  --foundry-dir "$MDN_EVENT_PAGE_FOUNDRY_DIR" --apollo-dir "$MDN_CANDIDATE_APOLLO_DIR" \
  --report-path "$qa/candidate-report.json"
node "$matrix" verify candidate "$qa/candidate-report.json"
```

With both event-page variables unset, a direct non-CI invocation of
`verify-three-repo-live-gate.mjs` runs only the original release scenarios.
The native scenario pulls change, process and receipt pages through the MCP
gateway with a read-only principal.
The fixture selects the `/mcp/admin` tool profile because the default `agent-core`
profile exposes neither event reader and `ingest` exposes only inbound receipts.
The synthetic principal has only `ontology:read` and `tasks:read` scopes. Agents
restricts the server to `ontology_list_change_subscriptions` and
`ontology_inbound_listener_deliveries`. With the worker stopped, the gate verifies
that unsupported field filters leave the session and cursors untouched. It pushes
the first change and process wakes before polling, then checks that replay does
not suppress the next matching wake during a 60-second cooldown. It reads back
single-type and multi-type changes filtered by `Order`, multibyte IDs, both
receipt states, three persisted cursors and six session events. An empty poll
and a final push of all four wakes must add no events. These checks run only
against isolated test services.

### `MDN-Foundry` (Waves 1, 3, 4)

```bash
npm test
```

### `Forge` `mdn-foundry/` (Wave 4)

```bash
node --test mdn-foundry/test/*.test.mjs
node mdn-foundry/scripts/migrate-workflow-llm.mjs --dry-run
```

---

## 6. Post-Merge Production Cutover Boundaries (Owner-Gated)

Merging Waves 1–5 completes `Code`, `CI`, `Review`, and `Merge` only. The following live operations remain **strictly blocked pending explicit owner authorization**:

1. Publishing a new `MDN-Foundry` engine release and upgrading the company Foundry installation from `0.19.0` -> `0.20.0+`.
2. Running `migrate-workflow-llm.mjs --apply` to publish behavior-preserving LLM revisions for live company workflows and flipping `ruleDefinition` to execute published revisions only.
3. Retiring the live promoted-prompt overlay (`createPromotedPromptLoader`) after live readback confirms production cognitive tasks record their workflow revision, configuration digest, and effective model (`deepseek-flash`).
4. Executing any customer-grade OIDC/K8s/HSM deployment target drills (`docs/enterprise-product-completion-contract.md`).
