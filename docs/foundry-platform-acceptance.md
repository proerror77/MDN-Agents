# Foundry platform architecture acceptance

MDN Agents, MDN Foundry, domain packages, and MDN Apollo have different release
identities. Verify the installation of each participating service. A successful
Agents rollout identifies the running Agents API and worker. The Foundry
Engine, customer solution package and deployment controller each need their
own readback.

The reference is Palantir's public [platform architecture](https://www.palantir.com/docs/foundry/architecture-center/platforms/)
and [Foundry capabilities](https://www.palantir.com/docs/foundry/platform-overview/overview/).
Use this map to evaluate responsibilities and operating behavior. API or SDK
compatibility requires named interfaces, versions and client conformance tests.

## Capability map

| Capability | MDN implementation and executable evidence | Installation acceptance |
| --- | --- | --- |
| Data connections, pipelines, quality and lineage | [Connections](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/runtime/data-connections.ts) and [pipeline lineage tests](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/tests/59-d1-pipelines-lineage.test.ts) exercise ingestion, quarantined rows and replay. | Ingest a tenant-owned test source and trace accepted and rejected rows. Record the source revision. |
| Ontology language, engine and toolchain | [Model](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/ontology/model.ts), [Action submission](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/runtime/actions.ts), [SQL kernel tests](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/tests/73-ontology-sql-kernel-and-security.test.ts) and [SDK generation](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/sdk/generate.ts) cover definitions, authorized object reads, computation and changes. | Query as two principals and apply an approved Action to a synthetic object. Read its revision, audit record and links. |
| Logic, models and compute | [Compute registry tests](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/tests/67-compute-registry-unified-bundle.test.ts) cover registered compute and callback semantics. | Run a permitted model or function under the installation's scopes. Read back its version and result. |
| Operational workflow | [Automation](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/runtime/automation.ts), [Machinery](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/runtime/machinery-state.ts) and [Scenarios](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/runtime/scenarios.ts) use domain objects, transitions and proposed edits. | Observe one trigger, its Action and the corresponding process object transition. Verify scenario isolation before promotion. |
| Applications and analysis | [Installed solution views](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/tests/76-installed-solution-views.test.ts) and [SQL Studio](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/tests/75-workbench-sql-studio.test.ts) cover application forms and analytical queries. | Open the installed application as its intended user. Verify visible objects, actions and query results. |
| AIP and Agent runtime | [Agents integration](three-repo-integration-architecture.md) covers versioned sessions, governed tools, evaluation and trace correlation. [Managed workflow architecture](managed-agent-workflow-architecture.md) specifies typed step output. | Run a task through the real operator surface, review its evidence and continue the same session. Read the outcome from its business authority. |
| Governance, security and observability | [Owner isolation](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/runtime/owner-isolation.ts), [execution trace](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/packages/runtime/execution-trace.ts) and [enterprise controls](enterprise-product-completion-contract.md) state the enforcement and evidence boundaries. | Verify identity, object visibility, credential rotation, audit correlation and alert delivery at the target site. |
| Product packaging and distribution | [Solution package tests](https://github.com/proerror77/MDN-Foundry/blob/a8414f4/tests/62-d4a-solution-packages.test.ts) exercise tenant-specific installations and upgrades. | Record the solution release, installed version, tenant and rollback identity. Open the installed view. |
| Software deployment and platform operations | [Apollo reconciler](https://github.com/proerror77/MDN-Apollo/blob/33b6324/reconciler.mjs) and [Agents deployment bundles](../deploy/apollo/README.md) address fleet rollout. Agents also supports separately configured direct deployments. | Read the actual installation, image digests and last healthy revision. Verify the running API and worker independently after cutover. |

Palantir distinguishes [data integration](https://www.palantir.com/docs/foundry/data-integration/overview/),
the [Ontology system](https://www.palantir.com/docs/foundry/architecture-center/ontology-system/),
[application development](https://www.palantir.com/docs/foundry/app-building/overview/),
[product delivery](https://www.palantir.com/docs/foundry/devops/overview/), and
[Apollo fleet deployment](https://www.palantir.com/docs/apollo/core/).
The tests above cover selected MDN capabilities. General-purpose visual
application authoring, collaborative analytical workspaces, a full model
development lifecycle, coverage of every source connector, and compatibility
with Palantir client SDKs all require additional evidence.

## Reproduce the cross-repository readback

Build the Agents API at the revision under review. Provide the MDN Foundry
Engine release directory and the Forge domain package. Run
`scripts/verify-three-repo-foundry-live-e2e.sh` with those paths and a fresh
`EVIDENCE_DIR`. The harness starts a disposable database, Vault, Foundry, Agents
and a loopback model endpoint. Retain the generated summary and source versions.

On 2026-12-03, Agents `ab2c481a`, MDN Foundry Engine `0.16.0` and the Forge
domain checkout `5babffb` passed that harness in three-repository mode. MDNCompany
returned the original Opportunity in its ContextPacket. The independent
pre-approval and post-approval reads, Machinery transition, execution trace
and evaluation gates passed. The evidence class is `local_live_three_repo_e2e`
with synthetic inputs and `customer_grade: false`. See the [Engine release](https://github.com/proerror77/MDN-Foundry/releases/tag/v0.16.0)
and [Engine CI](https://github.com/proerror77/MDN-Foundry/actions/runs/47047615525).

On 2026-12-09, the pinned three-repo platform manifest
([release/three-repo-manifest.json](../release/three-repo-manifest.json)) advanced
to **`MDN-Foundry v0.19.0`** (`24f7c254`, Palantir-aligned multi-mode AI FDE
Workbench P0–P2, Rust `eigos-kernel`, commercial sealed-bundle / Ed25519 license
gate, and batched graph/UI optimizations), **`MDN-Apollo v0.10.0`** (`c7f37dc6`,
adding offline Ed25519 licensing, per-customer envelope encryption, commercial
packaging, Foundry/Ontology & launchd adapters, and Console v0.8), and
**`MDN-Agents v0.3.0`** (base `2a4063af`, covering PRs `#112`–`#114` Palantir AI
FDE P0–P2: 6 canonical FDE modes, `foundry_fde` profile, migrations `0093` and
`0094`, server-side canonical SHA-256 `artifact_digest`, constant-time
anti-TOCTOU `POST /api/fde/proposals/{id}/apply-receipt`, four-eyes audit chain,
active `functions_editing` and `workshop_builder` mode contracts with fail-closed
`wasm_function` / `workshop_view` validation, and XSS-safe Yew UI mode pills,
structured diff viewer, artifact cards, and applied receipt chips). Customer-grade
enterprise OIDC / multi-tenant target drills remain open.
