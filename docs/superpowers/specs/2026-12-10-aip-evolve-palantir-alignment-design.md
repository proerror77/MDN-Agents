# AIP Evolve: Palantir-Aligned Re-architecture Design

- Date: 2026-12-10
- Status: Phase 2 & Phase 4 **deterministic/templated orchestrator scaffold** implemented in PR branch artifacts (`evolve` FDE mode, `workflow_revision` FDE proposal lifecycle, admin-only `/api/evolve/runs*` & Agent Graph APIs with real Foundry MCP inspection/clearance/trial/staging calls, `0104_aip_evolve_fleet.sql`, and installable `packs/aip-evolve/` pack); autonomous per-specialist multi-turn LLM execution, live `eval_judge` rubric scoring inside fleet iterations, and **live production cutover remain pending explicit owner authorization** (company Foundry engine upgrade, publishing migrated/evolved revisions, and retiring the production overlay)
- Scope:
  - MDN Agents (this repository)
  - MDN Foundry
  - the MDNCompany Solution in Forge `mdn-foundry/`
- Replaces, for Foundry workflow targets:
  - the CRM evolve runner `mdn-foundry/evolve/run-crm-evolve.mjs`
  - the promoted-prompt overlay `createPromotedPromptLoader`

## 1. Intent

The owner wants Foundry AI workflows to improve a little with every Evolve run. Each improvement is:

1. proposed by AI FDE agents;
2. validated against the workflow's current version;
3. reviewed by a person;
4. published as a new version of that same workflow.

Palantir AIP Evolve provides this loop. The owner's direction is to follow Palantir's architecture first and faithfully. At this stage we do not substitute a learning loop of our own, such as optimizing on reviewer outcomes. Large structural changes to today's Evolve are acceptable.

## 2. Reference: Palantir AIP Evolve

The primary source is the Palantir documentation page
[AIP Evolve overview](https://palantir.com/docs/foundry/aip-evolve/overview/).
Validation builds on [AIP Evals](https://www.palantir.com/docs/foundry/aip-evals/getting-started).

This design mirrors these elements:

| Element | Palantir AIP Evolve |
| --- | --- |
| Purpose | "Coordinates fleets of AI FDE agents to improve AI systems in Foundry." |
| Target | A target workflow. |
| Goal | Migrate models, reduce cost or latency, improve evaluation scores, or custom. |
| Validation strategy | Evaluation suites, or representative test cases compared side by side with the baseline. |
| Limits | Allowed model and prompt changes, and a maximum number of iterations. |
| Launch flow | New → select target and goal → Review (check the generated prompt) → Evolve, which opens AI FDE. |
| Execution | An orchestrator with six specialist agents: analysis, test creation, model swapping, evaluation, prompt engineering and proposal writing. |
| Agent graph | Shows goals, insights and artifacts. |
| Output | A proposal with recommended changes and evidence: validation results, output comparisons, a confidence assessment and limitations. |
| Review | "Review in Branching" (a Global Branching proposal, when applicable), then merge. |
| Resume | Continues a run with additional instructions. |
| Prerequisites | AIP enabled, AI FDE access, and the AIP Evolve Marketplace product installed into an Ontology. |
| Triggering | Only manual triggering is documented. |
| Worked example: setup | Inventory allocation workflow, 10 test cases, at most 5 iterations (3 used). |
| Worked example: result | GPT-4o → GPT-5.4 Mini, plus guardrails on 2 prompts. Compute seconds per call fell from 204.6 to 72.4 (−65%). |

## 3. Current state (verified 2026-12-10)

### Delivery so far

- Evolve is merged on MDN Agents `main`:
  - #60, #62, #67/#68, #79/#80;
  - #117 (engine), #118;
  - #119 (compute ML loop);
  - #120 (fail-closed release gate and four-eyes RBAC).
- The local site runs it at `50d8216c`.
- Nine jobs were started by hand on 2026-12-09.
- Two winning prompts were promoted to production on 2026-12-10. The company Foundry loads them through the Solution overlay.

### Gaps against Palantir

Every element differs from Palantir's architecture.

**Target**

- Palantir targets the workflow itself.
- MDN creates a shadow MDN Agents agent per run, named `${agentName}-${runTag}` and seeded with static prompts from `prompts.mjs`.
- Gap: the real workflow is never the target, and the baseline is not what production runs.

**Where model and prompt live**

- In Palantir they live in the workflow.
- In MDN:
  - The Solution driver picks the system prompt by keyword-matching the assembled prompt (`resolveSystemPromptForWorkflow`, inline `AIP_*_SYSTEM_PROMPT`).
  - The model comes from env `MDN_AIP_MODEL`.
  - Foundry `cognitiveStepSchema` has `goal` but no model or system prompt.
  - `AgentDriver` has one `model` per installation.
- Gap: Foundry holds nothing to evolve, and LLM configuration has no version history.

**Launch**

- Palantir launches from a Workbench app.
- MDN uses the CLI runner `run-crm-evolve.mjs`. Its suite is hard-coded to consultation and outreach.
- Gap: there is no product entry point.

**Execution**

- Palantir runs an orchestrated agent fleet.
- MDN runs a deterministic Rust loop (`execute_evolve_job`) with an LLM rewriter.
- Gap: there are no specialists and no agent graph.

**Validation**

- Palantir runs the real workflow on eval suites or representative cases, against the baseline.
- MDN's `live_replay`:
  - executes zero tools; it only dry-run inspects the proposed calls;
  - LLM-judges the resulting plan;
  - runs on `deepseek-chat`, while production uses `deepseek-flash`.
- Gap: scores do not reflect production behavior, and the promoted prompts were never validated on the production model.

**Output and review**

- Palantir produces a proposal with evidence, reviews it in a branch, then merges.
- MDN turns an Evolve proposal into an `AgentRelease` with four-eyes inside MDN Agents. The request and approval came 24 ms apart, from two local accounts.
- Gap: review is detached from the workflow and its diff.

**Production effect**

- In Palantir, the merged workflow version is what runs.
- MDN uses the Solution overlay `createPromotedPromptLoader`. It:
  - pins `DEFAULT_PROMOTED_AGENT_IDS`;
  - is on by default;
  - falls back silently to `inline_fallback`;
  - overrides the prompt only, not the model.
- Gap: the change is out-of-band and can silently diverge.

**What production runs**

- In Palantir, only the merged (published) version runs.
- In MDN, rules execute a workflow's current draft `body` (`ruleDefinition` → `readWorkflowRecord` in `automation.ts`).
  - `publish_workflow` copies the draft to `published_body`, and only `run_published_workflow` reads it.
  - Saving in Workbench therefore changes production immediately.
  - Some workflows are saved but never published (`activate-v051-rules.mjs`).
- Gap: there is no review point between an edit and production, and "published revision" does not mean "what runs".

**Durability**

- In Palantir, a merged change persists.
- In MDN, re-running Solution provisioning (`ensurePublishedWorkflow`) overwrites any workflow that differs from code.
- Gap: an improvement published to the workflow would be reverted.

**Packaging**

- Palantir installs a Marketplace product per Ontology.
- MDN has no package.

### Reusable parts

- **MDN Agents `fde_proposals`**:
  - columns `artifact`, `artifact_digest`, `evolve_result`, `verification_receipt` and `execution_receipt`;
  - statuses through `applied` and `execution_failed`;
  - four-eyes viewer context;
  - the `continue` and `apply-receipt` routes.
- **MDN Agents orchestration**:
  - `manager_agent_plans`;
  - `session_threads` (`parent_thread_id`, `specialist_session_id`, `source_handoff_id`);
  - handoffs and squads.
- **MDN Agents eval**:
  - constraint and objective scoring (`evaluate_evolve_constraints`, medians of quality, cost and latency);
  - `eval_judge` and eval datasets.
- **MDN Foundry**:
  - The cognitive step already runs in an isolated Scenario and ends in a published validation function (`cognitive-workflow.ts`).
  - `evaluation_cases_from_set`.
  - `model_clearances`, which grants model access per owner × provider × model.
  - The AI FDE drawer, the gateway apply logic and `aifde_apply_outbox`. Their existing pattern is `ontology_branch` → `merge_branch`.
- **MDN Agents `packs/`** as the installable unit.

## 4. Goals, non-goals, anti-goals

### Goals

1. **The workflow owns its LLM configuration.**
   - Model and prompts are fields of each cognitive step.
   - Every workflow revision is immutable and addressable.
   - Every production run records which revision and configuration it ran.
2. **Palantir launch flow.** A person starts an Evolve run from Workbench on a real workflow, with a goal, a validation strategy and limits: New → Review → Evolve.
3. **Agent fleet.**
   - An orchestrator coordinates six specialist agents in MDN Agents.
   - An agent graph shows goals, insights and artifacts.
4. **Production-faithful validation.**
   - Validation runs the real workflow step, with the same prompt assembly, tools, driver and model egress.
   - It runs on representative cases, side by side with the published revision.
5. **Proposal and review.**
   - The run ends with a proposal: recommended changes plus evidence (validation results, output comparisons, confidence and limitations).
   - A reviewer other than the requester approves it.
   - After approval, applying it publishes the exact candidate revision.
   - Resume continues a run with additional instructions.
6. **Installable.** Evolve is installed per Ontology as a package, the analog of Palantir's Marketplace product.
7. **One path.** For Foundry workflows, the shadow-agent runner and the promoted-prompt overlay are retired.

### Non-goals

- **Scheduled or automatic runs.** Palantir documents manual triggering only.
- **Structural workflow changes.** Actions, functions, the validation function, reviewers, the merge action and the target type stay fixed. Only model and prompts may change.
- **Optimizing on reviewer decisions or production feedback.** The owner set this aside.
- **Extending `/api/evolve/jobs`.** That path serves MDN Agents-native agents. It stays as it is and is not the Foundry workflow path.
- **Ontology definition branching for workflows.** Workflows are not part of the definition document. Review happens on an isolated candidate revision instead (section 7.6).
- **Apollo changes.** Workflow revisions are Foundry data, not signed releases.
- **Moving the Solution out of Forge.** That is a separate item in the unified three-repo plan.

### Anti-goals

The work fails, even if it runs, if any of these hold:

- An Evolve run can change production without a reviewer's approval.
- Validation uses a different model, prompt assembly or tool behavior than production.
- A published step configuration that cannot be honored falls back silently. Each of these cases must fail the task visibly:
  - an unknown model;
  - an uncleared model;
  - a driver that cannot serve the model.
- Re-provisioning silently reverts an evolved revision.
- Foundry gains a second eval or approval stack.
- A workflow execution, in production or in a trial, bypasses Foundry `ModelEgress`.
- Foundry case data reaches a model, on either side, that Foundry has not cleared for the data's classification.

## 5. Constraints

### Ownership

This split was confirmed with the session coordinating the unified three-repo plan.

| Owner | Responsibility |
| --- | --- |
| MDN Agents | Orchestration, evaluation and approval governance. |
| MDN Foundry | Workflow definitions (model and prompts per cognitive step), execution, model egress, publishing and ComputeRegistry. |
| Apollo | Only delivers signed releases and reads back their digests. |
| Forge Solution | The driver transport and the initial prompt content. |

The Forge `evolve/` runner and the promoted overlay are retired.

### Model egress

- Every workflow execution, in production or in a trial, goes through Foundry `ModelEgress`, the single interception point in Foundry.
- The unified LLM plan (MDN Platform Wave 1 #132) adds an MDN Agents token-and-cost ledger and circuit breakers behind it.
- A step model is valid only if both hold:
  - the owner has an active `model_clearances` grant that covers the data classification;
  - the installed driver can serve the model.
- MDN Agents-side model calls (orchestrator, specialists, judge) run outside Foundry's process, and today nothing checks Foundry clearances for them:
  - `ModelEgress` is called only inside Foundry (`agent.ts`, `component-models.ts`);
  - Foundry exposes no clearance service;
  - the judge is an external endpoint (`MDN_AGENTS_EVAL_JUDGE_URL`).
- This design adds three things:
  - a read-only Foundry clearance decision, exposed through the governed Foundry MCP server, answering whether model M from provider P may receive data of classification C for this owner;
  - an MDN Agents check of that decision before any specialist or judge call that carries Foundry data, failing closed;
  - spend for those calls recorded in the MDN Agents ledger (#132).
- This rule is proposed to the unified three-repo plan (its LLM egress item). It must be confirmed there before Phase 2 is built.

### Safety and spend

- **Four-eyes.**
  - The approver differs from the requester, under the existing FDE four-eyes rule and the #120 Approver RBAC.
  - That rule is enforced server-side against the proposal's `created_by` (`approve_fde_proposal` in `foundry_bridge.rs`). A proposal produced by an Evolve run must therefore record the human requester as `created_by`, not the orchestrator's service identity.
  - Cognitive step reviewers remain separate identities (`authorizeCognitive`).
- **Trial isolation.** A trial edits only its own Scenario. It never submits to reviewers and never runs the merge action.
- **Spend.** Trials call real models, so every run is capped on iterations, cases and spend.

### Technical conventions

- **Digests.** Use the existing canonicalization functions, `canonicalize_json_value` and `compute_agent_version_digest`. The unified plan moves them to RFC 8785 JCS without changing their signatures.
- **FDE mode registry.** Mode ids currently live in three places:
  - TS `AIFDE_MODES` in `apps/gateway/workbench-aifde-proxy.ts`;
  - Rust `CANONICAL_FDE_MODE_IDS` in `fde_modes.rs`;
  - the DB CHECK constraints `sessions_fde_mode_check` and `fde_proposals_mode_check`.

  The unified plan is merging the two code lists into one shared contract file. If that has landed, add `evolve` there.
- **Migration numbering.** MDN Agents migrations for this work start at `0101`. `0099` belongs to Wave 1 #132 and `0100` to #121. Recheck at rebase.
- **Engine version.** The company Foundry runs engine `0.19.0`, while `origin/main` is at `0.20.0`. Phase 1 Foundry changes reach production only through a Foundry release plus an engine upgrade of the company installation.

### Delivery and authority

- **Delivery rules.**
  - Open a GitHub issue with acceptance criteria for each substantial change.
  - Use draft PRs.
  - Report Code, CI, Review, Merge, Publish, Deploy, Runtime and Readback separately.
  - Merge through the MDN Platform merge gate (Item #102).
  - Land Solution changes in Forge `mdn-foundry/` from a dedicated worktree off `origin/main`. Never use the shared `~/Documents/Forge` checkout.
- **Authority.** These are live production actions, and each needs the owner's authorization:
  - publishing a migrated or evolved revision to the company Foundry;
  - upgrading the company Foundry engine;
  - removing the overlay.

## 6. Approaches considered

### A (chosen): AI FDE runs Evolve

- A Workbench page launches the run.
- An MDN Agents Manager Agent orchestrates a squad of specialists.
- The Rust engine becomes the evaluation tool.
- The output is an FDE proposal that publishes a Foundry workflow revision.
- **Trade-off:** closest to Palantir's structure, and it reuses the FDE drawer, four-eyes, squads and manager plans. It is also the largest effort: all three repos change, and multi-agent orchestration is new.

### B: Palantir's flow around today's engine

- Keep the deterministic engine and wrap it in Palantir's flow: the same page, workflow fields and publishing.
- Add LLM steps for test creation and proposal writing.
- **Trade-off:** faster and lower risk. But the core is still not a fleet of AI FDE agents, and that is what the owner wants to fix.

### C: Everything inside Foundry

- Build the whole loop inside Foundry in TypeScript. MDN Agents only calls models.
- **Trade-off:** the product shape is closest to Palantir's, with Evolve as a Foundry app. But it breaks the three-repo ownership and means rewriting MDN Agents' eval and release gates.

The owner chose A, delivered in phases that are each usable on their own.

## 7. Design

### 7.1 Overview

```
MDN Foundry Workbench                MDN Agents                               MDN Foundry runtime
─────────────────────                ──────────                               ───────────────────
AIP Evolve page
 New → Review → Evolve ───────────▶ Evolve run (AI FDE session, mode=evolve)
                                     Orchestrator (Manager Agent plan)
                                      ├─ Analysis ─────────── reads ───────▶ workflow revisions, run traces
                                      ├─ Test creation ────── reads ───────▶ evaluation_cases_from_set, objects
                                      ├─ Model swapping
                                      ├─ Prompt engineering
                                      ├─ Evaluation ───────── trials ──────▶ trial_workflow_step
                                      │     └─ Rust scoring                   (real step, isolated Scenario,
                                      └─ Proposal writing                      same driver and ModelEgress)
 Run view: agent graph ◀──────────── goals, insights, artifacts
 Proposal view ◀──────────────────── FDE proposal (artifact=workflow_revision, evolve_result=evidence)
 Approve (≠ requester) ────────────▶ approve
 Apply (holds manage_definition) ──▶ apply ──▶ gateway + aifde_apply_outbox ──────────▶ publish exact candidate
 Resume (+instructions) ───────────▶ continue ──▶ orchestrator resumes                  revision (stale base fails)
```

### 7.2 Phase 1: the workflow owns its LLM configuration

#### Foundry

1. **Step LLM configuration.**
   - Add an optional `llm` object to `cognitiveStepSchema`, with `model: { provider, name }` and `systemPrompt`.
   - The existing `goal` remains the task prompt.
   - Saving or publishing a step validates `llm.model` against both:
     - an active `model_clearances` grant for the owner;
     - the models the installed driver declares it can serve.
2. **Immutable revision history.**
   - Every saved revision of a workflow is kept immutably with its body, digest, author, source and source reference. The source is `manual`, `provisioning` or `evolve_candidate`.
   - Publishing names an exact revision.
   - Revisions can be listed, read and diffed.
   - An Evolve candidate is a revision created against a base revision. It does not overwrite the human draft.
   - A candidate can be published only while its base is still the published revision. Otherwise it is stale.
   - Rollback means publishing an earlier revision, recorded like any other publish.
   - **Rules execute the published revision, not the draft** (owner decision 1, section 9).
     - Cutover is behavior-preserving: first publish every rule-referenced workflow at its current draft revision, then switch `ruleDefinition` to the published body.
     - After the switch, saving in Workbench no longer changes production; publishing does.
3. **Driver contract.**
   - `AgentDriver.run` takes a new optional argument carrying the step's effective configuration and identity: `{ model, systemPrompt, workflow: { id, revision, step } }`.
   - The driver also declares which provider and models it can serve.
   - The runtime builds `ModelEgress` with the effective provider and model.
   - A driver that cannot honor the configuration throws.
   - Steps without `llm` keep today's behavior (installation default model, Solution default prompt) until they are migrated.
4. **Provenance.** Each cognitive task records the workflow id, revision, step configuration digest and effective model in its trace.

#### Solution (Forge `mdn-foundry/`)

5. **The driver honors the step.**
   - `createDeepSeekAgentDriver` uses the `systemPrompt` and `model` it is passed.
   - Keyword mapping (`resolveSystemPromptForWorkflow`) remains only for steps without `llm`, and logs `legacy_prompt_mapping` on every use.
   - Keyword mapping is removed once every AIP workflow carries `llm`.
6. **Behavior-preserving migration.**
   - Publish one new revision of every workflow that has a cognitive `proposal` step, taken from the live list. Today that includes:
     - `AipCommunicationIntakeConsultationWorkflow`
     - `OutreachFollowUpProposalWorkflow`
     - `ExternalDistributionProposalWorkflow`
   - Each new revision carries the system prompt and model that production runs today:
     - consultation and outreach: the promoted prompts, releases `1bab2970` and `4706cce1`;
     - every other workflow: the inline constant its keyword mapping selects today;
     - all workflows: model `deepseek-flash`.
   - One known defect is carried over on purpose:
     - `ExternalDistributionProposalWorkflow` has no keyword branch, so it falls to `unmapped` and runs with `AIP_CONSULTATION_SYSTEM_PROMPT`. The Solution test P1-1 asserts this.
     - The migration copies it as-is so that Phase 1 changes no behavior.
     - Correcting it is the first governed revision after migration: validated with trials and published with the owner's authorization.
7. **Retire the overlay.** After migration:
   - take `createPromotedPromptLoader` and `DEFAULT_PROMOTED_AGENT_IDS` off the driver path;
   - retire `mdn-foundry/evolve/`;
   - correct the stale `LIVE-EVOLVE-REPORT.md`.
8. **Provisioning respects history.**
   - `ensurePublishedWorkflow` sets `llm` and `goal` only when it creates a workflow.
   - When the structure changes, it carries forward the published `llm` and `goal`.
   - It never reverts them.

#### Done when

- Rules execute only published revisions, and the cutover changed no behavior.
- Production cognitive tasks show the revision and configuration they ran.
- Prompt and model come only from the workflow.
- Re-provisioning leaves `llm` and `goal` untouched.
- A step with an uncleared model fails visibly.
- Readback on the company Foundry confirms all of the above. This needs the owner's authorization to publish and upgrade.

### 7.3 Foundry trial execution (prerequisite for Phase 2)

Add a Foundry service, `trial_workflow_step`. The evaluation specialist calls it through the governed Foundry MCP server.

**Input**

- workflow id and base revision;
- variants: the baseline is always included, plus candidate overrides of `llm.model`, `llm.systemPrompt` or `goal`;
- cases: fixture recipes (below);
- a budget.

**Cases are fixtures.**

Real objects make poor test cases:
- A cognitive step starts only when its input object is at an exact revision and in the step's trigger state, for example `triageState === 'decision_escalated'` for consultation.
- Scenarios cannot replay past states.
- Few real objects sit in a trigger state at any time. Production processes those same objects concurrently, and they drift with every CRM sync.

So each case is a recipe that builds its input inside the trial Scenario:
- The recipe applies published Actions in the trial Scenario to create or update the input object and the context it needs.
- Each recipe is seeded from a real past input (cognitive evidence and traces of earlier runs) or from a current object.
- Where no published Action can produce a needed state, the trial service offers a fixture edit that is allowed only inside trial Scenarios.
- The same recipe produces the same starting state in every iteration, so rounds stay comparable.
- Context the recipe does not set is read at its current state, and the receipt records the release and the revisions it read.

**For each case and variant**

1. Create an isolated trial Scenario and apply the case recipe.
2. Run the cognitive step through the same `AgentRuntime` prompt assembly, tools, driver and `ModelEgress` as production.
3. When the agent submits, run the published validation function on the Scenario result.
4. Capture the Scenario diff, tool trace, final output, validation result, tokens, latency, cost and effective model.

Trials never route to reviewers and never execute the merge action. Trial Scenarios expire after a retention window.

**Output.** A release-bound trial receipt, retrievable by id. It carries a digest over the inputs and the per-case results.

**Authorization**

- A dedicated scope, plus the right to run the workflow.
- Spend counts against `ModelEgress` and the ledger.

**Limits.** Caps on cases × variants per call and on concurrency.

### 7.4 Phase 2: the Evolve run in MDN Agents

**Run input (from Workbench)**

```
target:     { foundry MCP server, workflowId, baseRevision }
goal:       { kind: migrate_model | reduce_cost | reduce_latency | improve_eval_score | custom, text }
validation: { kind: suite, datasetId } | { kind: representative_cases, objectSet?, count }
limits:     { allowedModels[], allowedPromptFields[] (systemPrompt, goal), maxIterations, maxCases, maxSpend }
brief:      generated orchestrator prompt, editable at Review
```

**Run.** An Evolve run is an AI FDE session in a new `evolve` mode, owned by the requester.

**Orchestrator**

- A Manager Agent records a `manager_agent_plan`.
- It dispatches specialists as child threads through handoffs, then collects their results and artifacts.
- It iterates until one of these happens:
  - the goal is met;
  - `maxIterations` or `maxSpend` is reached;
  - a round brings no improvement.
- It depends on #42, which returns handoff results and artifacts to the parent. #42 must land first.

**Specialists.** Each specialist is a versioned MDN Agents agent with scoped tools.

1. **Analysis.**
   - Reads the workflow's revisions, recent run traces, cognitive evidence and failures.
   - Records insights.
2. **Test creation.**
   - Builds or extends the validation set.
   - Writes fixture recipes (section 7.3) seeded from real past inputs and from current objects. `evaluation_cases_from_set` returns at most 8 objects per call, so it is one source among several.
   - Attaches expectations or rubrics to each case.
   - Stores the cases as an MDN Agents eval dataset.
3. **Model swapping.** Proposes models within `allowedModels`. That list holds only models that are cleared and that the driver can serve.
4. **Prompt engineering.** Proposes edits to `systemPrompt` and `goal`.
5. **Evaluation.**
   - Runs the baseline and the candidates with `trial_workflow_step`.
   - Scores them with the Rust engine on validation pass rate, judge rubric, cost and latency, applying `evaluate_evolve_constraints` and the objective logic.
   - Produces side-by-side comparisons.
6. **Proposal writing.** Drafts the proposal:
   - the changes, as a diff against the base revision;
   - the evidence;
   - confidence;
   - limitations.

**Goal mapping to engine objectives**

| Goal | Engine objective |
| --- | --- |
| `reduce_cost` | `minimize_cost` |
| `reduce_latency` | `minimize_latency` |
| `improve_eval_score` | `maximize_quality` |
| `migrate_model` | The target model, with quality not below the baseline |
| `custom` | `balanced`, plus the stated text |

**Agent graph.** An API returns the run's goals, insights and artifacts, plus its plan and thread structure.

**Resume.** `continue` with additional instructions resumes the orchestrator on top of the existing artifacts.

**Rust engine**

- Scoring and comparison become a tool that the evaluation specialist calls with trial receipts.
- The zero-tool `live_replay` executor is not used for Foundry workflow targets.
- `/api/evolve/jobs` remains for MDN Agents-native agents.

### 7.5 Phase 3: the Workbench AIP Evolve page

A new Workbench module, `apps/ontology-workbench/aip-evolve.js`:

- calls MDN Agents through the gateway AI FDE proxy;
- reads workflow revisions and cleared models from Foundry.

```
┌ AIP Evolve ───────────────────────────────────────────── [+ New] ┐
│ Run                       Workflow             Status    Result  │
│ Outreach cost cut         OutreachFollowUp…    Proposal  −41%    │
│ Consultation flash check  AipCommunication…    Running   it 2/5  │
└──────────────────────────────────────────────────────────────────┘
New:      workflow ▾   goal ( ) migrate model ( ) reduce cost ( ) reduce latency ( ) improve eval ( ) custom
Review:   validation [eval dataset ▾ | 10 representative cases]   allowed models [deepseek-flash ✓ …]
          prompts [✓ system prompt ✓ goal]   max iterations [5]   max spend [...]
          generated brief [editable text]                                              [Evolve]
Run:      agent graph (orchestrator → specialists; goals · insights · artifacts), live progress
Proposal: changes (model, prompt diff vs revision N) · evidence table baseline vs candidate
          per-case side-by-side outputs · validation pass/fail · confidence · limitations
          [Approve] [Reject] [Resume with instructions…] [Open candidate revision] [Apply: publish]
```

- Approve appears only for an Approver who is not the requester.
- Apply appears after approval, and only for a person who holds `manage_definition` (normally the requester).

### 7.6 Phase 4: proposal to publish, and the package

**Artifact kind.** Add the FDE artifact kind `workflow_revision`:

- `artifact` holds `{ workflowId, baseRevision, candidateRevision, candidate step config }`, bound by `artifact_digest`;
- `evolve_result` holds the evidence;
- `verification_receipt` holds the trial receipt digests.

**Approve, then apply.** This mirrors Palantir's review in a branch followed by a merge. It also keeps the existing FDE pattern, where apply is a separate step taken with the actor's own credentials.

1. **Approve.** An independent Approver approves. The reviewer identity stays review-only: it holds no `manage_definition` (`reviewerGrants` in `setup-local-resident.mjs`).
2. **Apply.** A person who holds `manage_definition`, normally the requester, applies the proposal. Foundry carries out the apply through the gateway and `aifde_apply_outbox`, using the same pattern as `ontology_branch` → `merge_branch`:
   1. Re-verify the digest.
   2. If the base is still published, publish the exact candidate revision.
   3. Otherwise record `execution_failed` with reason `stale_base`. Resume then rebases and re-evaluates.
   4. Return the apply receipt to MDN Agents.

**Palantir mapping.** This is our form of Palantir's "Review in Branching":
- the candidate revision is the isolated branch;
- approval is the review;
- apply is the merge.

**Package.** An `aip-evolve` pack in `packs/` holds:

- the orchestrator and specialist agent definitions and prompts;
- schemas for the run input and the evidence;
- policies.

It is installed per Ontology by binding it to that Ontology's Foundry MCP server. Workbench shows the Evolve page only where the pack is installed.

### 7.7 Evidence model

| Level | Contents |
| --- | --- |
| Per case | Case reference; baseline and candidate outputs (Scenario diff and final output); validation result; judge verdict; cost; latency; any egress or budget block. |
| Per variant | Pass rate; median quality, cost and latency; deltas against the baseline. |
| Confidence | Sample size; a holdout split where available; variance; the proposal writer's assessment. |
| Limitations | Cases or models not covered; blocked cases; budget exhaustion. |

**Data handling**

- Case data reaches only models and viewers that production rules already allow, on both sides (section 5, model egress).
- Specialists and the judge read trial outputs through the governed Foundry MCP server, under that rule.
- Foundry trial receipts keep the full outputs.
- The proposal carries metrics, verdicts, short excerpts and receipt references.
- Workbench renders full outputs from the receipts through the viewer's own access.

### 7.8 Failure handling

| Situation | Behavior |
| --- | --- |
| A case is blocked by egress | It is counted as blocked in the evidence, never silently dropped. |
| Budget or iterations run out | The proposal is written with limitations, or the run ends with a summary and no proposal. |
| The base revision changed before approval | The proposal is stale; Resume re-evaluates it on the new base. |
| Several runs target the same workflow | Allowed. Each run binds to its base; the first approved wins and the others become stale. |
| The driver cannot honor a step configuration | The task fails visibly, with no fallback. |

### 7.9 Order and dependencies

1. **Phase 1.**
   - Steps, in order: Foundry step `llm` and revision history; the Solution driver; the migration; overlay retirement.
   - Depends on a Foundry release and the company engine upgrade.
   - The production cutover needs the owner's authorization.
2. **Trial execution.** Foundry `trial_workflow_step`.
3. **Phase 2.**
   - The MDN Agents Evolve run.
   - Depends on #42, the `evolve` mode registry and the #132 ledger direction.
4. **Phase 3.** The Workbench page.
5. **Phase 4.** The `workflow_revision` apply path and the `aip-evolve` pack.

The first Evolve run on each migrated workflow re-validates its prompts on the production model, `deepseek-flash`. This closes the gap the current promotions left open.

## 8. Left to the builder

- Exact field names and length limits.
- Storage shapes and API routes.
- Specialist prompts and the judge rubric format.
- Retention windows and concurrency caps.
- Workbench layout details.
- The per-repo test strategy.

These choices must stay inside the constraints and anti-goals above.

## 9. Owner decisions

### 1. Rules execute the published revision (pending)

Today rules run the draft, so a Workbench save goes live at once (section 3).

The design assumes the owner accepts Palantir's behavior:
- rules run only the published revision;
- the cutover preserves current behavior.

The alternative keeps draft execution and lets an approved Evolve candidate become the new draft head. It changes less, but unreviewed human saves would still go live directly.

## 10. Calls made in this design

The author made these calls. The owner should check them.

- **Test cases.** Cases are fixture recipes built in the trial Scenario, seeded from real past inputs. They do not depend on live objects being in a trigger state.
- **Approve, then apply.** The reviewer identity stays review-only, and a holder of `manage_definition` applies (publishes). This matches Palantir's review-then-merge and the existing FDE apply step.
- **ExternalDistribution migration.** Its wrong prompt is migrated as-is and corrected by the first governed revision.
- **Agents-side model calls.** They are checked against a new read-only Foundry clearance decision. This is pending confirmation in the unified plan.

- **Field names.** The step field is named `llm`. The trial service is named `trial_workflow_step`.
- **Migration content.** The migration carries what production runs today, including the two promoted prompts, rather than reverting to the original inline prompts.
- **Data placement.**
  - Eval datasets (fixture recipes, expectations and rubrics) live in MDN Agents.
  - Full trial outputs are kept in Foundry trial receipts.
- **Default limits.** Defaults follow Palantir's worked example: 10 representative cases and at most 5 iterations.
- **Allowed models.** The allowed-model list is the intersection of cleared models and models the driver declares it can serve.
- **Review.** Review happens on an isolated candidate revision, our analog of Palantir's branch review.
- **Packaging.** The installable unit is an MDN Agents pack bound per Ontology.
