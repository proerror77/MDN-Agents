# Evolve process review

Use the three authenticated JSON endpoints below to diagnose published workflows, compare bounded changes and verify subsequent outcomes. No training endpoint is needed. The endpoints never change a publication, approve a proposal, adjudicate an outcome or dispatch a customer message.

## Scope

Use an active team-scoped streamable HTTP Foundry MCP server with `pinned_ontology`. For an organization set `pinned_organization_id` on the server. The gateway enforces those pins on every call. The process controller checks that the returned owner is the pinned organization and binds all receipts to that scope. Use the verified operator identity, Admin on the Fleet collection and MCP server, and a scoped Foundry principal authorized to inspect the definitions, tasks, trial objects and actions. Fleet inputs additionally require ownership and visibility of that run.

Allowlist only the tools for the chosen paths.

| Path | Foundry service tools |
| --- | --- |
| All | `ontology_inspect_workflow_evidence` |
| Action graph and follow-up | `ontology_trial_workflow_graph`, `ontology_get_workflow_graph_receipt` |
| Cognitive graph | `ontology_trial_workflow_step`, `ontology_get_trial_workflow_receipt` |
| Model-driven Fleet | Existing Fleet permissions including `ontology_check_model_clearance` |

## Discover

POST `/api/evolve/process/diagnose` with `mcp_server_id`, `ontology` and optionally `workflow_id`. Omit the ID for discovery. Page forward with the returned `nextCursor` as `cursor`. Each page ranks execution failures, failed steps, retries, rejections and potential redundant actions. A run that lacks adjudication is recorded separately and has no positive or negative business score. Attribution gaps and sample counts are explicit. Priorities are incident counts and do not estimate return on investment.

## Trial

POST `/api/evolve/process/trial`. Replace identifiers and object revisions with authorized frozen examples and supply expected outcomes determined independently of the candidate. The following is a synthetic example.

```json
{
  "mcp_server_id":"00000000-0000-4000-a000-000000000001",
  "ontology":"Example",
  "workflow_id":"00000000-0000-4000-a000-000000000002",
  "base_revision":3,
  "expected_generation":"2",
  "guard_candidates":[{"step":"Triage","property":"triageState","equals":"ingested"}],
  "cases":[
    {"name":"a","split":"train","object":{"type":"Intake","id":"a"},"revision":1,
     "assertions":[{"property":"triageState","equals":"archived"}]},
    {"name":"b","split":"holdout","object":{"type":"Intake","id":"b"},"revision":2,
     "assertions":[{"property":"triageState","equals":"archived"}]}
  ]
}
```

- Supply explicit `variants` with names and full step lists, or review one or more approved guard options for unconditional steps with `guard_candidates`. Omitting both derives adjacent duplicate and reduced-repeat candidates while checking dependencies. A single Action with no known safe edit needs an explicit option.
- An authorized submitted Ontology branch can be pinned with `branch` containing `branchId`, `branchRevision` and `candidateDigest`. Branch trials are experimental only.
- For an Action graph, an optional `fleet_run_id` may identify a fresh model-driven Fleet created via `POST /api/evolve/runs` with the exact requester, team, server, ontology, workflow, revision, specialist model and representative case count. Use a whole-workflow `reduce_cost` goal, default constraints and `representative_cases` with an explicit count only. A step, target model, named object set, suite, other objective or override of the default constraints is rejected before the first specialist turn. The cost proxy is the number of actions executed. A proposal requires fewer actions on both partitions. Use automatic edits or guard options. Six roles share prior decisions under the ordinary execution lease, clearance, spend reservation and usage ledger. The selection role chooses one graph option before the replay. An evaluator may veto the result. The controller passes aggregate diagnostics and action counts to the model. Keep the user-authored Fleet goal and brief free of business records. The proposal lives in the Fleet evidence summary and the graph receipt. No cognitive FDE revision is created by this path.
- To include a published cognitive proposal with explicit LLM, provide `cognitive_budget` with positive `max_calls` and `max_cost_usd`. Calls run serially. The prefix and the cognitive stage execute in one isolated Scenario. This path verifies the returned input, result and receipt digests with JCS, records model cost separately from Action work, and never generates a publishable Action-only proposal. It can compare a verified steps-only suggestion from a previous model-driven Fleet run on the same published body. It cannot combine a fresh Fleet or a branch with a cognitive trial.
- The paired selector ranks on training performance, then checks the single winner on holdout. Every candidate case must pass, with no added actions on a previously passing case and strict improvement in both partitions. `replay_only` describes a successful experiment. If the baseline threw an execution error, `avoidedFailures` is diagnostic only and `proposal` remains null. A non-null proposal is an input for separate Foundry review. It contains no approval or publishing authority.

### Relation-aware Fleet trial

A fresh Action Fleet can compare a category condition against a guard that
checks whether an associated object exists. The published graph must have
one unconditional step with a single direct target binding such as
`"input":{"lead":{"object":true}}` and no repeat, branch or cognitive proposal.
Supply the following additional fields on the trial request. These names
are synthetic. The related contract must already be authorized by Foundry.

```json
{
  "guard_candidates": [{"step":"Check","property":"kind","equals":"core"}],
  "related_guard_candidates": [{
    "step":"Check",
    "skipIfUnrelated":{
      "property":"kind","values":["optional"],
      "relatedType":"Ticket","idPrefix":"ticket-","maxIdLength":80
    }
  }],
  "related_counterexample_count":1
}
```

Keep the normal target assertions and add a matching `relatedAssertion`
on **every** case, for example
`{"type":"Ticket","idPrefix":"ticket-","maxIdLength":80,"property":"status","expected":"resolved"}`.
Use explicit `null` for confirmed absence. Freeze the independent train and
holdout sets before running the Fleet. Count only training cases in the
guarded categories that require a related state transition. This aggregate
is a planning hint. A mismatch with the measured training count blocks a
recommendation.

Before each specialist request, Foundry must clear the model for both
the workflow target type and the associated object type. This also applies
when the selector chooses the target-only control. A denial stops the turn
before any request reaches the provider.

The analysis specialist identifies a risk. The test specialist specifies a
veto rubric and minimum retained counterexamples. The selector compares
two options and chooses one before accessing replay results. The contract
reviewer can veto it. Foundry runs just the selected option and baseline
in isolated scenarios. The evaluator can reject verified results. The
writer must report the exact combined action savings. Each model sees
prior structured decisions, an abstract description of the options and
the training hint. Only the last two see aggregate replay evidence.
This mode excludes the run brief, goal text, tenant-authored prompts,
object identities, property values and sample contents from model inputs.

Read `run.evidence_summary` on `GET /api/evolve/runs/{id}`. Inspect
`selectedIndex`, `contractSafe`, `expertAccepted`, `relatedEvidence`,
`savedActions` and the separate estimated model spend in `usage`.
The target-only control cannot generate a related recommendation.
The guarded option must pass both sets and match the baseline target and
related result digests for each case. Each set must include at least one
retained related transition and one verified skip.
Savings count actions, not money. A proposal still requires separate
Foundry approval and publication. A downstream run and independent
outcomes are necessary to evaluate business impact.

## Verify adoption

After the Foundry publication authority approves and promotes an eligible graph, POST `/api/evolve/process/followup` with `mcp_server_id`, `ontology`, `workflow_id` and `receipt_id`. The reader checks published provenance, the adjacent generation, exact steps, reviewer independence, timestamps and fresh executions. It compares the visible window of paired business objects across the two generations, excluding trial objects. Duplicates, incomplete pairs and missing outcomes cannot yield improvement. `improved` requires at least one independent rejection becoming acceptance and zero regressions in that window. The result does not establish population-wide causality. Rollback and automatic publication policies are enforced by Foundry.

The synthetic mixed contract in `crates/mdn-agents-api/src/evolve_fleet/process/mixed.synthetic.json` came from the paired Foundry graph trial test with PostgreSQL and a synthetic driver. It is not a live model benchmark.

## Managed workflow improvement lifecycle

For durable, tenant-scoped governance inside MDN Agents (`0109_governed_workflow_improvements.sql`, `FORCE ROW LEVEL SECURITY`), use the `/api/evolve/workflow-improvements*` endpoints:

- `POST /api/evolve/workflow-improvements/diagnose` correlates scoped Foundry workflow observations (and optional `/api/foundry/bridge/ingest` intake-triage cursor observations) into a zero-training diagnosis (`allow_training = false`) and filters eligible whole-workflow candidates.
- `POST /api/evolve/workflow-improvements/{id}/trials` enforces independent evaluation (`evaluator != proposer`), live Foundry baseline freshness (`blocked_stale` on drift), and fail-closed candidate safety checks (`blocked_unsafe` on external-effect leakage, scope escalation, unallowlisted actions, or predicate weakening) before comparing competing whole-workflow edits (deterministic Action graphs or Wave 1 A2 budget-reserved mixed workflows) on paired isolated `train` + `holdout` splits with untouched holdout veto.
- `POST /api/evolve/workflow-improvements/{id}/approve-promotion` and `POST /api/evolve/workflow-improvements/{id}/promote` enforce active tenant `PolicyRuntime` checks and four-eyes / three-party separation (`proposer != evaluator != approver`, no implicit dispatch).
- `POST /api/evolve/workflow-improvements/{id}/verify-outcomes` verifies subsequent non-fixture executions and independent outcome reviewers, establishing `outcome_verified_benefit` or deterministically triggering `regression_quarantined` with a human-gated rollback FDE proposal (`silent_mutation_performed = false`), while keeping `simulation`, `real_readback`, and `deployment` (`customer_grade = false`) evidence strictly separated.
