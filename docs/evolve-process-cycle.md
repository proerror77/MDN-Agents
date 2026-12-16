# Scheduled workflow review

Run one bounded cycle from an existing scheduler with Node 22.13 or newer on a POSIX host.
This command installs no service. It does not create approval, train a model, or start a paid Fleet run.
Configure the schedule only after the deployment owner has authorized the endpoints, credentials,
sample inputs, allowed changes and cadence.

## Discovery

Keep the configuration in a private local directory owned by the scheduler account, with mode
0700 on the directory and 0600 on the file. Use absolute canonical paths. Grant that account
exclusive control of the directory, its parents and the service origins. The example uses placeholders.

```json
{
  "agentsOrigin": "https://agents.example.invalid",
  "subject": "workflow-operator",
  "mcpServerId": "00000000-0000-4000-9000-000000000001",
  "ontology": "Example"
}
```

Supply `EVOLVE_AGENTS_TOKEN` through the scheduler's secret provider. The API enforces Admin and
MCP access. The subject must match the authenticated ingress. Supply `tenantId` only with trusted
tenant routing. Use a registered MCP server pinned to this Ontology and, for organizational
work, to the organization via `pinned_organization_id`. Allow the three process tools
`ontology_inspect_workflow_evidence`, `ontology_trial_workflow_graph` and
`ontology_get_workflow_graph_receipt`. Use canonical HTTPS origins without paths. Local tests
may use HTTP on 127.0.0.1 with an explicit port. Redirects are refused.

```sh
node scripts/evolve-process-cycle.mjs /private/path/cycle.json
```

With no targets this reads every authorized page, checks the release and ranks findings
across pages. Repeated cursors, duplicate workflows and more than 1,000 pages fail closed.
The output identifies workflow IDs, base revisions, generations, issue counts and priority.
Use one deployment directory and journal per identity and scope.

## Automatic isolated experiments

Add a `targets` array to the configuration. Each entry pins one workflow to its release,
revision and generation. Use independent disposable inputs with frozen assertions, for example:

```json
{
  "workflowId": "00000000-0000-4000-9000-000000000002",
  "baseRevision": 1,
  "expectedGeneration": "1",
  "release": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "cases": [
    {"name":"train-1","object":{"type":"Intake","id":"example-1"},"revision":1,"split":"train","assertions":[{"property":"state","equals":"done"}]},
    {"name":"holdout-1","object":{"type":"Intake","id":"example-2"},"revision":1,"split":"holdout","assertions":[{"property":"state","equals":"done"}]}
  ],
  "guard_candidates": [{"step":"Triage","property":"state","equals":"new"}]
}
```

Use `variants` entries with `name` and reviewed `steps` for explicit alternatives.
Case and variant names accept Unicode and internal spaces, for example `仅处理 新线索`.
Use unique, nonempty names of at most 80 UTF-16 code units without surrounding whitespace
or control characters. Reserve `baseline` and the names generated for guards (`guard0`, etc.).
Use the exact variant name in any automatic policy. Omit both
lists to try only Agents' derived contractions, such as removing duplicate actions. The
controller ranks on training cases and checks the winner against holdout. A baseline execution
failure cannot trigger publication. Keep the original entry across later ticks so the controller
can verify adoption with the original receipt and independent subsequent outcomes.

## Optional publication

Default behavior stops at a proposal. A separately authorized Foundry operator must provision
`FOUNDRY_WORKFLOW_GRAPH_POLICY` on the service and worker. See the paired Foundry
`docs/workflow-evidence.md`. After independent review of the candidate, a scheduler operator
can add the following `automatic` field to the corresponding target and provide the separate
`EVOLVE_FOUNDRY_TOKEN` for the trial actor. Omit `organization` only for a personal scope.

```json
{
  "foundryOrigin":"https://foundry.example.invalid",
  "actor":"workflow-operator",
  "organization":"process-team",
  "approvedBy":"release-reviewer",
  "variant":"guard0",
  "candidateBodyDigest":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "expiresAt":"2026-01-01T00:00:00Z"
}
```

Replace the expired example and placeholder digest with the reviewed values. The cycle checks
the actual Foundry actor and receipt before requesting publication. Foundry verifies its own
independent approver, release, generation, allowed actions, input revisions, scope and expiry.
The client cannot set the server's approver. The response must match the expected approver.
A failed response check after a write leaves an uncertain journal entry. Inspect Foundry before
continuing. The Foundry worker owns subsequent regression monitoring and any authorized rollback.
No client-side fallback publishes, rolls back, or approves on behalf of another actor.

## Durable operation and recovery

The adjacent private `evolve-process.sqlite` journal uses synchronous SQLite commits. Keep it on
one persistent local volume shared by all ticks for this scope. Do not clone or delete it to retry.
A compare-and-swap records intent before each trial or publication. A process killed after dispatch
cannot silently repeat that operation. Replacing a case, assertion or change catalog on the same
publication is refused. Preserve JSON field order for existing experiment entries. A subsequent
generation can use new reviewed inputs after the old observation period ends.

A nonzero exit indicates failed discovery, missing targets, stale inputs or a blocked operation.
Other targets can still progress. Preserve the journal. On an interrupted trial, reconcile the
original trial against Foundry receipts and the Agents audit before an operator authorizes a new
experiment. On a pending promotion, check the recorded request and receipt IDs, automatic flag,
publisher and approver against Foundry publication history. The cycle stays blocked for that
target and never retries the write. Even later outcomes for that receipt cannot identify the
original request. For a confirmed publication, a superseded generation retires the old observation
without assuming a rollback cause.
A successful command does not prove improvement. Only a followup with matching adoption,
subsequent consumption and independently judged non-fixture pairs can report `improved`.
