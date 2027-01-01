# `@mdn/agent-sdk` — TypeScript Pro-Code Agent SDK

Zero-dependency modern ESM TypeScript SDK for **MDN Agents** (Node 22.18+ native TypeScript execution & strict `tsc --noEmit`).

## Capabilities & Route Availability

> **Status & Truthfulness (`customer_grade: false`)**: SDK unit tests use loopback mocks (`createLocalMockServer` / `AgentTestHarness`), not a customer-grade production cluster. See [docs/palantir-agent-stack-alignment.md](../../docs/palantir-agent-stack-alignment.md) for the exact `origin/main` vs. branch-gated route matrix and production cutover gates.

- **Agent definitions**: `defineAgent` declares tool names, bound MCP servers, tool rules and the typed interaction contract. It serializes them for `CreateAgent` and `CreateAgentVersion`.
- **Control Plane Client (`MdnAgentClient`)**:
  - Agent Registry & Versioning (`origin/main`): `registerAgent`, `publishVersion`, `listVersions`, `getVersion`, `requestRelease`
  - Governed Sessions (`origin/main`, plus branch-gated extensions): `createSession`, `listSessions` (filters `origin`/`agent_version_id`/`origin_ref`/`limit` require PR #130), `sendEvent`, `streamSession` SSE with `after_seq`/`Last-Event-ID` reconnect, `submitInteraction`, `replayAtSeq`, `listContextPackets`, `listToolCalls`, `listAuditLogs`, `listRuntimeTurns` (requires PR #137 `feat/agent-stack-core-gaps`)
  - Human-in-the-Loop Approvals (`origin/main`): `listApprovals`, `decideApproval`
  - Scoped Runtime Bridge (`origin/main`): `MdnRuntimeBridgeClient` (`initialize`, `listTools`, `readContext`, `invokeDelegatedTool`, `requestSubgrant`, `publishEvents` requiring `mf_rtb_` scoped bearer tokens; automatic redirects are blocked fail-closed)
  - AIP Evals (`origin/main` + PR #140 `feat/aip-eval-platform`): `createDataset`, `addCase`, `captureWorkflowRunCase`, `runEval` (`trials_per_case` and optional `agent_id` require PR #140), `compareCandidates`, `evaluateGate`, `getRunDrift`, `createJudgeProfile` (optional `endpoint` requires PR #140); branch-gated PR #140 routes: `generateCases`, `getEvalRun`, `getRunTraces`, `exportRun` (JSON/CSV), `getMetricsHistory`
  - AIP Evolve & AI FDE Proposals (`origin/main` + PR #141 `feat/aip-evolve-fleet`): `listEvolveJobs`, `getEvolveJob`, `listFdeProposals`, `getFdeProposal`, `approveFdeProposal`, `rejectFdeProposal`, `continueFdeProposal`, `recordFdeProposalApplyReceipt` (`origin/main`); branch-gated PR #141 routes: `previewEvolveBrief`, `createEvolveRun`, `listEvolveRuns`, `getEvolveRun`, `executeEvolveRun`, `getAgentGraph`, `resumeEvolveRun`, `cancelEvolveRun`
- **Third-Party Pro-Code SDK Adapters**:
  - `@mdn/agent-sdk/adapters/claude-agent-sdk` (`createClaudeAgentSdkAdapter`)
  - `@mdn/agent-sdk/adapters/openai-agents-sdk` (`createOpenAiAgentsSdkAdapter`)
  - `@mdn/agent-sdk/adapters/google-adk` (`createGoogleAdkAdapter`)
- **Local Testing (`customer_grade: false`)**: `createLocalMockServer` & `AgentTestHarness`.

## Define an agent

```ts
import { defineAgent } from "@mdn/agent-sdk";

const agent = defineAgent({
  name: "sales-deal-desk",
  provider: "deepseek",
  model: "deepseek-flash",
  systemPrompt: "Review a quote before you propose a discount.",
  tools: ["mcp.call"],
  mcpServerIds: [foundryServerId],
  approvalPolicy: { approvalRequired: ["apply_ontology_action"] },
});
await client.registerAgent(agent);
```

Agent definitions contain configuration only. `defineAgent` refuses local handlers, `inputsSchema`,
`contextItems`, `contextVariables` and `effects`.

| You need | Use |
| --- | --- |
| Custom logic | A Foundry Function that the agent calls through `mcp.call` |
| A side effect | A Foundry Action that the agent calls through `mcp.call`. Add an `approvalRequired` rule if a person must approve it. |
| Typed input from a user or an application | An event in `sessionInteraction` ([contract](../../docs/agent-session-interactions.md)) |
| Business data | A Foundry query through `mcp.call` |

A tool rule names a built-in tool or an MCP tool. The server refuses a definition with a tool or a
key that it does not use.

## Run a local program in a delegated workflow

Use Node 22.18+ and put this repository’s SDK under `/opt/mdn/sdk`.
Save this executable on the worker as `/opt/mdn/bin/packet.mjs`.

```js
#!/usr/bin/env node
import { runGovernedProgram } from "/opt/mdn/sdk/typescript/src/index.ts";

await runGovernedProgram(async ({ bridge, step, resume, setExternalRunRef }) => {
  if (resume) return JSON.stringify(resume.deltaEvents);
  setExternalRunRef(step.workflow_step_run_id);
  const packet = await bridge.readContext();
  return String(packet.structuredContent.context_packet_id);
});
```

Set the operator list on the API and each worker.

```sh
export MDN_AGENTS_SDK_PROGRAMS=/opt/mdn/bin/packet.mjs
```

Use a colon between absolute paths. An empty list disables all programs.
List the program itself. **Never list a shell or an interpreter.** Profile authors
can choose arguments. Only list trusted programs that handle those arguments safely.
Keep the files and their parent directories under operator control. To supply a key
or setting, list a dedicated launcher that loads it and starts the fixed program.

Create the profile with `POST /api/agent-runtime-profiles`.

```json
{
  "name": "packet-reader",
  "runtime_type": "sdk_program",
  "command": "/opt/mdn/bin/packet.mjs",
  "env": {},
  "status": "enabled"
}
```

Bind its ID as `runtime_profile_id` on the agent version. The session uses the
environment binding first, then the handoff binding, then the agent version.
Use that agent’s ID in `POST /api/workflow-definitions`.

```json
{
  "name": "Read a packet",
  "entrypoint": "read-packet",
  "default_agent_id": "<agent-id>",
  "execution_strategy": "delegated_runtime",
  "runtime_adapter": "sdk_program",
  "release_state": "released"
}
```

Pass the returned definition `id` as `workflow_definition_id` in `POST /api/workflow-runs`.
The worker checks the exact command and empty profile environment at each start.
Each attempt lasts at most 900 seconds. The handler receives `task`, `step`, `bridge` and optional `resume`.
Return a non-empty string. Reserve stdout for SDK events. Keep credentials out of logs.
If you write JSONL yourself, end with a `turn.completed` event whose `final_message` is a nonblank string.
The program exits immediately, so finish cleanup before returning the answer or calling a tool that may need approval.

Call `setExternalRunRef` before a tool call if you need a resume reference.
On `approval_required` the program exits successfully and the step waits.
After approval or rejection the worker starts the program again.
Read the decision and result from the resume events. Do not repeat the call on resume.
By default, the bridge counts two identical tool calls separately.
For safe retries, use a stable `idempotencyKey` (`idempotency_key` on the wire) from the first call onward.
With the same bridge token, you can instead supply and reuse your own `rpcId`.
Pass the bridge and session ID to an SDK adapter. Only `submitContextItem` needs a
separate control-plane client. The worker supplies no such client.

Bridge tool calls follow the grant, approval policy and audit trail. The program
runs as the worker user. Its own code can access files and services outside the
bridge. MDN-Agents cannot verify which model it uses.

## Test an agent locally

`AgentTestHarness` runs tool calls against local stand-ins, under the tool list and the tool rules
that the definition publishes. The server also applies tenant policy, TaskGrants and MCP allowlists.

```ts
import { AgentTestHarness } from "@mdn/agent-sdk";

const harness = new AgentTestHarness(agent, [{
  name: "mcp.call",
  inputSchema: { type: "object", required: ["server", "tool"] },
  handler: ({ tool }) => ({ tool: tool ?? null }),
}]);
const call = await harness.invokeTool("mcp.call", { server: "crm", tool: "apply_ontology_action" });
// call.status === "approval_required"
```

## Running Tests & Typecheck

```bash
cd sdk/typescript
node --test test/*.test.ts
tsc --noEmit -p tsconfig.json
```

## Review a process before choosing an Evolve adapter

Start with an observed process and an allowed change catalog. No training endpoint is required.
The controller groups failures by issue and ranks them by count.
It offers only changes that address those issues and satisfy the objective.
Each catalog revision identifies an immutable candidate, including its change and parent.
A model swap can use an existing model. Set `requiresTraining` for any change that needs a fit.
The controller never starts a job, grants approval or publishes a revision.

```ts
import { readWorkflowEvaluation, reviewProcess } from "@mdn/agent-sdk";

const scope = { owner, ontology, workflowId: agentId, evaluator: gradingPolicyId };
const baseline = await readWorkflowEvaluation(client, baselineRunId, scope);
const candidate = await readWorkflowEvaluation(client, candidateRunId, scope);
const decision = reviewProcess({
  objective: {
    ...scope, baseRevision: baseline.revision, proposer,
    allowedKinds: ["agent", "workflow"], allowTraining: false,
  },
  baseline, candidate,
  catalog: [{
    issue: "final_answer", kind: "agent", revision: candidate.revision,
    change: "Include the return receipt in the reply", requiresTraining: false,
  }],
});
```

Omit the candidate to diagnose before running trials. For an Agent Eval, use the agent ID as the workflow ID.
For a Foundry workflow Eval, supply the workflow ID and use a pinned revision without inline edits.
The reader calls `getEvalRun` and hashes the recorded inputs, expectations and grading policies.
Foundry comparisons require the same MCP server and base revision. Conflicting target aliases fail validation.
Each case must contain all numbered trials from that run and dataset. The SDK averages their scores.
Missing, duplicated, blocked or unsafe trials invalidate the readback.
A failed run with fully graded cases can supply a baseline. Incomplete, blocked or unsafe cases stop the review.
Eval readbacks remain replay evidence. A higher fixture score alone can only yield `replay_only`.

For observed executions, use a trusted reader for each `ProcessRun`.
Set `caseId` to the paired test identity and `sourceId` to a stable identity of its underlying evidence.
Keep the evaluator identity and rubric fixed. Scores range from zero to one, with higher scores preferred.
Report an issue on each failing case. The comparison requires a resolved issue, a higher mean and no case regression.
Use distinct chronological adoption and next-run receipts from the publication and execution authorities.
Supply the approved receipt as `adoption` and paired subsequent observations as `followup`.
The next run must consume the approved revision. Reused sources or snapshots yield `replay_only`.
An independent comparison can report `improved` or `not_improved`.

The SDK checks consistency of supplied evidence. It cannot authenticate a caller's assertions about
scope, actors, time, source independence, or publication. Resolve those fields from authorized systems.
Never treat a client result as an execution grant or a substitute for server verification.
