# `@mdn/agent-sdk` — TypeScript Pro-Code Agent SDK

Zero-dependency modern ESM TypeScript SDK for **MDN Agents** (Node 22.18+ native TypeScript execution & strict `tsc --noEmit`).

## Capabilities & Route Availability

> **Status & Truthfulness (`customer_grade: false`)**: Local SDK tests run against loopback mocks (`createLocalMockServer` / `AgentTestHarness`), not a customer-grade production cluster. See [docs/palantir-agent-stack-alignment.md](../../docs/palantir-agent-stack-alignment.md) for the exact `origin/main` vs. branch-gated route matrix and production cutover gates.

- **Authoring Primitives**: `defineAgent`, `defineTool`, `defineEffect`, `defineContextItem` with built-in JSON Schema validation and MDN `CreateAgent` / `CreateAgentVersion` / `session_interaction` serialization (emitting server-enforced `approval_required` / `blocked_tools` policy keys).
- **Control Plane Client (`MdnAgentClient`)**:
  - Agent Registry & Versioning (`origin/main`): `registerAgent`, `publishVersion`, `listVersions`, `getVersion`, `requestRelease`
  - Governed Sessions (`origin/main`, plus branch-gated extensions): `createSession`, `listSessions` (filters `origin`/`agent_version_id`/`origin_ref`/`limit` require PR #130), `sendEvent`, `streamSession` SSE with `after_seq`/`Last-Event-ID` reconnect, `submitInteraction`, `replayAtSeq`, `listContextPackets`, `listToolCalls`, `listAuditLogs`, `listRuntimeTurns` (requires PR #137 `feat/agent-stack-core-gaps`)
  - Human-in-the-Loop Approvals (`origin/main`): `listApprovals`, `decideApproval`
  - Scoped Runtime Bridge (`origin/main`): `MdnRuntimeBridgeClient` (`initialize`, `listTools`, `readContext`, `invokeDelegatedTool`, `requestSubgrant`, `publishEvents` requiring `mf_rtb_` scoped bearer tokens; automatic redirects are blocked fail-closed)
  - AIP Evals (`origin/main` + PR #140 `feat/aip-eval-platform`): `createDataset`, `addCase`, `captureCaseFromWorkflowRun`, `runEval` (`trials_per_case` and optional `agent_id` require PR #140), `compareCandidates`, `evaluateGate`, `getRunDrift`, `createJudgeProfile` (optional `endpoint` requires PR #140); branch-gated PR #140 routes: `generateCases`, `getEvalRun`, `getRunTraces`, `exportRun` (JSON/CSV), `getMetricsHistory`
  - AIP Evolve & AI FDE Proposals (`origin/main` + PR #141 `feat/aip-evolve-fleet`): `listEvolveJobs`, `getEvolveJob`, `listFdeProposals`, `getFdeProposal`, `approveFdeProposal`, `rejectFdeProposal`, `continueFdeProposal`, `recordFdeProposalApplyReceipt` (`origin/main`); branch-gated PR #141 routes: `previewEvolveBrief`, `createEvolveRun`, `listEvolveRuns`, `getEvolveRun`, `executeEvolveRun`, `getAgentGraph`, `resumeEvolveRun`, `cancelEvolveRun`
- **Third-Party Pro-Code SDK Adapters (Fail-Closed, Zero Bypass)**:
  - `@mdn/agent-sdk/adapters/claude-agent-sdk` (`createClaudeAgentSdkAdapter`)
  - `@mdn/agent-sdk/adapters/openai-agents-sdk` (`createOpenAiAgentsSdkAdapter`)
  - `@mdn/agent-sdk/adapters/google-adk` (`createGoogleAdkAdapter`)
- **Local Testing (`customer_grade: false`)**: `createLocalMockServer` & `AgentTestHarness`.

## Running Tests & Typecheck

```bash
cd sdk/typescript
node --test test/*.test.ts
tsc --noEmit -p tsconfig.json
```
