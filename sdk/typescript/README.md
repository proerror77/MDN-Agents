# `@mdn/agent-sdk` — TypeScript Pro-Code Agent SDK

Zero-dependency modern ESM TypeScript SDK for **MDN Agents** (Node 22.18+ native TypeScript execution & strict `tsc --noEmit`).

## Capabilities

- **Authoring Primitives**: `defineAgent`, `defineTool`, `defineEffect`, `defineContextItem` with built-in JSON Schema validation and MDN `CreateAgent` / `CreateAgentVersion` / `session_interaction` serialization.
- **Control Plane Client (`MdnAgentClient`)**:
  - Agent Registry & Versioning (`registerAgent`, `publishVersion`, `listVersions`, `getVersion`, `requestRelease`)
  - Governed Sessions (`createSession`, `listSessions` with `origin`/`agent_version_id`/`limit`, `sendEvent`, `streamSession` SSE with `after_seq`/`Last-Event-ID` reconnect, `submitInteraction`, `replayAtSeq`, `listContextPackets`, `listToolCalls`, `listAuditLogs`)
  - Human-in-the-Loop Approvals (`listApprovals`, `decideApproval`)
  - Scoped Runtime Bridge (`MdnRuntimeBridgeClient`: `initialize`, `listTools`, `readContext`, `invokeDelegatedTool`, `requestSubgrant`, `publishEvents` requiring `mf_rtb_` scoped bearer tokens)
  - AIP Evals (`createDataset`, `addCase`, `generateCases`, `runEval` with `trials_per_case` / `execution_mode`, `getEvalRun`, `compareCandidates`, `getRunTraces`, `exportRun` JSON/CSV, `getMetricsHistory`, `evaluateGate`, `getRunDrift`)
  - AIP Evolve Fleet & Jobs (`previewEvolveBrief`, `createEvolveRun`, `executeEvolveRun`, `getAgentGraph`, `resumeEvolveRun`, `cancelEvolveRun`, `listEvolveJobs`, `approveFdeProposal`, `rejectFdeProposal`, `recordFdeProposalApplyReceipt`)
- **Third-Party Pro-Code SDK Adapters (Fail-Closed, Zero Bypass)**:
  - `@mdn/agent-sdk/adapters/claude-agent-sdk` (`createClaudeAgentSdkAdapter`)
  - `@mdn/agent-sdk/adapters/openai-agents-sdk` (`createOpenAiAgentsSdkAdapter`)
  - `@mdn/agent-sdk/adapters/google-adk` (`createGoogleAdkAdapter`)
- **Local Testing**: `createLocalMockServer` & `AgentTestHarness`.

## Running Tests & Typecheck

```bash
cd sdk/typescript
node --test test/*.test.ts
tsc --noEmit -p tsconfig.json
```
