import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  AgentTestHarness,
  MdnAgentClient,
  MdnAgentError,
  MdnBridgePolicyError,
  MdnValidationError,
  defineAgent,
  defineTool,
} from "../src/index.ts";

describe("Error handling, abort signals, drift, and harness server helper", () => {
  it("handles HTTP 404/401/403 errors, SSE abort, drift, cancel, reject, and apply-receipt", async () => {
    const agent = defineAgent({
      name: "edge-case-agent",
      model: "deepseek-flash",
      systemPrompt: "Edge-case testing agent",
      tools: [
        defineTool({
          name: "file.read",
          description: "Read file",
          riskLevel: "low",
          inputSchema: { type: "object", required: ["path"], properties: { path: { type: "string" } } },
          handler: ({ path }) => ({ path, content: "ok" }),
        }),
      ],
    });

    const { server, client, close } = await AgentTestHarness.withLocalServer(agent, {
      deniedBridgeTools: ["forge_tool_shell_exec"],
    });

    try {
      // 404 error parsing
      await assert.rejects(
        () => client.getSession("00000000-0000-4000-8000-000000000999"),
        (err: unknown) => err instanceof MdnAgentError && err.status === 404 && !err.retryable,
      );

      // Invalid URL rejected client-side
      assert.throws(() => new MdnAgentClient({ baseUrl: "not-a-url" }), MdnValidationError);

      // Denied bridge tool surfaces MdnBridgePolicyError / isError=true
      const deniedRes = await client.invokeDelegatedTool("forge_tool_shell_exec", { cmd: "ls" });
      assert.equal(deniedRes.isError, true);
      assert.equal(deniedRes.status, "denied");

      // Invalid bridge token fails closed with 401
      const badBridge = client.forRuntimeBridge("mf_rtb_wrong_secret");
      await assert.rejects(
        () => badBridge.listTools(),
        (err: unknown) => err instanceof MdnBridgePolicyError && err.status === 401,
      );

      // Agent version single lookup
      const created = await client.registerAgent(agent);
      const v1 = await client.getVersion(created.id, 1);
      assert.equal(v1.version, 1);

      // SSE AbortSignal stops streaming immediately
      const session = await client.createSession({ agent_id: created.id, message: "hello" });
      server.appendSessionEvent(session.id, "agent.message", { text: "world" });
      const abortController = new AbortController();
      const seen: number[] = [];
      for await (const ev of client.streamSession(session.id, {
        afterSeq: 0,
        signal: abortController.signal,
      })) {
        seen.push(ev.seq);
        abortController.abort();
      }
      assert.deepEqual(seen, [1]);

      // Eval drift endpoint
      const ds = await client.createDataset({ name: "drift-ds" });
      const run = await client.runEval(ds.id, { agent_id: created.id });
      const drift = await client.getRunDrift(run.id);
      assert.equal(drift.status, "stable");

      // Evolve cancel + FDE reject + stale_base apply-receipt
      const evolveRun = await client.createEvolveRun({
        target: {
          mcp_server_id: "55555555-5555-4555-8555-555555555555",
          workflow_id: "66666666-6666-4666-8666-666666666666",
          base_revision: "1",
        },
        goal: { kind: "reduce_latency", text: "Cut latency" },
        validation: { kind: "representative_cases", count: 5 },
        limits: {
          allowed_models: [{ provider: "deepseek", name: "deepseek-flash" }],
          max_iterations: 2,
          max_cases: 5,
          max_spend_usd: 2,
        },
      });
      const cancelled = await client.cancelEvolveRun(evolveRun.id, { reason: "No longer needed" });
      assert.equal(cancelled.status, "cancelled");

      const prop = server.seedFdeProposal({ created_by: "alice" });
      const rejected = await client.rejectFdeProposal(prop.id, { reason: "Needs more holdout cases" });
      assert.equal(rejected.status, "rejected");

      const prop2 = server.seedFdeProposal({ created_by: "alice", status: "approved" });
      const staleReceipt = await client.recordFdeProposalApplyReceipt(prop2.id, {
        outcome: "execution_failed",
        failure_reason: "stale_base",
        workflow_id: "66666666-6666-4666-8666-666666666666",
        base_revision: "1",
      });
      assert.equal(staleReceipt.status, "execution_failed");
    } finally {
      await close();
    }
  });
});
