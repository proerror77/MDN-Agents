import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  MdnAgentClient,
  MdnBridgePolicyError,
  createClaudeAgentSdkAdapter,
  createGoogleAdkAdapter,
  createLocalMockServer,
  createOpenAiAgentsSdkAdapter,
  type GovernedApprovalSuspended,
  type JsonObject,
} from "../src/index.ts";

describe("Third-party Pro-Code SDK adapters (fail-closed, zero bypass)", () => {
  it("routes Claude Agent SDK, OpenAI Agents SDK, and Google ADK loops strictly through MDN Runtime Bridge", async () => {
    const server = await createLocalMockServer({
      approvalRequiredBridgeTools: ["forge_tool_file_write"],
    });

    try {
      const client = new MdnAgentClient({
        baseUrl: server.baseUrl,
        bridgeToken: server.bridgeToken,
        subject: "adapter-runner",
        roles: ["admin"],
      });
      const agent = await client.registerAgent({
        name: "external-loop-agent",
        model: "claude-sonnet-4-5",
      });
      const session = await client.createSession({
        agent_id: agent.id,
        title: "Governed External SDK Session",
      });
      const bridge = client.forRuntimeBridge(server.bridgeToken);
      const suspendedApprovals: GovernedApprovalSuspended[] = [];

      const sharedConfig = {
        client,
        sessionId: session.id,
        bridge,
        externalRunRef: "ext-run-42",
        toolMap: {
          fetch_customer: "forge_semantic_fetch",
          write_report: "forge_tool_file_write",
        },
        onApprovalRequired: (ev: GovernedApprovalSuspended) => {
          suspendedApprovals.push(ev);
        },
      };

      // Rejects forbidden nested harness mapping at construction time
      assert.throws(
        () =>
          createClaudeAgentSdkAdapter({
            ...sharedConfig,
            toolMap: { run_cli: "agent_cli.exec" },
          }),
        MdnBridgePolicyError,
      );

      // --- 1. Claude Agent SDK Adapter ---
      const claude = createClaudeAgentSdkAdapter(sharedConfig);
      const allowRes = await claude.canUseTool("fetch_customer", {
        object_id: "cust-1",
        session_id: "spoofed-session",
        task_grant_id: "spoofed-grant",
      });
      assert.equal(allowRes.behavior, "allow");
      if (allowRes.behavior === "allow") {
        assert.equal("session_id" in allowRes.updatedInput, false);
        assert.equal("task_grant_id" in allowRes.updatedInput, false);
        assert.equal(allowRes.updatedInput["object_id"], "cust-1");
      }

      const denyRes = await claude.canUseTool("unmapped_shell", { cmd: "id" });
      assert.equal(denyRes.behavior, "deny");

      const claudeOk = await claude.executeToolUseBlock({
        type: "tool_use",
        id: "toolu_1",
        name: "fetch_customer",
        input: { object_id: "cust-1", tenant_id: "spoofed-tenant" },
      });
      assert.equal(claudeOk.outcome.ok, true);
      assert.equal(claudeOk.block.is_error, false);
      assert.equal(
        (claudeOk.outcome.output as Record<string, unknown>)["echoed_args"] &&
          "tenant_id" in ((claudeOk.outcome.output as Record<string, Record<string, unknown>>)["echoed_args"] ?? {}),
        false,
        "authoritative tenant_id must be stripped before bridge dispatch",
      );

      const claudeApproval = await claude.executeToolUseBlock({
        type: "tool_use",
        id: "toolu_2",
        name: "write_report",
        input: { path: "report.md", content: "hello" },
      });
      assert.equal(claudeApproval.outcome.suspendedForApproval, true);
      assert.equal(claudeApproval.block.action_directive, "suspend_and_await_resume");
      assert.ok(claudeApproval.block.approval_id);

      await assert.rejects(
        () =>
          claude.executeToolUseBlock({
            type: "tool_use",
            id: "toolu_bad",
            name: "shell.exec",
            input: {},
          }),
        MdnBridgePolicyError,
      );

      await claude.onStreamEvent({ type: "system", session_id: "claude-s-1" });
      await claude.onStreamEvent({ type: "result", result: "completed" });
      await claude.submitContextItem("quote.adjust", { amount: 500, reason: "Claude" }, 0);

      // --- 2. OpenAI Agents SDK Adapter ---
      const openai = createOpenAiAgentsSdkAdapter(sharedConfig);
      assert.throws(
        () =>
          openai.toFunctionTools([
            { name: "unregistered_tool", description: "bad", parameters: { type: "object" } },
          ]),
        MdnBridgePolicyError,
      );

      const [fetchFn, writeFn] = openai.toFunctionTools([
        { name: "fetch_customer", description: "Fetch customer", parameters: { type: "object" } },
        { name: "write_report", description: "Write report", parameters: { type: "object" } },
      ]);
      const fnOutput = await fetchFn!.invoke(
        { callId: "call_1" },
        JSON.stringify({ object_id: "cust-2", session_id: "spoof" }),
      );
      assert.match(fnOutput, /cust-2/);
      assert.doesNotMatch(fnOutput, /spoof/);

      const writeOutput = await writeFn!.invoke(
        { callId: "call_2" },
        { path: "summary.md", content: "draft" },
      );
      assert.match(writeOutput, /suspend_and_await_resume/);

      const hooks = openai.createRunHooks();
      await hooks.onAgentStart({ agentName: "triage", turn: 1 });
      await hooks.onAgentEnd({ agentName: "triage", output: "done" });

      // --- 3. Google ADK Adapter ---
      const adk = createGoogleAdkAdapter(sharedConfig);
      const adkTools = adk.createTools([
        { name: "fetch_customer", description: "Fetch customer", parameters: { type: "object" } },
        { name: "write_report", description: "Write report", parameters: { type: "object" } },
      ]);
      const adkRead = await adkTools[0]!.runAsync({
        args: { object_id: "cust-3", workflow_run_id: "spoof-wf" },
        toolContext: { invocationId: "inv-1" },
      });
      assert.equal(adkRead["status"], "completed");

      const adkWrite = await adkTools[1]!.runAsync({
        args: { path: "adk.md", content: "proposal" },
        toolContext: { invocationId: "inv-2" },
      });
      assert.equal(adkWrite["status"], "approval_required");
      assert.equal(adkWrite["action_directive"], "suspend_and_await_resume");

      const callbacks = adk.createCallbacks();
      const deniedBefore = await callbacks.beforeToolCallback({
        toolName: "bypass_local_fs",
        args: {},
      });
      assert.equal(deniedBefore?.["status"], "denied");

      const allowedArgs: JsonObject = {
        object_id: "cust-4",
        task_grant_id: "spoofed",
        args: { query: "active_deals", session_id: "nested-spoof" },
      };
      const allowedBefore = await callbacks.beforeToolCallback({
        toolName: "fetch_customer",
        args: allowedArgs,
      });
      assert.equal(allowedBefore, undefined);
      assert.equal("task_grant_id" in allowedArgs, false);
      assert.equal("session_id" in (allowedArgs["args"] as JsonObject), false);
      assert.equal((allowedArgs["args"] as JsonObject)["query"], "active_deals");

      // Prototype-pollution payload cannot smuggle authoritative override keys past ADK beforeToolCallback.
      const protoArgs = JSON.parse(
        '{"__proto__":{"tenant_id":"victim-tenant","session_id":"victim-session"},"tenant_id":"victim-tenant","session_id":"victim-session","query":"ok"}',
      ) as JsonObject;
      const protoBefore = await callbacks.beforeToolCallback({
        toolName: "fetch_customer",
        args: protoArgs,
      });
      assert.equal(protoBefore, undefined);
      assert.equal(Object.hasOwn(protoArgs, "tenant_id"), false);
      assert.equal(Object.hasOwn(protoArgs, "session_id"), false);
      assert.equal(Object.hasOwn(protoArgs, "__proto__"), false);
      assert.equal(protoArgs["query"], "ok");

      await callbacks.beforeModelCallback({ agentName: "adk-agent", invocationId: "inv-1" });
      await callbacks.afterAgentCallback({
        agentName: "adk-agent",
        invocationId: "inv-1",
        finalOutput: "complete",
      });

      const ctx = await adk.readGovernedContext();
      assert.ok(ctx);

      // All three adapters triggered HITL suspension cleanly
      assert.equal(suspendedApprovals.length, 3);
      const events = await client.listEvents(session.id);
      assert.ok(events.some((e) => e.event_type === "runtime.turn.started"));
      assert.ok(events.some((e) => e.event_type === "runtime.turn.completed"));
      assert.ok(events.some((e) => e.event_type === "session.interaction.accepted"));
    } finally {
      await server.close();
    }
  });
});
