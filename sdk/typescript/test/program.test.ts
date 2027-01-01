import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { execPath } from "node:process";
import { test } from "node:test";
import {
  createClaudeAgentSdkAdapter,
  createLocalMockServer,
  MdnRuntimeBridgeClient,
} from "../src/index.ts";
import type { LocalMockServer } from "../src/testing/mock-server.ts";

async function run(server: LocalMockServer, handler: string, input: Record<string, string>) {
  const sdk = new URL("../src/index.ts", import.meta.url);
  const source = `
    import {runGovernedProgram, createClaudeAgentSdkAdapter} from ${JSON.stringify(sdk)};
    await runGovernedProgram(async ({task, step, bridge, resume, setExternalRunRef}) => {
      if (!step.session_id || !step.workflow_step_run_id) throw Error("missing identity");
      ${handler}
    });`;
  const env = {
    MDN_AGENTS_BRIDGE_TOKEN: server.bridgeToken,
    MDN_AGENTS_BRIDGE_URL: server.baseUrl + "/api/runtime-bridge",
    ...input,
  };
  const result = await new Promise<{code: number; stdout: string; stderr: string}>((resolve) => {
    execFile(execPath, ["--input-type=module", "-e", source], { env, timeout: 8000 },
      (err, stdout, stderr) => resolve({ code: err ? Number(err.code) : 0, stdout, stderr }));
  });
  assert.ok(!(result.stdout + result.stderr).includes("mf_rtb_"), "bridge token printed");
  return { ...result, events: result.stdout.trim().split("\n").filter(Boolean).map(line => JSON.parse(line)) };
}

test("program initializes the scoped bridge, reads a large task file and resumes with the decision", async () => {
  const server = await createLocalMockServer();
  const dir = mkdtempSync(tmpdir() + "/program-");
  try {
    writeFileSync(dir + "/task", "x".repeat(200_000) + "done");
    writeFileSync(dir + "/delta", JSON.stringify([{ kind: "approval_decision", decision: "rejected" }]));
    const result = await run(server, `
      if (task.length !== 200004 || !task.endsWith("done") || resume) throw Error();
      setExternalRunRef("report-17");
      const response = await bridge.readContext();
      if (step.context_packet_id !== response.structuredContent.context_packet_id) {
        throw Error("bridge packet does not match initialize");
      }
      return response.status;
    `, { MDN_AGENTS_AGENT_TASK_FILE: dir + "/task" });
    assert.equal(result.code, 0, result.stderr);
    assert.deepEqual(result.events, [
      { type: "turn.started" },
      { type: "session.started", session_id: "report-17" },
      { type: "turn.completed", final_message: "completed" },
    ]);
    const resumed = await run(server, `
      return [task, resume.externalRunRef, resume.cursor, resume.deltaEvents[0].decision].join(" ");
    `, {
      MDN_AGENTS_AGENT_TASK: "review", MDN_AGENTS_RESUME_EXTERNAL_REF: "report-17",
      MDN_AGENTS_RESUME_CURSOR: "event:2", MDN_AGENTS_RESUME_DELTA_EVENTS_FILE: dir + "/delta",
    });
    assert.equal(resumed.code, 0, resumed.stderr);
    assert.equal(resumed.events.at(-1).final_message, "review report-17 event:2 rejected");
  } finally {
    rmSync(dir, { recursive: true });
    await server.close();
  }
});

test("program stops inside the adapter on approval and needs a control-plane client only for context writes", async () => {
  const server = await createLocalMockServer({ approvalRequiredBridgeTools: ["forge_tool_file_write"] });
  try {
    const adapter = createClaudeAgentSdkAdapter({
      sessionId: "test", bridge: new MdnRuntimeBridgeClient(server), toolMap: {},
    });
    await adapter.readGovernedContext();
    await assert.rejects(adapter.submitContextItem("review", {}, 0), /control-plane client/);
    const parked = await run(server, `
      const adapter = createClaudeAgentSdkAdapter({
        bridge, sessionId: step.session_id, toolMap: {write: "forge_tool_file_write"},
      });
      await adapter.executeToolUseBlock({type: "tool_use", id: "write", name: "write", input: {}});
      throw Error("continued past approval");
    `, { MDN_AGENTS_AGENT_TASK: "write" });
    assert.equal(parked.code, 0, parked.stderr);
    assert.deepEqual(parked.events, [{ type: "turn.started" }]);
  } finally {
    await server.close();
  }
});

test("a handler can catch a replayed approval and read the decision", async () => {
  const server = await createLocalMockServer({ approvalRequiredBridgeTools: ["forge_tool_file_write"] });
  try {
    const handler = `
      try {
        await bridge.invokeDelegatedTool("forge_tool_file_write", {}, {idempotencyKey: "write-once"});
      } catch (error) {
        if (!error.message.includes("resume events")) throw error;
        return resume.deltaEvents[0].decision;
      }
      throw Error("expected approval");`;
    const input = { MDN_AGENTS_AGENT_TASK: "write" };
    const parked = await run(server, handler, input);
    assert.equal(parked.code, 0, parked.stderr);
    const resumed = await run(server, handler, {
      ...input, MDN_AGENTS_RESUME_DELTA_EVENTS: '[{"kind":"approval_decision","decision":"rejected"}]',
    });
    assert.equal(resumed.code, 0, resumed.stderr);
    assert.equal(resumed.events.at(-1).final_message, "rejected");
  } finally {
    await server.close();
  }
});

test("program masks subgrant tokens in the reference, answer and error", async () => {
  const server = await createLocalMockServer();
  try {
    const grant = `
      const child = await bridge.requestSubgrant({objective: "read"});
      setExternalRunRef(child.bridge_token.token);
      const text = JSON.stringify(child) + " mf_rtb_test-id.f00d";`;
    const input = { MDN_AGENTS_AGENT_TASK: "read" };
    const answer = await run(server, grant + "return text;", input);
    assert.equal(answer.code, 0);
    assert.equal(answer.events[1].session_id, "[REDACTED]");
    assert.match(answer.events[2].final_message, /"token":"\[REDACTED\]".* \[REDACTED\]$/);
    const failed = await run(server, grant + "throw Error(text);", input);
    assert.equal(failed.code, 1);
    assert.match(failed.stderr.trim(), /"token":"\[REDACTED\]".* \[REDACTED\]$/);
  } finally {
    await server.close();
  }
});

test("program names missing input and never prints credentials on success or failure", async () => {
  const server = await createLocalMockServer();
  try {
    const token = await run(server, "return task;", { MDN_AGENTS_BRIDGE_TOKEN: "" });
    assert.equal(token.code, 1);
    assert.match(token.stderr, /MDN_AGENTS_BRIDGE_TOKEN/);
    const missing = await run(server, "return task;", {});
    assert.equal(missing.code, 1);
    assert.match(missing.stderr, /MDN_AGENTS_AGENT_TASK/);
    const absentFile = await run(server, "return task;", { MDN_AGENTS_AGENT_TASK_FILE: "/missing-sdk-task" });
    assert.equal(absentFile.code, 1);
    assert.match(absentFile.stderr, /MDN_AGENTS_AGENT_TASK_FILE/);
    const input = { MDN_AGENTS_AGENT_TASK: "check" };
    const failure = await run(server, "throw Error(process.env.MDN_AGENTS_BRIDGE_TOKEN);", input);
    assert.equal(failure.code, 1);
    const answer = await run(server, "return process.env.MDN_AGENTS_BRIDGE_TOKEN;", input);
    assert.equal(answer.code, 0, answer.stderr);
    assert.equal(answer.events.at(-1).final_message, "[REDACTED]");
  } finally {
    await server.close();
  }
});
