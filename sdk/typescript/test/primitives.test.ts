import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  AgentTestHarness,
  MdnBridgePolicyError,
  MdnValidationError,
  defineAgent,
  validateJsonSchema,
  type DefineAgentOptions,
  type LocalTool,
} from "../src/index.ts";
import { BUILT_IN_TOOLS } from "../src/testing/harness.ts";
import contract from "../../../contracts/agent-tools/mdn-built-in-tools-v1.json" with { type: "json" };

const MCP_SERVER_ID = "44444444-4444-4444-8444-444444444444";

function dealDesk(overrides: Partial<DefineAgentOptions> = {}) {
  return defineAgent({
    name: "sales-deal-desk",
    provider: "deepseek",
    model: "deepseek-flash",
    systemPrompt: "You assist with governed deal desk reviews.",
    tools: ["mcp.call", "semantic_object.fetch"],
    mcpServerIds: [MCP_SERVER_ID],
    approvalPolicy: {
      approvalRequired: ["apply_ontology_action"],
      blockedTools: ["shell.exec"],
    },
    sessionInteraction: {
      states: ["waiting", "review"],
      initial_state: "waiting",
      context_types: {
        adjustment: {
          type: "object",
          required: ["amount", "reason"],
          properties: {
            amount: { type: "number", exclusiveMinimum: 0 },
            reason: { type: "string", minLength: 1 },
          },
          additionalProperties: false,
        },
      },
      events: {
        "quote.adjust": { from: ["waiting"], to: "review", context_type: "adjustment" },
      },
    },
    ...overrides,
  });
}

const foundry: LocalTool = {
  name: "mcp.call",
  inputSchema: {
    type: "object",
    required: ["server", "tool"],
    properties: { server: { type: "string" }, tool: { type: "string" }, args: { type: "object" } },
  },
  handler: ({ tool, args }) => ({ tool: tool ?? null, args: args ?? null }),
};

describe("defineAgent", () => {
  it("publishes only settings that the server uses", () => {
    const agent = dealDesk();
    const created = agent.toCreateAgentPayload();
    assert.deepEqual(created.tools, ["mcp.call", "semantic_object.fetch"]);
    assert.deepEqual(created.mcp_server_ids, [MCP_SERVER_ID]);
    assert.deepEqual(created.runtime_config, { session_interaction: agent.sessionInteraction });
    assert.deepEqual(created.tool_policy, {
      approval_required: ["apply_ontology_action"],
      blocked_tools: ["shell.exec"],
    });

    const version = agent.toCreateVersionPayload({ model: "deepseek-chat" });
    assert.equal(version.model, "deepseek-chat");
    assert.deepEqual(version.runtime_config, created.runtime_config);
    assert.deepEqual(version.approval_policy, created.tool_policy);
  });

  it("isolates each payload, including nested policy and runtime values", () => {
    const agent = dealDesk({
      skillIds: ["review"], workflowPackIds: ["sales"],
      semanticScopes: { groups: ["sales"] },
      remoteComputerProfile: { limits: { files: 1 } },
      approvalPolicy: { approvalRequired: [{ tool: "mcp.call", risk: "high" }] },
    });
    const created = agent.toCreateAgentPayload();
    const version = agent.toCreateVersionPayload();
    const original = structuredClone({ created, version });
    created.tools!.push("file.write");
    version.mcp_server_ids!.pop();
    created.skill_ids!.pop();
    version.workflow_pack_ids!.push("changed");
    (created.semantic_scopes!["groups"] as string[]).pop();
    (version.remote_computer_profile!["limits"] as { files: number }).files = 2;
    (created.runtime_config!["session_interaction"] as { states: string[] }).states.pop();
    (version.approval_policy!["approval_required"] as { risk: string }[])[0]!.risk = "low";
    assert.deepEqual(agent.toCreateAgentPayload(), original.created);
    assert.deepEqual(agent.toCreateVersionPayload(), original.version);
    assert.deepEqual(agent.approvalPolicy, original.created.tool_policy);
    assert.deepEqual(agent.sessionInteraction, original.created.runtime_config!["session_interaction"]);
  });

  it("validates the interaction contract in the published runtime configuration", () => {
    const runtimeConfig = dealDesk().toCreateAgentPayload().runtime_config!;
    const agent = dealDesk({ sessionInteraction: undefined, runtimeConfig });
    const harness = new AgentTestHarness(agent);
    harness.validateInteraction("quote.adjust", { amount: 750, reason: "Approved tier" });
    assert.throws(
      () => harness.validateInteraction("quote.adjust", { amount: -5, reason: "bad" }),
      MdnValidationError,
    );
  });

  it("refuses a local handler and says where the logic belongs", () => {
    const lookupOrder = { name: "lookup_order", inputSchema: {}, handler: () => ({}) };
    assert.throws(
      () => dealDesk({ tools: [lookupOrder] as unknown as string[] }),
      (err: unknown) =>
        err instanceof MdnValidationError &&
        /lookup_order/.test(err.message) &&
        /Foundry Function/.test(err.message),
    );
  });

  it("refuses declarations that the server does not run", () => {
    for (const option of ["inputsSchema", "contextVariables", "contextItems", "effects"]) {
      assert.throws(
        () => dealDesk({ [option]: {} } as Partial<DefineAgentOptions>),
        (err: unknown) => err instanceof MdnValidationError && err.message.includes(option),
        option,
      );
    }
  });

  it("refuses the runtime keys that earlier versions of the SDK wrote for them", () => {
    for (const key of ["inputs_schema", "context_items", "effects"]) {
      const refused = (err: unknown) =>
        err instanceof MdnValidationError && err.message.includes(key);
      const runtimeConfig = { [key]: { type: "object" } };
      assert.throws(() => dealDesk({ runtimeConfig }), refused, key);
      assert.throws(
        () => dealDesk().toCreateVersionPayload({ runtime_config: runtimeConfig }),
        refused,
        key,
      );
    }
    // The server checks any other key.
    const agent = dealDesk({ runtimeConfig: { execution_lane: "read" } });
    assert.equal(agent.toCreateAgentPayload().runtime_config?.["execution_lane"], "read");
  });

  it("keeps wire-format policy keys and an explicit empty allowlist", () => {
    const policy = (approvalPolicy: DefineAgentOptions["approvalPolicy"]) =>
      dealDesk({ approvalPolicy }).toCreateAgentPayload().tool_policy;

    assert.deepEqual(policy({ blocked_tools: ["shell.exec"], approval_required: ["file.write"] }), {
      blocked_tools: ["shell.exec"],
      approval_required: ["file.write"],
    });
    assert.deepEqual(policy({ approvalRequired: [{ tool: "file.write", risk: "high" }] }), {
      blocked_tools: [],
      approval_required: [{ tool: "file.write", risk: "high" }],
    });
    // An empty allowlist denies every tool. It must not disappear.
    assert.deepEqual(policy({ allowedTools: [] })?.["allowed_tools"], []);
    // The server refuses a key that it does not use, so the SDK must not hide one.
    assert.equal(policy({ requireFourEyes: true })?.["requireFourEyes"], true);
  });
});

describe("AgentTestHarness", () => {
  it("uses the MCP tool approval when both it and mcp.call have a rule", async () => {
    const agent = dealDesk({
      approvalPolicy: { approvalRequired: ["mcp.call", { tool: "apply_ontology_action", risk: "high" }] },
    });
    const harness = new AgentTestHarness(agent, [foundry]);
    const write = { server: "crm", tool: "apply_ontology_action" };
    const read = { server: "crm", tool: "query_ontology" };
    assert.equal((await harness.invokeTool("mcp.call", write)).status, "approval_required");
    harness.grantApprovalFor(write.tool);
    assert.equal((await harness.invokeTool("mcp.call", write)).status, "completed");
    assert.equal((await harness.invokeTool("mcp.call", read)).status, "approval_required");

    const outer = new AgentTestHarness(agent, [foundry]);
    outer.grantApprovalFor("mcp.call");
    assert.equal((await outer.invokeTool("mcp.call", write)).status, "approval_required");
    assert.equal((await outer.invokeTool("mcp.call", read)).status, "completed");
  });

  it("runs stand-ins under the approval policy of the agent", async () => {
    const harness = new AgentTestHarness(dealDesk(), [foundry]);

    const read = await harness.invokeTool("mcp.call", { server: "crm", tool: "query_ontology" });
    assert.equal(read.status, "completed");
    assert.deepEqual(read.output, { tool: "query_ontology", args: null });

    const write = { server: "crm", tool: "apply_ontology_action", args: { percent: 15 } };
    assert.equal((await harness.invokeTool("mcp.call", write)).status, "approval_required");
    harness.grantApprovalFor("apply_ontology_action");
    assert.equal((await harness.invokeTool("mcp.call", write)).status, "completed");

    await assert.rejects(() => harness.invokeTool("mcp.call", { server: "crm" }), MdnValidationError);
    await assert.rejects(() => harness.invokeTool("shell.exec", {}), MdnBridgePolicyError);
    assert.deepEqual(
      harness.invocations.map((call) => call.status),
      ["completed", "approval_required", "completed", "denied"],
    );
  });

  it("refuses tools that the agent does not list and calls without a stand-in", async () => {
    const harness = new AgentTestHarness(dealDesk(), [foundry]);
    await assert.rejects(() => harness.invokeTool("file.write", {}), MdnBridgePolicyError);
    await assert.rejects(() => harness.invokeTool("semantic_object.fetch", {}), MdnValidationError);
    assert.throws(
      () => new AgentTestHarness(dealDesk({ tools: ["file.read"] }), [foundry]),
      MdnValidationError,
    );
  });

  it("applies an allowlist to tools and to MCP tools", async () => {
    const call = (allowedTools: string[], tool: string) =>
      new AgentTestHarness(dealDesk({ approvalPolicy: { allowedTools } }), [foundry]).invokeTool(
        "mcp.call",
        { server: "crm", tool },
      );

    await assert.rejects(() => call(["semantic_object.fetch"], "query_ontology"), MdnBridgePolicyError);
    // `mcp.call` alone allows every MCP tool. An MCP tool name narrows the list to such names.
    assert.equal((await call(["mcp.call"], "apply_ontology_action")).status, "completed");
    // A built-in tool that the agent does not have is still not an MCP tool.
    assert.equal((await call(["mcp.call", "sql.query"], "apply_ontology_action")).status, "completed");
    assert.equal((await call(["mcp.call", "query_ontology"], "query_ontology")).status, "completed");
    await assert.rejects(
      () => call(["mcp.call", "query_ontology"], "apply_ontology_action"),
      MdnBridgePolicyError,
    );
  });

  it("knows the built-in tools of the server", () => {
    assert.deepEqual([...BUILT_IN_TOOLS].sort(), contract.tools);
  });

  it("checks the typed input of a declared event", () => {
    const harness = new AgentTestHarness(dealDesk());
    harness.validateInteraction("quote.adjust", { amount: 900, reason: "Volume discount" });
    assert.throws(
      () => harness.validateInteraction("quote.adjust", { amount: -10, reason: "Invalid" }),
      MdnValidationError,
    );
    assert.throws(() => harness.validateInteraction("quote.close", {}), MdnValidationError);
  });
});

describe("validateJsonSchema", () => {
  it("ignores inherited keys and applies additionalProperties without properties", () => {
    assert.ok(validateJsonSchema({ type: "object", required: ["toString"] }, {}).length > 0);
    assert.ok(
      validateJsonSchema({ type: "object", additionalProperties: false }, { extra: 1 }).length > 0,
    );
  });
});
