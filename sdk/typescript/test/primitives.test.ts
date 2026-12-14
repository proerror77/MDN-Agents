import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  AgentTestHarness,
  MdnBridgePolicyError,
  MdnValidationError,
  defineAgent,
  defineContextItem,
  defineEffect,
  defineTool,
  validateJsonSchema,
} from "../src/index.ts";

describe("Pro-Code authoring primitives", () => {
  it("validates tools, effects, context items, and agent specs cleanly", async () => {
    const fetchAccount = defineTool({
      name: "crm.account.fetch",
      description: "Read a CRM account summary",
      riskLevel: "low",
      inputSchema: {
        type: "object",
        required: ["account_id"],
        properties: {
          account_id: { type: "string", minLength: 3 },
        },
        additionalProperties: false,
      },
      handler: ({ account_id }) => ({ account_id, tier: "enterprise" }),
    });

    const applyDiscount = defineEffect({
      name: "crm.quote.apply_discount",
      description: "Apply a negotiated discount via Ontology action",
      targetKind: "ontology_action",
      riskLevel: "high",
      inputSchema: {
        type: "object",
        required: ["quote_id", "percent"],
        properties: {
          quote_id: { type: "string", minLength: 1 },
          percent: { type: "number", exclusiveMinimum: 0, maximum: 50 },
        },
        additionalProperties: false,
      },
      handler: ({ quote_id, percent }) => ({ quote_id, percent, status: "applied" }),
    });

    const quoteAdjustment = defineContextItem({
      name: "adjustment",
      description: "Operator-supplied quote adjustment",
      source: "session_interaction",
      required: true,
      schema: {
        type: "object",
        required: ["amount", "reason"],
        properties: {
          amount: { type: "number", exclusiveMinimum: 0 },
          reason: { type: "string", minLength: 1 },
        },
        additionalProperties: false,
      },
    });

    const agent = defineAgent({
      name: "sales-deal-desk",
      role: "specialist",
      runtimeProfileId: "33333333-3333-4333-8333-333333333333",
      provider: "deepseek",
      model: "deepseek-flash",
      systemPrompt: "You assist with governed deal desk reviews.",
      inputsSchema: {
        type: "object",
        required: ["opportunity_id"],
        properties: { opportunity_id: { type: "string", minLength: 2 } },
        additionalProperties: false,
      },
      contextVariables: { adjustment: quoteAdjustment },
      tools: [fetchAccount],
      effects: [applyDiscount],
      mcpServerIds: ["44444444-4444-4444-8444-444444444444"],
      semanticScopes: { ontology: "OperationForge", object_types: ["Opportunity"] },
      approvalPolicy: {
        blockedTools: ["shell.exec"],
        requireFourEyes: true,
      },
      sessionInteraction: {
        states: ["waiting", "review"],
        initial_state: "waiting",
        context_types: { adjustment: quoteAdjustment.schema },
        events: {
          "quote.adjust": { from: ["waiting"], to: "review", context_type: "adjustment" },
        },
      },
    });

    const createPayload = agent.toCreateAgentPayload();
    assert.equal(createPayload.name, "sales-deal-desk");
    assert.equal(createPayload.agent_role, "specialist");
    assert.equal(createPayload.model, "deepseek-flash");
    assert.deepEqual(createPayload.tools, ["crm.account.fetch"]);
    assert.deepEqual(createPayload.mcp_server_ids, ["44444444-4444-4444-8444-444444444444"]);
    assert.ok(Array.isArray(createPayload.tool_policy?.["approval_required"]));
    assert.ok(
      (createPayload.tool_policy?.["approval_required"] as string[]).includes(
        "crm.quote.apply_discount",
      ),
    );
    assert.equal(createPayload.tool_policy?.["require_approval_for"], undefined);
    assert.deepEqual(createPayload.tool_policy?.["blocked_tools"], ["shell.exec"]);

    // Snake-case blocked_tools is preserved without being overwritten by absent camelCase blockedTools.
    const snakeAgent = defineAgent({
      name: "snake-policy-agent",
      role: "specialist",
      model: "deepseek-flash",
      systemPrompt: "Test snake_case policy preservation",
      approvalPolicy: {
        blocked_tools: ["shell.exec"],
        approval_required: ["crm.update"],
      },
    });
    const snakePayload = snakeAgent.toCreateAgentPayload();
    assert.deepEqual(snakePayload.tool_policy?.["blocked_tools"], ["shell.exec"]);
    assert.deepEqual(snakePayload.tool_policy?.["approval_required"], ["crm.update"]);
    assert.equal(snakePayload.tool_policy?.["blockedTools"], undefined);

    // Explicit empty camelCase allowedTools: [] must emit deny-all allowed_tools: [] (never fail open).
    const denyAllAgent = defineAgent({
      name: "deny-all-tools-agent",
      role: "specialist",
      model: "deepseek-flash",
      systemPrompt: "Deny all tools",
      approvalPolicy: {
        allowedTools: [],
      },
    });
    assert.deepEqual(denyAllAgent.toCreateVersionPayload().approval_policy?.["allowed_tools"], []);
    assert.deepEqual(denyAllAgent.toCreateAgentPayload().tool_policy?.["allowed_tools"], []);

    // JSON Schema validator rejects inherited prototype keys and additionalProperties without properties.
    assert.ok(validateJsonSchema({ type: "object", required: ["toString"] }, {}).length > 0);
    assert.ok(
      validateJsonSchema({ type: "object", additionalProperties: false }, { extra: 1 }).length > 0,
    );

    const versionPayload = agent.toCreateVersionPayload();
    assert.equal(versionPayload.provider, "deepseek");
    assert.ok(versionPayload.runtime_config?.["session_interaction"]);
    assert.ok(versionPayload.runtime_config?.["inputs_schema"]);

    // Local deterministic harness checks
    const harness = new AgentTestHarness(agent);
    assert.throws(
      () => harness.validateAgentInputs({ opportunity_id: "opp-1" }),
      MdnValidationError,
    );
    harness.setContextItem("adjustment", { amount: 900, reason: "Volume discount" });
    harness.validateAgentInputs({ opportunity_id: "opp-1" });

    assert.throws(
      () => harness.setContextItem("adjustment", { amount: -10, reason: "Invalid" }),
      MdnValidationError,
    );

    const readOutcome = await harness.invokeTool("crm.account.fetch", { account_id: "acc-101" });
    assert.equal(readOutcome.status, "completed");
    assert.deepEqual(readOutcome.output, { account_id: "acc-101", tier: "enterprise" });

    // Blocked tool fails closed
    await assert.rejects(
      () => harness.invokeTool("shell.exec", { command: "rm -rf /" }),
      MdnBridgePolicyError,
    );

    // High-risk effect pauses for approval until explicitly approved
    const pendingEffect = await harness.invokeEffect("crm.quote.apply_discount", {
      quote_id: "q-1",
      percent: 15,
    });
    assert.equal(pendingEffect.status, "approval_required");

    harness.grantApprovalFor("crm.quote.apply_discount");
    const approvedEffect = await harness.invokeEffect("crm.quote.apply_discount", {
      quote_id: "q-1",
      percent: 15,
    });
    assert.equal(approvedEffect.status, "completed");
    assert.deepEqual(approvedEffect.output, { quote_id: "q-1", percent: 15, status: "applied" });
  });
});
