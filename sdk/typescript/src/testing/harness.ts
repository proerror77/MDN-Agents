import { MdnAgentClient } from "../client.ts";
import { MdnBridgePolicyError, MdnValidationError } from "../errors.ts";
import type { AgentDefinition, ToolExecutionContext } from "../primitives.ts";
import type { JsonObject, JsonValue } from "../types.ts";
import {
  createLocalMockServer,
  type LocalMockServer,
  type LocalMockServerOptions,
} from "./mock-server.ts";

export interface HarnessToolInvocation {
  name: string;
  kind: "tool" | "effect";
  input: JsonObject;
  status: "completed" | "approval_required" | "denied";
  output?: JsonValue;
  reason?: string;
}

/**
 * Deterministic local test harness for Pro-Code `AgentDefinition`s.
 * Validates inputs, Context Items, Tool schemas, and Effect approval gates locally
 * and can also spin up a loopback MDN Agents mock server for full REST/SSE/Bridge tests.
 */
export class AgentTestHarness {
  readonly agent: AgentDefinition;
  readonly invocations: HarnessToolInvocation[] = [];
  private readonly contextValues = new Map<string, JsonValue>();
  private readonly approvedEffects = new Set<string>();

  constructor(agent: AgentDefinition) {
    this.agent = agent;
    for (const item of agent.contextItems) {
      if (item.defaultValue !== undefined) {
        this.contextValues.set(item.name, item.defaultValue);
      }
    }
  }

  /** Spins up a loopback mock MDN-Agents server paired with a configured `MdnAgentClient`. */
  static async withLocalServer(
    agent: AgentDefinition,
    options: LocalMockServerOptions & { subject?: string; roles?: string[] } = {},
  ): Promise<{
    harness: AgentTestHarness;
    server: LocalMockServer;
    client: MdnAgentClient;
    close: () => Promise<void>;
  }> {
    const server = await createLocalMockServer(options);
    const client = new MdnAgentClient({
      baseUrl: server.baseUrl,
      bridgeToken: server.bridgeToken,
      subject: options.subject ?? "harness-operator",
      roles: options.roles ?? ["admin"],
    });
    const harness = new AgentTestHarness(agent);
    return {
      harness,
      server,
      client,
      close: () => server.close(),
    };
  }

  setContextItem(name: string, value: JsonValue): void {
    const def = this.agent.getContextItem(name);
    if (!def) {
      throw new MdnValidationError(`Context item '${name}' is not declared on agent '${this.agent.name}'`);
    }
    def.validateValue(value);
    this.contextValues.set(name, value);
  }

  getContextSnapshot(): JsonObject {
    const snapshot: JsonObject = {};
    for (const [k, v] of this.contextValues.entries()) {
      snapshot[k] = v;
    }
    return snapshot;
  }

  validateAgentInputs(inputs: unknown): void {
    this.agent.validateInputs(inputs);
    for (const item of this.agent.contextItems) {
      if (item.required && !this.contextValues.has(item.name)) {
        throw new MdnValidationError(
          `Required context item '${item.name}' is missing for agent '${this.agent.name}'`,
        );
      }
    }
  }

  grantApprovalFor(name: string): void {
    this.approvedEffects.add(name);
  }

  async invokeTool(
    toolName: string,
    input: JsonObject,
    ctx: ToolExecutionContext = {},
  ): Promise<HarnessToolInvocation> {
    const blocked = (this.agent.approvalPolicy["blocked_tools"] as string[] | undefined) ?? [];
    if (blocked.includes(toolName)) {
      const record: HarnessToolInvocation = {
        name: toolName,
        kind: "tool",
        input,
        status: "denied",
        reason: "blocked by agent approvalPolicy",
      };
      this.invocations.push(record);
      throw new MdnBridgePolicyError("tool is blocked by agent approvalPolicy", {
        toolName,
      });
    }

    const tool = this.agent.getTool(toolName);
    if (!tool) {
      throw new MdnBridgePolicyError("tool is not registered on agent", { toolName });
    }
    tool.validateInput(input);

    if (tool.requiresApproval && !this.approvedEffects.has(toolName)) {
      const record: HarnessToolInvocation = {
        name: toolName,
        kind: "tool",
        input,
        status: "approval_required",
        reason: `tool '${toolName}' (risk=${tool.riskLevel}) requires explicit human approval`,
      };
      this.invocations.push(record);
      return record;
    }

    const output = (await tool.execute(input, ctx)) as JsonValue;
    const record: HarnessToolInvocation = {
      name: toolName,
      kind: "tool",
      input,
      status: "completed",
      output,
    };
    this.invocations.push(record);
    return record;
  }

  async invokeEffect(
    effectName: string,
    input: JsonObject,
    ctx: ToolExecutionContext = {},
  ): Promise<HarnessToolInvocation> {
    const effect = this.agent.getEffect(effectName);
    if (!effect) {
      throw new MdnBridgePolicyError("effect is not registered on agent", {
        toolName: effectName,
      });
    }
    effect.validateInput(input);

    if (effect.requiresApproval && !this.approvedEffects.has(effectName)) {
      const record: HarnessToolInvocation = {
        name: effectName,
        kind: "effect",
        input,
        status: "approval_required",
        reason: `effect '${effectName}' (${effect.targetKind}) requires explicit human approval`,
      };
      this.invocations.push(record);
      return record;
    }

    const output = effect.handler ? ((await effect.handler(input, ctx)) as JsonValue) : { executed: true };
    const record: HarnessToolInvocation = {
      name: effectName,
      kind: "effect",
      input,
      status: "completed",
      output,
    };
    this.invocations.push(record);
    return record;
  }
}
