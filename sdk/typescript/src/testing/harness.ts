import { MdnAgentClient } from "../client.ts";
import { MdnBridgePolicyError, MdnValidationError } from "../errors.ts";
import { validateJsonSchema, type AgentDefinition, type ApprovalRule } from "../primitives.ts";
import type { JsonObject, JsonSchemaObject, JsonValue } from "../types.ts";
import {
  createLocalMockServer,
  type LocalMockServer,
  type LocalMockServerOptions,
} from "./mock-server.ts";

/**
 * Stands in for a server tool during a local test. The handler never runs on MDN Agents.
 * A stand-in for `mcp.call` receives `{ server, tool, args }`.
 */
export interface LocalTool {
  name: string;
  inputSchema: JsonSchemaObject;
  handler: (input: JsonObject) => Promise<JsonValue> | JsonValue;
}

export interface HarnessToolInvocation {
  name: string;
  input: JsonObject;
  status: "completed" | "approval_required" | "denied";
  output?: JsonValue;
  reason?: string;
}

/** Tools that the server runs itself. Any other tool name in a rule is an MCP tool. */
export const BUILT_IN_TOOLS: ReadonlySet<string> = new Set([
  "agent_cli.exec",
  "approval.request",
  "artifact.create",
  "codex.exec",
  "complete_task",
  "file.read",
  "file.write",
  "mcp.call",
  "native.connector.call",
  "semantic_link.expand",
  "semantic_object.fetch",
  "semantic_object.search",
  "shell.exec",
  "sql.get_schema",
  "sql.query",
]);

/**
 * Runs the tool calls of an agent against local stand-ins, under the tool list and the tool rules
 * that the definition publishes. The server also applies tenant policy, TaskGrants and MCP server
 * allowlists. Those are outside this harness.
 */
export class AgentTestHarness {
  readonly agent: AgentDefinition;
  readonly invocations: HarnessToolInvocation[] = [];
  private readonly standIns: ReadonlyMap<string, LocalTool>;
  private readonly approved = new Set<string>();

  constructor(agent: AgentDefinition, standIns: readonly LocalTool[] = []) {
    for (const tool of standIns) {
      if (!agent.tools.includes(tool.name)) {
        throw new MdnValidationError(
          `Stand-in '${tool.name}' is not a tool of agent '${agent.name}'`,
        );
      }
    }
    this.agent = agent;
    this.standIns = new Map(standIns.map((tool) => [tool.name, tool]));
  }

  /** Spins up a loopback mock MDN-Agents server paired with a configured `MdnAgentClient`. */
  static async withLocalServer(
    agent: AgentDefinition,
    options: LocalMockServerOptions & {
      subject?: string;
      roles?: string[];
      standIns?: readonly LocalTool[];
    } = {},
  ): Promise<{
    harness: AgentTestHarness;
    server: LocalMockServer;
    client: MdnAgentClient;
    close: () => Promise<void>;
  }> {
    const harness = new AgentTestHarness(agent, options.standIns);
    const server = await createLocalMockServer(options);
    const client = new MdnAgentClient({
      baseUrl: server.baseUrl,
      bridgeToken: server.bridgeToken,
      subject: options.subject ?? "harness-operator",
      roles: options.roles ?? ["admin"],
    });
    return {
      harness,
      server,
      client,
      close: () => server.close(),
    };
  }

  /** Checks the input of a `user.interaction` event against the declared context type. */
  validateInteraction(eventName: string, input: JsonValue): void {
    const contract = this.agent.sessionInteraction;
    const contextType = contract?.events[eventName]?.context_type;
    const schema = contextType === undefined ? undefined : contract?.context_types[contextType];
    if (!schema) {
      throw new MdnValidationError(
        `Event '${eventName}' is not declared on agent '${this.agent.name}'`,
      );
    }
    const issues = validateJsonSchema(schema, input, eventName);
    if (issues.length > 0) {
      throw new MdnValidationError(`Invalid input for event '${eventName}'`, issues);
    }
  }

  /** Approves later calls of a tool, or of an MCP tool that the agent calls through `mcp.call`. */
  grantApprovalFor(name: string): void {
    this.approved.add(name);
  }

  async invokeTool(name: string, input: JsonObject): Promise<HarnessToolInvocation> {
    const names = name === "mcp.call" && typeof input["tool"] === "string" ? [name, input["tool"]] : [name];
    const policy = this.agent.approvalPolicy;
    const blocked = (policy["blocked_tools"] ?? []) as string[];
    const allowed = policy["allowed_tools"] as string[] | undefined;

    if (names.some((candidate) => blocked.includes(candidate))) {
      return this.deny(name, input, "tool is blocked by agent approvalPolicy");
    }
    if (!this.agent.tools.includes(name)) {
      return this.deny(name, input, "tool is not listed on agent");
    }
    // The list narrows `mcp.call` only if it names an MCP tool.
    const narrowed = allowed?.some((candidate) => !BUILT_IN_TOOLS.has(candidate));
    if (allowed && (narrowed ? names : [name]).some((candidate) => !allowed.includes(candidate))) {
      return this.deny(name, input, "tool is not allowed by agent approvalPolicy");
    }

    const standIn = this.standIns.get(name);
    if (!standIn) {
      throw new MdnValidationError(`Tool '${name}' has no stand-in in this harness`);
    }
    const issues = validateJsonSchema(standIn.inputSchema, input, `tool(${name}).input`);
    if (issues.length > 0) {
      throw new MdnValidationError(`Invalid input for tool '${name}'`, issues);
    }

    const rules = (policy["approval_required"] ?? []) as ApprovalRule[];
    // The server selects one approval rule. An MCP tool rule takes precedence.
    const waiting = names.findLast((candidate) =>
      rules.some((rule) => (typeof rule === "string" ? rule : rule.tool) === candidate),
    );
    if (waiting !== undefined && !this.approved.has(waiting)) {
      return this.record({
        name,
        input,
        status: "approval_required",
        reason: `'${waiting}' requires human approval`,
      });
    }
    return this.record({ name, input, status: "completed", output: await standIn.handler(input) });
  }

  private deny(name: string, input: JsonObject, reason: string): never {
    this.record({ name, input, status: "denied", reason });
    throw new MdnBridgePolicyError(reason, { toolName: name });
  }

  private record(invocation: HarnessToolInvocation): HarnessToolInvocation {
    this.invocations.push(invocation);
    return invocation;
  }
}
