import { MdnValidationError } from "./errors.ts";
import type {
  CreateAgentInput,
  CreateAgentVersionInput,
  JsonObject,
  JsonSchemaObject,
  JsonValue,
  RiskLevel,
  SessionInteractionDefinition,
} from "./types.ts";

/** Checks a value against the JSON Schema subset that MDN Agents accepts for typed context. */
export function validateJsonSchema(
  schema: JsonSchemaObject | undefined,
  value: unknown,
  path = "$",
): string[] {
  if (!schema) {
    return [];
  }
  const issues: string[] = [];

  if (schema.enum && !schema.enum.some((allowed) => deepEqualJson(allowed, value))) {
    issues.push(`${path}: value must be one of ${JSON.stringify(schema.enum)}`);
    return issues;
  }

  if (schema.type !== undefined) {
    const typeOk = matchesSchemaType(schema.type, value);
    if (!typeOk) {
      issues.push(`${path}: expected type '${schema.type}', got '${describeValueType(value)}'`);
      return issues;
    }
  }

  if (typeof value === "string") {
    if (schema.minLength !== undefined && value.length < schema.minLength) {
      issues.push(`${path}: length ${value.length} is less than minLength ${schema.minLength}`);
    }
    if (schema.maxLength !== undefined && value.length > schema.maxLength) {
      issues.push(`${path}: length ${value.length} exceeds maxLength ${schema.maxLength}`);
    }
  }

  if (typeof value === "number") {
    if (schema.minimum !== undefined && value < schema.minimum) {
      issues.push(`${path}: ${value} is less than minimum ${schema.minimum}`);
    }
    if (schema.exclusiveMinimum !== undefined && value <= schema.exclusiveMinimum) {
      issues.push(`${path}: ${value} must be greater than ${schema.exclusiveMinimum}`);
    }
    if (schema.maximum !== undefined && value > schema.maximum) {
      issues.push(`${path}: ${value} exceeds maximum ${schema.maximum}`);
    }
  }

  if (Array.isArray(value) && schema.items) {
    for (let i = 0; i < value.length; i += 1) {
      issues.push(...validateJsonSchema(schema.items, value[i], `${path}[${i}]`));
    }
  }

  if (isPlainObject(value)) {
    if (schema.required) {
      for (const reqKey of schema.required) {
        if (!Object.hasOwn(value, reqKey) || value[reqKey] === undefined) {
          issues.push(`${path}.${reqKey}: required property is missing`);
        }
      }
    }
    if (schema.properties) {
      for (const [propKey, propSchema] of Object.entries(schema.properties)) {
        if (Object.hasOwn(value, propKey) && value[propKey] !== undefined) {
          issues.push(...validateJsonSchema(propSchema, value[propKey], `${path}.${propKey}`));
        }
      }
    }
    const allowed = new Set(Object.keys(schema.properties ?? {}));
    if (schema.additionalProperties === false) {
      for (const key of Object.keys(value)) {
        if (!allowed.has(key)) {
          issues.push(`${path}.${key}: additional property is not allowed`);
        }
      }
    } else if (isPlainObject(schema.additionalProperties)) {
      for (const [key, propValue] of Object.entries(value)) {
        if (!allowed.has(key)) {
          issues.push(
            ...validateJsonSchema(
              schema.additionalProperties as JsonSchemaObject,
              propValue,
              `${path}.${key}`,
            ),
          );
        }
      }
    }
  }

  return issues;
}

function matchesSchemaType(expected: NonNullable<JsonSchemaObject["type"]>, value: unknown): boolean {
  switch (expected) {
    case "null":
      return value === null;
    case "boolean":
      return typeof value === "boolean";
    case "string":
      return typeof value === "string";
    case "number":
      return typeof value === "number" && Number.isFinite(value);
    case "integer":
      return typeof value === "number" && Number.isInteger(value);
    case "array":
      return Array.isArray(value);
    case "object":
      return isPlainObject(value);
  }
}

function describeValueType(value: unknown): string {
  if (value === null) return "null";
  if (Array.isArray(value)) return "array";
  return typeof value;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function deepEqualJson(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (typeof a !== typeof b || a === null || b === null) return false;
  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((item, idx) => deepEqualJson(item, b[idx]));
  }
  if (isPlainObject(a) && isPlainObject(b)) {
    const keysA = Object.keys(a);
    const keysB = Object.keys(b);
    if (keysA.length !== keysB.length) return false;
    return keysA.every((key) => Object.prototype.hasOwnProperty.call(b, key) && deepEqualJson(a[key], b[key]));
  }
  return false;
}

/** A rule names a tool, or an MCP tool that the agent calls through `mcp.call`. */
export type ApprovalRule = string | { tool: string; risk?: RiskLevel };

/**
 * Tool rules of an agent version. Pass any other policy key in the spelling of the server.
 * The server refuses a key that it does not use.
 */
export interface ApprovalPolicyConfig {
  approvalRequired?: ApprovalRule[];
  approval_required?: ApprovalRule[];
  blockedTools?: string[];
  blocked_tools?: string[];
  /** When present, the agent can use only these tools. An empty list denies every tool. */
  allowedTools?: string[];
  allowed_tools?: string[];
  [key: string]: unknown;
}

export interface DefineAgentOptions {
  name: string;
  role?: string;
  kind?: string;
  provider?: string;
  model: string;
  systemPrompt: string;
  runtimeProfileId?: string | null;
  teamId?: string | null;
  projectId?: string | null;
  /** Names of tools that the server provides, such as `mcp.call` or `semantic_object.fetch`. */
  tools?: string[];
  mcpServerIds?: string[];
  skillIds?: string[];
  workflowPackIds?: string[];
  semanticScopes?: JsonObject;
  approvalPolicy?: ApprovalPolicyConfig;
  sessionInteraction?: SessionInteractionDefinition;
  runtimeConfig?: JsonObject;
  remoteComputerProfile?: JsonObject;
  releaseState?: string;
  fdeProfile?: string | null;
}

export interface AgentDefinition {
  readonly kind: "agent_spec";
  readonly name: string;
  readonly tools: readonly string[];
  readonly approvalPolicy: JsonObject;
  readonly sessionInteraction?: SessionInteractionDefinition;
  toCreateAgentPayload(): CreateAgentInput;
  toCreateVersionPayload(overrides?: Partial<CreateAgentVersionInput>): CreateAgentVersionInput;
}

/** Declarations that MDN Agents does not run, and the feature that covers each one. */
const UNSUPPORTED_OPTIONS: ReadonlyMap<string, string> = new Map([
  ["inputsSchema", "Declare the typed input as an event in `sessionInteraction`."],
  ["contextItems", "Declare typed context in `sessionInteraction.context_types`."],
  ["contextVariables", "Read the value from Foundry through `mcp.call`."],
  ["effects", "Put the side effect in a Foundry Action and call it through `mcp.call`."],
]);

/** Checks options and `runtime_config`. Earlier versions of the SDK wrote these declarations there. */
function refuseUnsupported(agent: string, settings: object = {}): void {
  for (const key of Object.keys(settings)) {
    const option = key.replace(/_[a-z]/g, (part) => part.charAt(1).toUpperCase());
    const advice = UNSUPPORTED_OPTIONS.get(option);
    if (advice) {
      throw new MdnValidationError(
        `Agent '${agent}': MDN Agents does not run \`${key}\`. ${advice}`,
      );
    }
  }
}

/**
 * Declares an agent. A definition contains only what the server runs: tool names, bound MCP
 * servers, tool rules and the typed interaction contract. Custom logic belongs in a Foundry
 * Function or Action that the agent calls through `mcp.call`.
 */
export function defineAgent(options: DefineAgentOptions): AgentDefinition {
  const name = options.name.trim();
  if (!name) {
    throw new MdnValidationError("Agent definition requires a non-empty name");
  }
  const model = options.model.trim();
  if (!model) {
    throw new MdnValidationError(`Agent '${name}' requires a non-empty model`);
  }
  const systemPrompt = options.systemPrompt.trim();
  if (!systemPrompt) {
    throw new MdnValidationError(`Agent '${name}' requires a non-empty systemPrompt`);
  }
  refuseUnsupported(name, options);
  refuseUnsupported(name, options.runtimeConfig);

  const tools = new Set<string>();
  for (const tool of options.tools ?? []) {
    if (typeof tool !== "string") {
      const label = (tool as { name?: unknown } | null)?.name ?? "tool";
      throw new MdnValidationError(
        `Agent '${name}': MDN Agents does not run the local handler of '${String(label)}'. ` +
          "Put the logic in a Foundry Function and call it through `mcp.call`. " +
          "Pass local stand-ins to `AgentTestHarness`.",
      );
    }
    if (tool.trim()) tools.add(tool.trim());
  }

  const approvalPolicy = toWirePolicy(options.approvalPolicy);
  const shared = {
    provider: options.provider?.trim() || "openai",
    model,
    runtime_profile_id: options.runtimeProfileId ?? null,
    system_prompt: systemPrompt,
    tools: [...tools],
    runtime_config: {
      ...(options.runtimeConfig ?? {}),
      ...(options.sessionInteraction
        ? { session_interaction: options.sessionInteraction as unknown as JsonValue }
        : {}),
    } as JsonObject,
    mcp_server_ids: [...(options.mcpServerIds ?? [])],
    skill_ids: [...(options.skillIds ?? [])],
    workflow_pack_ids: [...(options.workflowPackIds ?? [])],
    remote_computer_profile: { ...(options.remoteComputerProfile ?? {}) } as JsonObject,
    semantic_scopes: { ...(options.semanticScopes ?? {}) } as JsonObject,
  };

  return Object.freeze({
    kind: "agent_spec" as const,
    name,
    tools: Object.freeze([...tools]),
    approvalPolicy,
    sessionInteraction: shared.runtime_config["session_interaction"] as unknown as SessionInteractionDefinition | undefined,

    toCreateAgentPayload(): CreateAgentInput {
      return structuredClone({
        ...shared,
        name,
        kind: options.kind?.trim() || "managed",
        team_id: options.teamId ?? null,
        project_id: options.projectId ?? null,
        agent_role: options.role?.trim() || "specialist",
        tool_policy: approvalPolicy,
        release_state: options.releaseState?.trim() || "draft",
        fde_profile: options.fdeProfile ?? null,
      });
    },

    toCreateVersionPayload(
      overrides: Partial<CreateAgentVersionInput> = {},
    ): CreateAgentVersionInput {
      const version: CreateAgentVersionInput = { ...shared, approval_policy: approvalPolicy };
      for (const [key, value] of Object.entries(overrides)) {
        if (value !== undefined) Object.assign(version, { [key]: value });
      }
      refuseUnsupported(name, version.runtime_config);
      return structuredClone(version);
    },
  });
}

/** Writes the policy in the spelling of the server. Other keys pass through for the server to check. */
function toWirePolicy(policy: ApprovalPolicyConfig = {}): JsonObject {
  const {
    approvalRequired,
    approval_required,
    blockedTools,
    blocked_tools,
    allowedTools,
    allowed_tools,
    ...rest
  } = policy;
  const merged = <T>(...lists: Array<T[] | undefined>): T[] => [
    ...new Set(lists.flatMap((list) => list ?? [])),
  ];
  return {
    ...(rest as JsonObject),
    approval_required: merged<ApprovalRule>(approvalRequired, approval_required) as JsonValue,
    blocked_tools: merged(blockedTools, blocked_tools),
    ...(allowedTools || allowed_tools
      ? { allowed_tools: merged(allowedTools, allowed_tools) }
      : {}),
  };
}
