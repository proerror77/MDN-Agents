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

// ---------------------------------------------------------------------------
// Zero-dependency JSON Schema validator (subset aligned with MDN-Agents
// session_interaction & tool input validation)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Core Pro-Code Authoring Primitives
// ---------------------------------------------------------------------------

export interface ToolExecutionContext {
  sessionId?: string;
  agentId?: string;
  taskGrantId?: string;
  idempotencyKey?: string;
  signal?: AbortSignal;
}

export interface DefineToolOptions<TInput extends JsonObject = JsonObject, TOutput = JsonValue> {
  name: string;
  description: string;
  inputSchema: JsonSchemaObject;
  riskLevel: RiskLevel;
  requiresApproval?: boolean;
  idempotent?: boolean;
  bridgeToolName?: string;
  handler: (input: TInput, ctx: ToolExecutionContext) => Promise<TOutput> | TOutput;
}

export interface ToolDefinition<TInput extends JsonObject = JsonObject, TOutput = JsonValue> {
  readonly kind: "tool";
  readonly name: string;
  readonly description: string;
  readonly inputSchema: JsonSchemaObject;
  readonly riskLevel: RiskLevel;
  readonly requiresApproval: boolean;
  readonly idempotent: boolean;
  readonly bridgeToolName?: string;
  readonly handler: (input: TInput, ctx: ToolExecutionContext) => Promise<TOutput> | TOutput;
  validateInput(input: unknown): TInput;
  execute(input: TInput, ctx?: ToolExecutionContext): Promise<TOutput>;
  toDescriptor(): JsonObject;
}

const SAFE_TOOL_NAME_RE = /^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$/;

export function defineTool<TInput extends JsonObject = JsonObject, TOutput = JsonValue>(
  options: DefineToolOptions<TInput, TOutput>,
): ToolDefinition<TInput, TOutput> {
  const name = options.name.trim();
  if (!SAFE_TOOL_NAME_RE.test(name)) {
    throw new MdnValidationError(
      `Invalid tool name '${options.name}': expected 1..128 alphanumeric/._:/- characters`,
    );
  }
  if (!options.description.trim()) {
    throw new MdnValidationError(`Tool '${name}' requires a non-empty description`);
  }
  const requiresApproval =
    options.requiresApproval ?? (options.riskLevel === "high" || options.riskLevel === "critical");
  const idempotent = options.idempotent ?? options.riskLevel === "low";

  const definition: ToolDefinition<TInput, TOutput> = {
    kind: "tool",
    name,
    description: options.description.trim(),
    inputSchema: options.inputSchema,
    riskLevel: options.riskLevel,
    requiresApproval,
    idempotent,
    bridgeToolName: options.bridgeToolName,
    handler: options.handler,
    validateInput(input: unknown): TInput {
      const issues = validateJsonSchema(options.inputSchema, input, `tool(${name}).input`);
      if (issues.length > 0) {
        throw new MdnValidationError(`Invalid input for tool '${name}'`, issues);
      }
      return input as TInput;
    },
    async execute(input: TInput, ctx: ToolExecutionContext = {}): Promise<TOutput> {
      definition.validateInput(input);
      return await options.handler(input, ctx);
    },
    toDescriptor(): JsonObject {
      return {
        name,
        description: definition.description,
        input_schema: options.inputSchema as unknown as JsonValue,
        risk_level: options.riskLevel,
        requires_approval: requiresApproval,
        idempotent,
        ...(options.bridgeToolName ? { bridge_tool_name: options.bridgeToolName } : {}),
      };
    },
  };

  return Object.freeze(definition);
}

// ---------------------------------------------------------------------------
// Effects (Palantir Agent SDK Effects -> governed side-effecting operations)
// ---------------------------------------------------------------------------

export type EffectTargetKind =
  | "ontology_action"
  | "mcp_tool"
  | "native_connector"
  | "workspace_write"
  | "artifact"
  | "custom";

export interface DefineEffectOptions<TInput extends JsonObject = JsonObject, TOutput = JsonValue> {
  name: string;
  description: string;
  targetKind: EffectTargetKind;
  riskLevel: RiskLevel;
  inputSchema: JsonSchemaObject;
  requiresApproval?: boolean;
  idempotencyKeyField?: string;
  compensable?: boolean;
  handler?: (input: TInput, ctx: ToolExecutionContext) => Promise<TOutput> | TOutput;
}

export interface EffectDefinition<TInput extends JsonObject = JsonObject, TOutput = JsonValue> {
  readonly kind: "effect";
  readonly name: string;
  readonly description: string;
  readonly targetKind: EffectTargetKind;
  readonly riskLevel: RiskLevel;
  readonly requiresApproval: boolean;
  readonly idempotencyKeyField: string;
  readonly compensable: boolean;
  readonly inputSchema: JsonSchemaObject;
  readonly handler?: (input: TInput, ctx: ToolExecutionContext) => Promise<TOutput> | TOutput;
  validateInput(input: unknown): TInput;
  toDescriptor(): JsonObject;
}

export function defineEffect<TInput extends JsonObject = JsonObject, TOutput = JsonValue>(
  options: DefineEffectOptions<TInput, TOutput>,
): EffectDefinition<TInput, TOutput> {
  const name = options.name.trim();
  if (!SAFE_TOOL_NAME_RE.test(name)) {
    throw new MdnValidationError(
      `Invalid effect name '${options.name}': expected 1..128 alphanumeric/._:/- characters`,
    );
  }
  if (!options.description.trim()) {
    throw new MdnValidationError(`Effect '${name}' requires a non-empty description`);
  }
  // Effects default to approval-required unless explicitly marked low-risk and opted out.
  const requiresApproval = options.requiresApproval ?? true;
  const idempotencyKeyField = options.idempotencyKeyField ?? "request_id";
  const compensable = options.compensable ?? false;

  const definition: EffectDefinition<TInput, TOutput> = {
    kind: "effect",
    name,
    description: options.description.trim(),
    targetKind: options.targetKind,
    riskLevel: options.riskLevel,
    requiresApproval,
    idempotencyKeyField,
    compensable,
    inputSchema: options.inputSchema,
    handler: options.handler,
    validateInput(input: unknown): TInput {
      const issues = validateJsonSchema(options.inputSchema, input, `effect(${name}).input`);
      if (issues.length > 0) {
        throw new MdnValidationError(`Invalid input for effect '${name}'`, issues);
      }
      return input as TInput;
    },
    toDescriptor(): JsonObject {
      return {
        name,
        description: definition.description,
        target_kind: options.targetKind,
        risk_level: options.riskLevel,
        requires_approval: requiresApproval,
        idempotency_key_field: idempotencyKeyField,
        compensable,
        input_schema: options.inputSchema as unknown as JsonValue,
      };
    },
  };

  return Object.freeze(definition);
}

// ---------------------------------------------------------------------------
// Context Items (Palantir Agent SDK Context Items -> typed state & Ontology context)
// ---------------------------------------------------------------------------

export type ContextItemSource =
  | "session_interaction"
  | "ontology_object_set"
  | "semantic_context_packet"
  | "user_input"
  | "computed";

export interface DefineContextItemOptions<TValue extends JsonValue = JsonValue> {
  name: string;
  description?: string;
  schema: JsonSchemaObject;
  source?: ContextItemSource;
  semanticScope?: JsonObject;
  freshnessSeconds?: number;
  required?: boolean;
  defaultValue?: TValue;
}

export interface ContextItemDefinition<TValue extends JsonValue = JsonValue> {
  readonly kind: "context_item";
  readonly name: string;
  readonly description: string;
  readonly schema: JsonSchemaObject;
  readonly source: ContextItemSource;
  readonly semanticScope?: JsonObject;
  readonly freshnessSeconds?: number;
  readonly required: boolean;
  readonly defaultValue?: TValue;
  validateValue(value: unknown): TValue;
  toDescriptor(): JsonObject;
}

const CONTEXT_ITEM_NAME_RE = /^[a-zA-Z][a-zA-Z0-9_-]{0,63}$/;

export function defineContextItem<TValue extends JsonValue = JsonValue>(
  options: DefineContextItemOptions<TValue>,
): ContextItemDefinition<TValue> {
  const name = options.name.trim();
  if (!CONTEXT_ITEM_NAME_RE.test(name)) {
    throw new MdnValidationError(
      `Invalid context item name '${options.name}': must start with a letter and contain 1..64 [a-zA-Z0-9_-] characters`,
    );
  }
  const source = options.source ?? "session_interaction";
  const required = options.required ?? false;

  const definition: ContextItemDefinition<TValue> = {
    kind: "context_item",
    name,
    description: options.description?.trim() ?? "",
    schema: options.schema,
    source,
    semanticScope: options.semanticScope,
    freshnessSeconds: options.freshnessSeconds,
    required,
    defaultValue: options.defaultValue,
    validateValue(value: unknown): TValue {
      const issues = validateJsonSchema(options.schema, value, `contextItem(${name})`);
      if (issues.length > 0) {
        throw new MdnValidationError(`Invalid value for context item '${name}'`, issues);
      }
      return value as TValue;
    },
    toDescriptor(): JsonObject {
      return {
        name,
        description: definition.description,
        schema: options.schema as unknown as JsonValue,
        source,
        required,
        ...(options.semanticScope ? { semantic_scope: options.semanticScope } : {}),
        ...(options.freshnessSeconds !== undefined
          ? { freshness_seconds: options.freshnessSeconds }
          : {}),
        ...(options.defaultValue !== undefined ? { default_value: options.defaultValue } : {}),
      };
    },
  };

  return Object.freeze(definition);
}

// ---------------------------------------------------------------------------
// Agent Definition (`defineAgent`)
// ---------------------------------------------------------------------------

export interface ApprovalPolicyConfig {
  approvalRequired?: string[];
  approval_required?: string[];
  requireApprovalFor?: string[];
  require_approval_for?: string[];
  blockedTools?: string[];
  blocked_tools?: string[];
  allowedTools?: string[];
  allowed_tools?: string[];
  requireFourEyes?: boolean;
  require_four_eyes?: boolean;
  maxAutoApproveRisk?: RiskLevel;
  max_auto_approve_risk?: RiskLevel;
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
  inputsSchema?: JsonSchemaObject;
  contextVariables?: Record<string, ContextItemDefinition | JsonSchemaObject>;
  contextItems?: ContextItemDefinition[];
  tools?: Array<ToolDefinition<any, any> | string>;
  effects?: EffectDefinition<any, any>[];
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
  readonly role: string;
  readonly agentKind: string;
  readonly provider: string;
  readonly model: string;
  readonly systemPrompt: string;
  readonly runtimeProfileId: string | null;
  readonly teamId: string | null;
  readonly projectId: string | null;
  readonly inputsSchema?: JsonSchemaObject;
  readonly contextVariables: Record<string, ContextItemDefinition | JsonSchemaObject>;
  readonly contextItems: readonly ContextItemDefinition[];
  readonly tools: readonly ToolDefinition<any, any>[];
  readonly toolNames: readonly string[];
  readonly effects: readonly EffectDefinition<any, any>[];
  readonly mcpServerIds: readonly string[];
  readonly skillIds: readonly string[];
  readonly workflowPackIds: readonly string[];
  readonly semanticScopes: JsonObject;
  readonly approvalPolicy: JsonObject;
  readonly sessionInteraction?: SessionInteractionDefinition;
  readonly runtimeConfig: JsonObject;
  readonly remoteComputerProfile: JsonObject;
  readonly releaseState: string;
  readonly fdeProfile: string | null;
  validateInputs(inputs: unknown): void;
  getTool(name: string): ToolDefinition<any, any> | undefined;
  getEffect(name: string): EffectDefinition<any, any> | undefined;
  getContextItem(name: string): ContextItemDefinition | undefined;
  toCreateAgentPayload(): CreateAgentInput;
  toCreateVersionPayload(overrides?: Partial<CreateAgentVersionInput>): CreateAgentVersionInput;
}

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

  const role = options.role?.trim() || "specialist";
  const agentKind = options.kind?.trim() || "managed";
  const provider = options.provider?.trim() || "openai";
  const releaseState = options.releaseState?.trim() || "draft";

  const toolMap = new Map<string, ToolDefinition<any, any>>();
  const toolNameSet = new Set<string>();
  for (const item of options.tools ?? []) {
    if (typeof item === "string") {
      const trimmed = item.trim();
      if (trimmed) toolNameSet.add(trimmed);
    } else {
      if (toolMap.has(item.name)) {
        throw new MdnValidationError(`Duplicate tool '${item.name}' in agent '${name}'`);
      }
      toolMap.set(item.name, item);
      toolNameSet.add(item.name);
    }
  }

  const effectMap = new Map<string, EffectDefinition<any, any>>();
  for (const eff of options.effects ?? []) {
    if (effectMap.has(eff.name)) {
      throw new MdnValidationError(`Duplicate effect '${eff.name}' in agent '${name}'`);
    }
    effectMap.set(eff.name, eff);
  }

  const contextItemMap = new Map<string, ContextItemDefinition>();
  for (const ctxItem of options.contextItems ?? []) {
    contextItemMap.set(ctxItem.name, ctxItem);
  }
  const contextVariables = options.contextVariables ?? {};
  for (const [varName, value] of Object.entries(contextVariables)) {
    if (isContextItemDefinition(value)) {
      contextItemMap.set(value.name, value);
    } else {
      if (!contextItemMap.has(varName) && CONTEXT_ITEM_NAME_RE.test(varName)) {
        contextItemMap.set(
          varName,
          defineContextItem({ name: varName, schema: value, source: "computed" }),
        );
      }
    }
  }

  // Merge approval policy with any tools/effects explicitly requiring approval.
  // Server-side `evaluate_agent_version_policy` reads `approval_required`, `blocked_tools`,
  // and `allowed_tools` (crates/mdn-agents-api/src/policy.rs).
  const rawApproval = options.approvalPolicy;
  const approvalRequiredTools = new Set<string>([
    ...(rawApproval?.approvalRequired ?? []),
    ...(rawApproval?.approval_required ?? []),
    ...(rawApproval?.requireApprovalFor ?? []),
    ...(rawApproval?.require_approval_for ?? []),
  ]);
  for (const tool of toolMap.values()) {
    if (tool.requiresApproval) {
      approvalRequiredTools.add(tool.name);
    }
  }
  for (const effect of effectMap.values()) {
    if (effect.requiresApproval) {
      approvalRequiredTools.add(effect.name);
    }
  }

  const blockedTools = [
    ...new Set<string>([
      ...(rawApproval?.blockedTools ?? []),
      ...(rawApproval?.blocked_tools ?? []),
    ]),
  ].sort();

  const allowedToolsList = [
    ...new Set<string>([
      ...(rawApproval?.allowedTools ?? []),
      ...(rawApproval?.allowed_tools ?? []),
    ]),
  ].sort();

  const passthroughApproval: JsonObject = {};
  const camelCaseApprovalKeys = new Set([
    "approvalRequired",
    "requireApprovalFor",
    "require_approval_for",
    "blockedTools",
    "allowedTools",
    "requireFourEyes",
    "maxAutoApproveRisk",
    "__proto__",
    "constructor",
    "prototype",
  ]);
  if (rawApproval) {
    for (const [key, val] of Object.entries(rawApproval)) {
      if (!camelCaseApprovalKeys.has(key) && val !== undefined) {
        passthroughApproval[key] = val as JsonValue;
      }
    }
  }

  const hasAllowedTools =
    rawApproval?.allowedTools !== undefined || rawApproval?.allowed_tools !== undefined;

  const normalizedApprovalPolicy: JsonObject = {
    ...passthroughApproval,
    approval_required: [...approvalRequiredTools].sort(),
    blocked_tools: blockedTools,
    ...(hasAllowedTools ? { allowed_tools: allowedToolsList } : {}),
    require_four_eyes: rawApproval?.requireFourEyes ?? rawApproval?.require_four_eyes ?? true,
    ...((rawApproval?.maxAutoApproveRisk ?? rawApproval?.max_auto_approve_risk) !== undefined
      ? {
          max_auto_approve_risk:
            rawApproval?.maxAutoApproveRisk ?? rawApproval?.max_auto_approve_risk!,
        }
      : {}),
  };

  // Assemble runtime_config with Palantir-aligned Pro-Code metadata + session_interaction.
  const assembledRuntimeConfig: JsonObject = {
    ...(options.runtimeConfig ?? {}),
    ...(options.inputsSchema
      ? { inputs_schema: options.inputsSchema as unknown as JsonValue }
      : {}),
    ...(contextItemMap.size > 0
      ? {
          context_items: [...contextItemMap.values()].map((item) => item.toDescriptor()),
        }
      : {}),
    ...(effectMap.size > 0
      ? {
          effects: [...effectMap.values()].map((eff) => eff.toDescriptor()),
        }
      : {}),
    ...(options.sessionInteraction
      ? { session_interaction: options.sessionInteraction as unknown as JsonValue }
      : {}),
  };

  const semanticScopes: JsonObject = { ...(options.semanticScopes ?? {}) };
  const mcpServerIds = [...(options.mcpServerIds ?? [])];
  const skillIds = [...(options.skillIds ?? [])];
  const workflowPackIds = [...(options.workflowPackIds ?? [])];
  const remoteComputerProfile: JsonObject = { ...(options.remoteComputerProfile ?? {}) };
  const toolNames = [...toolNameSet];

  const spec: AgentDefinition = {
    kind: "agent_spec",
    name,
    role,
    agentKind,
    provider,
    model,
    systemPrompt,
    runtimeProfileId: options.runtimeProfileId ?? null,
    teamId: options.teamId ?? null,
    projectId: options.projectId ?? null,
    inputsSchema: options.inputsSchema,
    contextVariables,
    contextItems: Object.freeze([...contextItemMap.values()]),
    tools: Object.freeze([...toolMap.values()]),
    toolNames: Object.freeze(toolNames),
    effects: Object.freeze([...effectMap.values()]),
    mcpServerIds: Object.freeze(mcpServerIds),
    skillIds: Object.freeze(skillIds),
    workflowPackIds: Object.freeze(workflowPackIds),
    semanticScopes,
    approvalPolicy: normalizedApprovalPolicy,
    sessionInteraction: options.sessionInteraction,
    runtimeConfig: assembledRuntimeConfig,
    remoteComputerProfile,
    releaseState,
    fdeProfile: options.fdeProfile ?? null,

    validateInputs(inputs: unknown): void {
      if (!options.inputsSchema) return;
      const issues = validateJsonSchema(options.inputsSchema, inputs, `agent(${name}).inputs`);
      if (issues.length > 0) {
        throw new MdnValidationError(`Invalid inputs for agent '${name}'`, issues);
      }
    },

    getTool(toolName: string) {
      return toolMap.get(toolName);
    },

    getEffect(effectName: string) {
      return effectMap.get(effectName);
    },

    getContextItem(itemName: string) {
      return contextItemMap.get(itemName);
    },

    toCreateAgentPayload(): CreateAgentInput {
      return {
        name,
        kind: agentKind,
        provider,
        model,
        team_id: spec.teamId,
        project_id: spec.projectId,
        runtime_profile_id: spec.runtimeProfileId,
        agent_role: role,
        system_prompt: systemPrompt,
        runtime_config: assembledRuntimeConfig,
        tools: [...toolNames],
        tool_policy: normalizedApprovalPolicy,
        mcp_server_ids: [...mcpServerIds],
        skill_ids: [...skillIds],
        workflow_pack_ids: [...workflowPackIds],
        remote_computer_profile: remoteComputerProfile,
        semantic_scopes: semanticScopes,
        release_state: releaseState,
        fde_profile: spec.fdeProfile,
      };
    },

    toCreateVersionPayload(
      overrides: Partial<CreateAgentVersionInput> = {},
    ): CreateAgentVersionInput {
      return {
        provider: overrides.provider ?? provider,
        model: overrides.model ?? model,
        runtime_profile_id:
          overrides.runtime_profile_id !== undefined
            ? overrides.runtime_profile_id
            : spec.runtimeProfileId,
        system_prompt: overrides.system_prompt ?? systemPrompt,
        tools: overrides.tools ?? [...toolNames],
        runtime_config: overrides.runtime_config ?? assembledRuntimeConfig,
        approval_policy: overrides.approval_policy ?? normalizedApprovalPolicy,
        mcp_server_ids: overrides.mcp_server_ids ?? [...mcpServerIds],
        skill_ids: overrides.skill_ids ?? [...skillIds],
        workflow_pack_ids: overrides.workflow_pack_ids ?? [...workflowPackIds],
        remote_computer_profile: overrides.remote_computer_profile ?? remoteComputerProfile,
        semantic_scopes: overrides.semantic_scopes ?? semanticScopes,
      };
    },
  };

  return Object.freeze(spec);
}

function isContextItemDefinition(value: unknown): value is ContextItemDefinition {
  return (
    typeof value === "object" &&
    value !== null &&
    "kind" in value &&
    (value as { kind?: unknown }).kind === "context_item"
  );
}
