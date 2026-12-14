import {
  GovernedThirdPartyBridgeCore,
  type GovernedBridgeAdapterConfig,
  type GovernedToolOutcome,
} from "./shared.ts";
import { MdnValidationError } from "../errors.ts";
import type { JsonObject, JsonSchemaObject, JsonValue, SessionEvent } from "../types.ts";

/**
 * OpenAI Agents SDK-compatible `FunctionTool` descriptor.
 */
export interface OpenAiFunctionToolSpec {
  type: "function";
  name: string;
  description: string;
  parameters: JsonSchemaObject;
  strict: boolean;
  invoke: (
    ctx: { callId?: string; idempotencyKey?: string },
    rawInput: string | JsonObject,
  ) => Promise<string>;
}

/**
 * OpenAI Agents SDK-compatible tool call object.
 */
export interface OpenAiToolCall {
  call_id: string;
  name: string;
  arguments: string | JsonObject;
}

/**
 * OpenAI Agents SDK-compatible `RunHooks` interface.
 */
export interface OpenAiRunHooks {
  onAgentStart(context: { agentName: string; turn?: number }): Promise<void>;
  onToolStart(context: { agentName: string; toolName: string; callId?: string }): Promise<void>;
  onToolEnd(context: {
    agentName: string;
    toolName: string;
    callId?: string;
    result: JsonValue;
  }): Promise<void>;
  onAgentEnd(context: { agentName: string; output: JsonValue }): Promise<void>;
}

export interface OpenAiToolMetadata {
  name: string;
  description: string;
  parameters: JsonSchemaObject;
}

export interface OpenAiAgentsSdkAdapter {
  readonly adapterName: "openai_agents_sdk";
  readonly sessionId: string;
  /**
   * Produces OpenAI Agents SDK `FunctionTool` wrappers whose `invoke()` always
   * routes through MDN Runtime Bridge (fail-closed, zero bypass).
   */
  toFunctionTools(descriptors: OpenAiToolMetadata[]): OpenAiFunctionToolSpec[];
  /** Executes a single OpenAI tool call through MDN Runtime Bridge. */
  handleToolCall(
    toolCall: OpenAiToolCall,
    options?: { idempotencyKey?: string },
  ): Promise<{ call_id: string; output: string; outcome: GovernedToolOutcome }>;
  /** Returns OpenAI Agents SDK-compatible `RunHooks` bridging lifecycle events to MDN Agents. */
  createRunHooks(): OpenAiRunHooks;
  /** Persists a typed Context Item as a versioned MDN `user.interaction` event. */
  submitContextItem(
    eventName: string,
    input: JsonValue,
    expectedRevision: number,
    requestId?: string,
  ): Promise<SessionEvent>;
  /** Reads the scoped rendered semantic ContextPacket via `forge_context_read`. */
  readGovernedContext(args?: {
    max_prompt_tokens?: number;
    max_objects?: number;
    allow_full_content?: boolean;
  }): Promise<JsonValue>;
}

function parseOpenAiArguments(rawInput: string | JsonObject, toolName: string): JsonObject {
  if (typeof rawInput === "string") {
    const trimmed = rawInput.trim();
    if (!trimmed) return {};
    try {
      const parsed = JSON.parse(trimmed) as unknown;
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
        throw new Error("arguments must decode to a JSON object");
      }
      return parsed as JsonObject;
    } catch (err) {
      throw new MdnValidationError(
        `Invalid JSON arguments for OpenAI tool '${toolName}': ${String(err)}`,
      );
    }
  }
  return rawInput;
}

/**
 * Bridges an OpenAI Agents SDK (`@openai/agents`) loop onto MDN Agents governed
 * sessions and `/api/runtime-bridge/*`. Every tool call passes through the fail-closed
 * Runtime Bridge allowlist, policy/approval commit gate, and durable event ledger.
 */
export function createOpenAiAgentsSdkAdapter(
  config: GovernedBridgeAdapterConfig,
): OpenAiAgentsSdkAdapter {
  const core = new GovernedThirdPartyBridgeCore("openai_agents_sdk", config);

  const handleToolCall = async (
    toolCall: OpenAiToolCall,
    options: { idempotencyKey?: string } = {},
  ): Promise<{ call_id: string; output: string; outcome: GovernedToolOutcome }> => {
    const parsedArgs = parseOpenAiArguments(toolCall.arguments, toolCall.name);
    const outcome = await core.invokeTool(toolCall.name, parsedArgs, {
      idempotencyKey: options.idempotencyKey,
      callId: toolCall.call_id,
    });

    const serialized = outcome.suspendedForApproval && outcome.approval
      ? JSON.stringify({
          status: "approval_required",
          action_directive: outcome.approval.actionDirective,
          approval_id: outcome.approval.approvalId,
          tool_call_id: outcome.approval.toolCallId,
          resume_after_event_seq: outcome.approval.resumeAfterEventSeq,
          reason: outcome.approval.reason,
        })
      : JSON.stringify(outcome.output);

    return {
      call_id: toolCall.call_id,
      output: serialized,
      outcome,
    };
  };

  return {
    adapterName: "openai_agents_sdk",
    sessionId: config.sessionId,

    toFunctionTools(descriptors: OpenAiToolMetadata[]): OpenAiFunctionToolSpec[] {
      return descriptors.map((desc) => {
        // Validate eagerly at construction time so unmapped tools fail closed immediately.
        core.resolveBridgeTool(desc.name);
        return {
          type: "function",
          name: desc.name,
          description: desc.description,
          parameters: desc.parameters,
          strict: true,
          invoke: async (ctx, rawInput) => {
            const { output } = await handleToolCall(
              {
                call_id: ctx.callId ?? crypto.randomUUID(),
                name: desc.name,
                arguments: rawInput,
              },
              { idempotencyKey: ctx.idempotencyKey },
            );
            return output;
          },
        };
      });
    },

    handleToolCall,

    createRunHooks(): OpenAiRunHooks {
      return {
        onAgentStart: async ({ agentName, turn }) => {
          await core.emitBridgeEvent("runtime.turn.started", {
            agent_name: agentName,
            ...(turn !== undefined ? { turn } : {}),
          });
        },
        onToolStart: async ({ agentName, toolName, callId }) => {
          core.resolveBridgeTool(toolName);
          await core.emitBridgeEvent("runtime.item", {
            item_kind: "tool_start",
            agent_name: agentName,
            tool_name: toolName,
            ...(callId ? { call_id: callId } : {}),
          });
        },
        onToolEnd: async ({ agentName, toolName, callId, result }) => {
          await core.emitBridgeEvent("runtime.item", {
            item_kind: "tool_end",
            agent_name: agentName,
            tool_name: toolName,
            ...(callId ? { call_id: callId } : {}),
            result,
          });
        },
        onAgentEnd: async ({ agentName, output }) => {
          await core.emitBridgeEvent("runtime.turn.completed", {
            agent_name: agentName,
            output,
          });
        },
      };
    },

    submitContextItem: (eventName, input, expectedRevision, requestId) =>
      core.submitContextItem(eventName, input, expectedRevision, requestId),

    readGovernedContext: (args) => core.readGovernedContext(args),
  };
}
