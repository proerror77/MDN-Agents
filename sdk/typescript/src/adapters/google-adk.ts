import {
  GovernedThirdPartyBridgeCore,
  type GovernedBridgeAdapterConfig,
  type GovernedToolOutcome,
  sanitizeToolArgs,
} from "./shared.ts";
import { MdnBridgePolicyError } from "../errors.ts";
import type { JsonObject, JsonSchemaObject, JsonValue, SessionEvent } from "../types.ts";

/**
 * Google ADK-compatible `ToolContext` subset.
 */
export interface AdkToolContext {
  invocationId?: string;
  agentName?: string;
  state?: JsonObject;
  idempotencyKey?: string;
}

/**
 * Google ADK-compatible `BaseTool` / `FunctionTool` wrapper.
 */
export interface AdkGovernedTool {
  readonly name: string;
  readonly description: string;
  readonly parameters: JsonSchemaObject;
  runAsync(params: { args: JsonObject; toolContext?: AdkToolContext }): Promise<JsonObject>;
}

export interface AdkCallbackSuite {
  beforeModelCallback(input: {
    agentName: string;
    invocationId?: string;
    requestSummary?: JsonValue;
  }): Promise<void>;
  /**
   * Google ADK `beforeToolCallback`: returning `undefined` permits dispatch through
   * the governed bridge; returning an object short-circuits an unauthorized tool fail-closed.
   */
  beforeToolCallback(input: {
    toolName: string;
    args: JsonObject;
    toolContext?: AdkToolContext;
  }): Promise<JsonObject | undefined>;
  afterToolCallback(input: {
    toolName: string;
    args: JsonObject;
    toolResponse: JsonValue;
    toolContext?: AdkToolContext;
  }): Promise<void>;
  afterAgentCallback(input: {
    agentName: string;
    invocationId?: string;
    finalOutput: JsonValue;
  }): Promise<void>;
}

export interface GoogleAdkAdapter {
  readonly adapterName: "google_adk";
  readonly sessionId: string;
  /** Creates Google ADK-compatible tool wrappers backed strictly by MDN Runtime Bridge. */
  createTools(
    specs: Array<{ name: string; description: string; parameters: JsonSchemaObject }>,
  ): AdkGovernedTool[];
  /** Invokes a single ADK tool call through MDN Runtime Bridge (fail-closed, zero bypass). */
  invokeAdkTool(
    toolName: string,
    args: JsonObject,
    toolContext?: AdkToolContext,
  ): Promise<{ response: JsonObject; outcome: GovernedToolOutcome }>;
  /** Returns Google ADK lifecycle callbacks (`beforeModelCallback`, `beforeToolCallback`, etc.). */
  createCallbacks(): AdkCallbackSuite;
  /** Persists a Google ADK Session State delta as a typed MDN `user.interaction` Context Item. */
  syncStateDeltaAsContextItem(
    eventName: string,
    stateDelta: JsonObject,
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

/**
 * Bridges a Google Agent Development Kit (ADK) agent loop onto MDN Agents governed
 * sessions and `/api/runtime-bridge/*`. Blocks unallowlisted tools fail-closed, strips
 * spoofed context keys, and pauses cleanly on HITL approvals.
 */
export function createGoogleAdkAdapter(config: GovernedBridgeAdapterConfig): GoogleAdkAdapter {
  const core = new GovernedThirdPartyBridgeCore("google_adk", config);

  const invokeAdkTool = async (
    toolName: string,
    args: JsonObject,
    toolContext: AdkToolContext = {},
  ): Promise<{ response: JsonObject; outcome: GovernedToolOutcome }> => {
    const outcome = await core.invokeTool(toolName, args, {
      idempotencyKey: toolContext.idempotencyKey,
      callId: toolContext.invocationId,
    });

    if (outcome.suspendedForApproval && outcome.approval) {
      return {
        outcome,
        response: {
          status: "approval_required",
          action_directive: outcome.approval.actionDirective,
          approval_id: outcome.approval.approvalId,
          tool_call_id: outcome.approval.toolCallId,
          resume_after_event_seq: outcome.approval.resumeAfterEventSeq ?? null,
          reason: outcome.approval.reason,
        },
      };
    }

    return {
      outcome,
      response: {
        status: outcome.status,
        result: outcome.output,
      },
    };
  };

  return {
    adapterName: "google_adk",
    sessionId: config.sessionId,

    createTools(specs) {
      return specs.map((spec) => {
        core.resolveBridgeTool(spec.name);
        return {
          name: spec.name,
          description: spec.description,
          parameters: spec.parameters,
          runAsync: async ({ args, toolContext }) => {
            const { response } = await invokeAdkTool(spec.name, args, toolContext);
            return response;
          },
        };
      });
    },

    invokeAdkTool,

    createCallbacks(): AdkCallbackSuite {
      return {
        beforeModelCallback: async ({ agentName, invocationId, requestSummary }) => {
          await core.emitBridgeEvent("runtime.turn.started", {
            agent_name: agentName,
            ...(invocationId ? { invocation_id: invocationId } : {}),
            ...(requestSummary !== undefined ? { request_summary: requestSummary } : {}),
          });
        },
        beforeToolCallback: async ({ toolName, args }) => {
          try {
            core.resolveBridgeTool(toolName);
            // Mutate-in-place safety check: ensure caller didn't sneak top-level, nested, or prototype-chain authoritative keys.
            const clean = sanitizeToolArgs(args);
            for (const key of Object.keys(args)) {
              if (!Object.hasOwn(clean, key)) {
                delete args[key];
              } else {
                args[key] = clean[key]!;
              }
            }
            return undefined;
          } catch (err) {
            const message =
              err instanceof MdnBridgePolicyError
                ? err.message
                : `MDN Runtime Bridge denied ADK tool '${toolName}'`;
            return {
              status: "denied",
              error: message,
            };
          }
        },
        afterToolCallback: async ({ toolName, toolResponse, toolContext }) => {
          await core.emitBridgeEvent("runtime.item", {
            item_kind: "adk_tool_result",
            tool_name: toolName,
            ...(toolContext?.agentName ? { agent_name: toolContext.agentName } : {}),
            ...(toolContext?.invocationId ? { invocation_id: toolContext.invocationId } : {}),
            tool_response: toolResponse,
          });
        },
        afterAgentCallback: async ({ agentName, invocationId, finalOutput }) => {
          await core.emitBridgeEvent("runtime.turn.completed", {
            agent_name: agentName,
            ...(invocationId ? { invocation_id: invocationId } : {}),
            final_output: finalOutput,
          });
        },
      };
    },

    syncStateDeltaAsContextItem: (eventName, stateDelta, expectedRevision, requestId) =>
      core.submitContextItem(eventName, stateDelta, expectedRevision, requestId),

    readGovernedContext: (args) => core.readGovernedContext(args),
  };
}
