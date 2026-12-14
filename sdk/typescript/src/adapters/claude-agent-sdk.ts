import {
  GovernedThirdPartyBridgeCore,
  type GovernedBridgeAdapterConfig,
  type GovernedToolOutcome,
  sanitizeToolArgs,
} from "./shared.ts";
import { MdnBridgePolicyError } from "../errors.ts";
import type { JsonObject, JsonValue, SessionEvent } from "../types.ts";

/**
 * Claude Agent SDK-compatible tool-use block shape (`content` block of type `tool_use`).
 */
export interface ClaudeToolUseBlock {
  type: "tool_use";
  id: string;
  name: string;
  input: JsonObject;
}

/**
 * Claude Agent SDK-compatible tool-result block shape (`content` block of type `tool_result`).
 */
export interface ClaudeToolResultBlock {
  type: "tool_result";
  tool_use_id: string;
  content: string;
  is_error: boolean;
  mdn_status: string;
  approval_id?: string | null;
  action_directive?: "suspend_and_await_resume";
}

/**
 * Claude Agent SDK-compatible `canUseTool` permission result.
 */
export type ClaudeCanUseToolResult =
  | { behavior: "allow"; updatedInput: JsonObject }
  | { behavior: "deny"; message: string; interrupt?: boolean };

/**
 * Claude Agent SDK-compatible stream event envelope.
 */
export interface ClaudeStreamEvent {
  type: "system" | "assistant" | "result" | "tool_progress" | string;
  session_id?: string;
  message?: JsonValue;
  result?: JsonValue;
  usage?: JsonObject;
  [key: string]: unknown;
}

export interface ClaudeAgentSdkAdapter {
  readonly adapterName: "claude_agent_sdk";
  readonly sessionId: string;
  /** Fail-closed permission hook compatible with Claude Agent SDK `canUseTool`. */
  canUseTool(toolName: string, input: JsonObject): Promise<ClaudeCanUseToolResult>;
  /** Executes a Claude `tool_use` block strictly through MDN Runtime Bridge (zero local bypass). */
  executeToolUseBlock(
    block: ClaudeToolUseBlock,
    options?: { idempotencyKey?: string },
  ): Promise<{ block: ClaudeToolResultBlock; outcome: GovernedToolOutcome }>;
  /** Maps Claude Agent SDK stream events into normalized MDN Runtime Bridge turn events. */
  onStreamEvent(event: ClaudeStreamEvent, cursor?: string): Promise<void>;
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
  /** Returns Claude-compatible PreToolUse / PostToolUse hook object. */
  createHooks(): {
    PreToolUse: (input: { tool_name: string; tool_input: JsonObject }) => Promise<ClaudeCanUseToolResult>;
    PostToolUse: (input: {
      tool_name: string;
      tool_use_id: string;
      tool_response: JsonValue;
    }) => Promise<void>;
  };
}

/**
 * Bridges a Claude Agent SDK loop onto MDN Agents governed sessions and `/api/runtime-bridge/*`.
 * Every tool call is validated fail-closed against `toolMap` & MDN Runtime Bridge policy;
 * HITL approvals return an explicit `suspend_and_await_resume` directive with zero bypass.
 */
export function createClaudeAgentSdkAdapter(
  config: GovernedBridgeAdapterConfig,
): ClaudeAgentSdkAdapter {
  const core = new GovernedThirdPartyBridgeCore("claude_agent_sdk", config);

  const canUseTool = async (
    toolName: string,
    input: JsonObject,
  ): Promise<ClaudeCanUseToolResult> => {
    try {
      core.resolveBridgeTool(toolName);
      return {
        behavior: "allow",
        updatedInput: sanitizeToolArgs(input),
      };
    } catch (err) {
      const message =
        err instanceof MdnBridgePolicyError ? err.message : `Policy denied tool '${toolName}'`;
      return {
        behavior: "deny",
        message,
        interrupt: false,
      };
    }
  };

  const executeToolUseBlock = async (
    block: ClaudeToolUseBlock,
    options: { idempotencyKey?: string } = {},
  ): Promise<{ block: ClaudeToolResultBlock; outcome: GovernedToolOutcome }> => {
    const outcome = await core.invokeTool(block.name, block.input, {
      idempotencyKey: options.idempotencyKey,
      callId: block.id,
    });

    if (outcome.suspendedForApproval && outcome.approval) {
      const payload = {
        status: "approval_required",
        action_directive: outcome.approval.actionDirective,
        approval_id: outcome.approval.approvalId,
        tool_call_id: outcome.approval.toolCallId,
        resume_after_event_seq: outcome.approval.resumeAfterEventSeq,
        reason: outcome.approval.reason,
      };
      return {
        outcome,
        block: {
          type: "tool_result",
          tool_use_id: block.id,
          content: JSON.stringify(payload),
          is_error: false,
          mdn_status: "approval_required",
          approval_id: outcome.approval.approvalId,
          action_directive: "suspend_and_await_resume",
        },
      };
    }

    return {
      outcome,
      block: {
        type: "tool_result",
        tool_use_id: block.id,
        content: JSON.stringify(outcome.output),
        is_error: !outcome.ok,
        mdn_status: outcome.status,
      },
    };
  };

  const onStreamEvent = async (event: ClaudeStreamEvent, cursor?: string): Promise<void> => {
    const normalizedType = mapClaudeEventType(event.type);
    await core.emitBridgeEvent(
      normalizedType,
      {
        claude_event_type: event.type,
        ...(event.session_id ? { external_session_id: event.session_id } : {}),
        ...(event.message !== undefined ? { message: event.message } : {}),
        ...(event.result !== undefined ? { result: event.result } : {}),
        ...(event.usage !== undefined ? { usage: event.usage } : {}),
      },
      cursor,
    );
  };

  return {
    adapterName: "claude_agent_sdk",
    sessionId: config.sessionId,
    canUseTool,
    executeToolUseBlock,
    onStreamEvent,
    submitContextItem: (eventName, input, expectedRevision, requestId) =>
      core.submitContextItem(eventName, input, expectedRevision, requestId),
    readGovernedContext: (args) => core.readGovernedContext(args),
    createHooks() {
      return {
        PreToolUse: async ({ tool_name, tool_input }) => await canUseTool(tool_name, tool_input),
        PostToolUse: async ({ tool_name, tool_use_id, tool_response }) => {
          await core.emitBridgeEvent("runtime.item", {
            item_kind: "tool_result",
            tool_name,
            tool_use_id,
            tool_response,
          });
        },
      };
    },
  };
}

function mapClaudeEventType(claudeType: string): string {
  switch (claudeType) {
    case "system":
      return "runtime.turn.started";
    case "result":
      return "runtime.turn.completed";
    default:
      return "runtime.item";
  }
}
