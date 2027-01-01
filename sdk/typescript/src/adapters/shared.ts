import type { MdnAgentClient, MdnRuntimeBridgeClient } from "../client.ts";
import { MdnBridgePolicyError } from "../errors.ts";
import type {
  JsonObject,
  JsonValue,
  RuntimeBridgeEventInput,
  RuntimeBridgeToolInvocationResult,
  SessionEvent,
} from "../types.ts";
import { ALLOWED_BRIDGE_TOOLS } from "../types.ts";

/**
 * Permanently forbidden nested harness execution tools (mirrors
 * `crates/mdn-agents-api/src/handlers/runtime_bridge.rs`).
 */
export const FORBIDDEN_BRIDGE_TOOLS = new Set<string>([
  "agent_cli.exec",
  "codex.exec",
  "claude_code.exec",
  "pi.exec",
]);

/**
 * Authoritative context keys stripped before sending tool arguments through the
 * Scoped Runtime Bridge so external SDK loops cannot spoof session/grant/tenant identity.
 */
export const AUTHORITATIVE_OVERRIDE_KEYS = new Set<string>([
  "session_id",
  "task_grant_id",
  "context_packet_id",
  "tenant_id",
  "workflow_run_id",
  "workflow_step_run_id",
  "idempotency_key",
  "_meta",
]);

const ALLOWED_BRIDGE_TOOL_SET = new Set<string>(ALLOWED_BRIDGE_TOOLS);

export interface GovernedBridgeAdapterConfig {
  /** Optional control-plane client for submitContextItem only. */
  client?: MdnAgentClient;
  /** Governed session ID bound to this external SDK loop. */
  sessionId: string;
  /** Scoped `mf_rtb_` runtime bridge client (fail-closed: required for all tool execution). */
  bridge: MdnRuntimeBridgeClient;
  /**
   * Explicit mapping from external SDK tool names (e.g. `query_crm`, `write_file`)
   * to allowlisted MDN Runtime Bridge tool names (`forge_tool_*`, `forge_semantic_*`,
   * `forge_context_read`, `forge_subtask_request_grant`).
   * Any tool NOT explicitly mapped fails closed with `MdnBridgePolicyError`.
   */
  toolMap: Record<string, string>;
  /** Optional external run reference forwarded on bridge events. */
  externalRunRef?: string;
  /** Optional callback invoked whenever a tool call pauses for human approval. */
  onApprovalRequired?: (event: GovernedApprovalSuspended) => Promise<void> | void;
}

export interface GovernedApprovalSuspended {
  kind: "approval_required";
  externalToolName: string;
  bridgeToolName: string;
  approvalId: string | null;
  toolCallId: string | null;
  resumeAfterEventSeq?: number;
  reason: string | null;
  idempotencyKey?: string;
  actionDirective: "suspend_and_await_resume";
}

export interface GovernedToolOutcome {
  ok: boolean;
  suspendedForApproval: boolean;
  externalToolName: string;
  bridgeToolName: string;
  status: string;
  output: JsonValue;
  approval?: GovernedApprovalSuspended;
  raw: RuntimeBridgeToolInvocationResult;
}

export const PROTOTYPE_POLLUTION_KEYS = new Set<string>([
  "__proto__",
  "constructor",
  "prototype",
]);

function sanitizeNestedValue(value: unknown, stripAuthoritative: boolean): JsonValue {
  if (Array.isArray(value)) {
    return value.map((item) => sanitizeNestedValue(item, false));
  }
  if (typeof value === "object" && value !== null) {
    const out: JsonObject = {};
    for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
      if (PROTOTYPE_POLLUTION_KEYS.has(key)) {
        continue;
      }
      if (stripAuthoritative && AUTHORITATIVE_OVERRIDE_KEYS.has(key)) {
        continue;
      }
      const nextStrip = stripAuthoritative && key === "args";
      Object.defineProperty(out, key, {
        value: sanitizeNestedValue(entry, nextStrip),
        enumerable: true,
        writable: true,
        configurable: true,
      });
    }
    return out;
  }
  return value as JsonValue;
}

export function sanitizeToolArgs(args: unknown): JsonObject {
  if (typeof args !== "object" || args === null || Array.isArray(args)) {
    return {};
  }
  return sanitizeNestedValue(args, true) as JsonObject;
}

/**
 * Shared fail-closed governance kernel used by Claude Agent SDK, OpenAI Agents SDK,
 * and Google ADK adapters. Guarantees zero local bypass: every tool call routes through
 * `/api/runtime-bridge/mcp`, every approval pause suspends cleanly, and every event/context
 * item is persisted to MDN Agents.
 */
export class GovernedThirdPartyBridgeCore {
  readonly adapterName: string;
  readonly sessionId: string;
  private readonly client?: MdnAgentClient;
  private readonly bridge: MdnRuntimeBridgeClient;
  private readonly toolMap: Map<string, string>;
  private readonly externalRunRef?: string;
  private readonly onApprovalRequired?: (event: GovernedApprovalSuspended) => Promise<void> | void;
  private eventSeq = 0;

  constructor(adapterName: string, config: GovernedBridgeAdapterConfig) {
    this.adapterName = adapterName;
    this.sessionId = config.sessionId;
    this.client = config.client;
    this.bridge = config.bridge;
    this.externalRunRef = config.externalRunRef;
    this.onApprovalRequired = config.onApprovalRequired;

    this.toolMap = new Map<string, string>();
    for (const [externalName, bridgeName] of Object.entries(config.toolMap)) {
      const ext = externalName.trim();
      const target = bridgeName.trim();
      if (!ext || !target) {
        throw new MdnBridgePolicyError(
          `invalid toolMap entry '${externalName}' -> '${bridgeName}'`,
          { toolName: externalName },
        );
      }
      if (FORBIDDEN_BRIDGE_TOOLS.has(ext) || FORBIDDEN_BRIDGE_TOOLS.has(target)) {
        throw new MdnBridgePolicyError(
          "nested harness execution tools are permanently forbidden on the Runtime Bridge",
          { toolName: externalName },
        );
      }
      if (!ALLOWED_BRIDGE_TOOL_SET.has(target)) {
        throw new MdnBridgePolicyError(
          `bridge target '${target}' is not in the MDN Runtime Bridge allowlist`,
          { toolName: externalName },
        );
      }
      this.toolMap.set(ext, target);
    }
  }

  resolveBridgeTool(externalToolName: string): string {
    const trimmed = externalToolName.trim();
    if (FORBIDDEN_BRIDGE_TOOLS.has(trimmed)) {
      throw new MdnBridgePolicyError(
        "nested harness execution tools are permanently forbidden",
        { toolName: trimmed },
      );
    }
    const mapped = this.toolMap.get(trimmed);
    if (!mapped) {
      throw new MdnBridgePolicyError(
        `tool is not mapped to an allowlisted MDN Runtime Bridge tool (zero-bypass fail-closed)`,
        { toolName: trimmed },
      );
    }
    return mapped;
  }

  allowedExternalToolNames(): string[] {
    return [...this.toolMap.keys()];
  }

  async invokeTool(
    externalToolName: string,
    rawArgs: unknown,
    options: { idempotencyKey?: string; callId?: string } = {},
  ): Promise<GovernedToolOutcome> {
    const bridgeToolName = this.resolveBridgeTool(externalToolName);
    const sanitizedArgs = sanitizeToolArgs(rawArgs);
    const idempotencyKey =
      options.idempotencyKey ??
      `${this.adapterName}:${this.sessionId}:${options.callId ?? crypto.randomUUID()}`;

    const raw = await this.bridge.invokeDelegatedTool(bridgeToolName, sanitizedArgs, {
      idempotencyKey,
      rpcId: options.callId,
    });

    if (
      raw.status === "approval_required" ||
      raw.action_directive === "suspend_and_await_resume"
    ) {
      const approval: GovernedApprovalSuspended = {
        kind: "approval_required",
        externalToolName,
        bridgeToolName,
        approvalId: raw.approval_id ?? null,
        toolCallId: raw.tool_call_id ?? null,
        resumeAfterEventSeq: raw.resume_after_event_seq,
        reason: raw.reason ?? null,
        idempotencyKey: raw.idempotency_key ?? idempotencyKey,
        actionDirective: "suspend_and_await_resume",
      };
      await this.onApprovalRequired?.(approval);
      return {
        ok: false,
        suspendedForApproval: true,
        externalToolName,
        bridgeToolName,
        status: "approval_required",
        output: raw.structuredContent,
        approval,
        raw,
      };
    }

    if (raw.isError || raw.status === "denied" || raw.status === "failed") {
      throw new MdnBridgePolicyError(
        raw.error ?? `delegated tool returned status '${raw.status}'`,
        {
          toolName: externalToolName,
          status: raw.status === "denied" ? 403 : 500,
          body: raw.structuredContent,
        },
      );
    }

    return {
      ok: true,
      suspendedForApproval: false,
      externalToolName,
      bridgeToolName,
      status: raw.status,
      output: raw.result ?? raw.structuredContent,
      raw,
    };
  }

  async emitBridgeEvent(
    eventType: "runtime.turn.started" | "runtime.item" | "runtime.turn.completed" | string,
    payload: JsonValue,
    cursor?: string,
  ): Promise<void> {
    this.eventSeq += 1;
    const item: RuntimeBridgeEventInput = {
      event_type: eventType,
      payload,
      cursor: cursor ?? `${this.adapterName}:${this.eventSeq}`,
      ...(this.externalRunRef ? { external_run_ref: this.externalRunRef } : {}),
    };
    await this.bridge.publishEvents([item], {
      externalRunRef: this.externalRunRef,
      cursor: item.cursor,
    });
  }

  async submitContextItem(
    eventName: string,
    input: JsonValue,
    expectedRevision: number,
    requestId?: string,
  ): Promise<SessionEvent> {
    if (!this.client) {
      throw new MdnBridgePolicyError("submitContextItem requires a control-plane client");
    }
    return await this.client.submitInteraction(this.sessionId, {
      event_name: eventName,
      expected_revision: expectedRevision,
      input,
      request_id: requestId,
    });
  }

  async readGovernedContext(
    args: { max_prompt_tokens?: number; max_objects?: number; allow_full_content?: boolean } = {},
  ): Promise<JsonValue> {
    const res = await this.bridge.readContext(args);
    return res.structuredContent;
  }
}
