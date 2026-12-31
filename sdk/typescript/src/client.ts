import { MdnAgentError, MdnBridgePolicyError, MdnValidationError } from "./errors.ts";
import type { AgentDefinition } from "./primitives.ts";
import {
  parseSessionEventFromFrame,
  parseSseStream,
  sleepWithAbort,
  type StreamSessionOptions,
} from "./sse.ts";
import type {
  Agent,
  AgentRelease,
  AgentVersion,
  Approval,
  ApprovalDecisionAction,
  ApproveFdeProposalInput,
  Artifact,
  AuditLog,
  CancelEvolveRunInput,
  CompareEvalCandidatesInput,
  ContextPacket,
  ContinueFdeProposalInput,
  CreateAgentInput,
  CreateAgentVersionInput,
  CreateEvalCaseInput,
  CreateEvalDatasetInput,
  CreateEvalJudgeProfileInput,
  CreateEvalRunInput,
  CreateEvolveRunInput,
  CreateSessionInput,
  DecideApprovalOptions,
  EvalCase,
  EvalComparisonMatrix,
  EvalDataset,
  EvalDriftDecision,
  EvalGateDecision,
  EvalGateRequest,
  EvalMetricsHistoryQuery,
  EvalMetricsHistoryResponse,
  EvalRun,
  EvalRunDetail,
  EvalRunTracesQuery,
  EvalRunTracesResponse,
  EvolveAgentGraph,
  EvolveFleetRun,
  EvolveFleetRunDetail,
  EvolveFleetRunFilter,
  EvolveJob,
  EvolvePreviewBriefResponse,
  ExecuteEvolveRunInput,
  FdeProposalRecord,
  GenerateEvalCasesInput,
  GenerateEvalCasesResponse,
  IncomingSessionEvent,
  JsonArray,
  JsonObject,
  JsonValue,
  RecordFdeProposalApplyReceiptInput,
  RejectFdeProposalInput,
  RequestAgentReleaseInput,
  ResumeEvolveRunInput,
  RuntimeBridgeEventInput,
  RuntimeBridgeEventsResponse,
  RuntimeBridgeInitializeResult,
  RuntimeBridgeSubgrantRequest,
  RuntimeBridgeSubgrantResponse,
  RuntimeBridgeToolDescriptor,
  RuntimeBridgeToolInvocationResult,
  Session,
  SessionEvent,
  SessionInteractionSnapshot,
  SessionListFilter,
  SessionThread,
  SubmitInteractionInput,
  ToolCall,
} from "./types.ts";

export interface MdnAgentClientOptions {
  baseUrl: string;
  /** Standard Bearer token (OIDC JWT or dev admin token). */
  apiToken?: string;
  /** Scoped runtime bridge token (`mf_rtb_...`) for `/api/runtime-bridge/*`. */
  bridgeToken?: string;
  /** Optional `x-mdn-agents-tenant-id` header for tenant-routed runtimes. */
  tenantId?: string;
  /** Optional `x-mdn-agents-subject` header (trusted ingress or dev mode). */
  subject?: string;
  /** Optional `x-mdn-agents-roles` header (dev/test mode only). */
  roles?: string[];
  /** Additional default headers sent on control-plane requests. */
  defaultHeaders?: Record<string, string>;
  /** Default HTTP timeout in milliseconds. Default: 30_000. */
  timeoutMs?: number;
  /** Custom `fetch` implementation (defaults to `globalThis.fetch`). */
  fetchImpl?: typeof fetch;
}

interface RequestOptions {
  method?: "GET" | "POST" | "PATCH" | "PUT" | "DELETE";
  query?: Record<string, string | number | boolean | undefined | null>;
  body?: unknown;
  headers?: Record<string, string>;
  signal?: AbortSignal;
  timeoutMs?: number;
  rawText?: boolean;
  useBridgeAuth?: boolean;
}

const BRIDGE_TOKEN_PREFIX = "mf_rtb_";

function assertBridgeToken(token: string | undefined): string {
  const trimmed = token?.trim() ?? "";
  if (!trimmed) {
    throw new MdnBridgePolicyError(
      "runtime bridge requires a scoped mf_rtb_ bearer token (fail-closed)",
      { status: 401 },
    );
  }
  if (!trimmed.startsWith(BRIDGE_TOKEN_PREFIX)) {
    throw new MdnBridgePolicyError(
      `runtime bridge accepts only '${BRIDGE_TOKEN_PREFIX}' scoped tokens (fail-closed)`,
      { status: 401 },
    );
  }
  return trimmed;
}

function normalizeBaseUrl(raw: string): string {
  const trimmed = raw.trim().replace(/\/+$/, "");
  if (!trimmed) {
    throw new MdnValidationError("MdnAgentClient requires a non-empty baseUrl");
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch (err) {
    throw new MdnValidationError(`Invalid baseUrl '${raw}'`, [String(err)]);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new MdnValidationError(
      `Invalid baseUrl '${raw}': only http: and https: protocols are supported`,
    );
  }
  return trimmed;
}

function encodePathSegment(raw: string, label = "identifier"): string {
  const trimmed = raw.trim();
  if (!trimmed || trimmed === "." || trimmed === "..") {
    throw new MdnValidationError(`Invalid ${label} path segment '${raw}'`);
  }
  return encodeURIComponent(raw);
}

function mergeHeadersCaseInsensitive(
  ...sources: Array<Record<string, string> | undefined>
): Record<string, string> {
  const canonical = new Map<string, { name: string; value: string }>();
  for (const source of sources) {
    if (!source) continue;
    for (const [name, value] of Object.entries(source)) {
      canonical.set(name.toLowerCase(), { name, value });
    }
  }
  const out: Record<string, string> = {};
  for (const { name, value } of canonical.values()) {
    out[name] = value;
  }
  return out;
}

function isAgentDefinition(input: unknown): input is AgentDefinition {
  return (
    typeof input === "object" &&
    input !== null &&
    "kind" in input &&
    (input as { kind?: unknown }).kind === "agent_spec" &&
    typeof (input as { toCreateAgentPayload?: unknown }).toCreateAgentPayload === "function"
  );
}

/**
 * First-class TypeScript client for MDN Agents control plane, SSE streaming,
 * Scoped Runtime Bridge, AIP Evals, AIP Evolve Fleet & Jobs, and AI FDE Proposals.
 */
export class MdnAgentClient {
  readonly baseUrl: string;
  private readonly apiToken?: string;
  private readonly bridgeToken?: string;
  private readonly tenantId?: string;
  private readonly subject?: string;
  private readonly roles?: string[];
  private readonly defaultHeaders: Record<string, string>;
  private readonly timeoutMs: number;
  private readonly fetchImpl: typeof fetch;

  constructor(options: MdnAgentClientOptions) {
    this.baseUrl = normalizeBaseUrl(options.baseUrl);
    this.apiToken = options.apiToken;
    this.bridgeToken = options.bridgeToken;
    this.tenantId = options.tenantId;
    this.subject = options.subject;
    this.roles = options.roles;
    this.defaultHeaders = { ...(options.defaultHeaders ?? {}) };
    this.timeoutMs = options.timeoutMs ?? 30_000;
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
  }

  /**
   * Returns a scoped Runtime Bridge client bound to a specific `mf_rtb_` token.
   */
  forRuntimeBridge(bridgeToken: string): MdnRuntimeBridgeClient {
    const validated = assertBridgeToken(bridgeToken);
    return new MdnRuntimeBridgeClient({
      baseUrl: this.baseUrl,
      bridgeToken: validated,
      tenantId: this.tenantId,
      timeoutMs: this.timeoutMs,
      fetchImpl: this.fetchImpl,
    });
  }

  // -------------------------------------------------------------------------
  // Agent Registry & Versioning
  // -------------------------------------------------------------------------

  async registerAgent(input: AgentDefinition | CreateAgentInput): Promise<Agent> {
    const payload = isAgentDefinition(input) ? input.toCreateAgentPayload() : input;
    return await this.requestJson<Agent>("/api/agents", {
      method: "POST",
      body: payload,
    });
  }

  async listAgents(): Promise<Agent[]> {
    return await this.requestJson<Agent[]>("/api/agents");
  }

  async publishVersion(
    agentId: string,
    input: AgentDefinition | CreateAgentVersionInput,
  ): Promise<AgentVersion> {
    const raw = isAgentDefinition(input) ? input.toCreateVersionPayload() : input;
    // `CreateAgentVersion` in Rust requires all fields except `runtime_profile_id` to be present.
    const normalized: CreateAgentVersionInput = {
      provider: raw.provider,
      model: raw.model,
      runtime_profile_id: raw.runtime_profile_id ?? null,
      system_prompt: raw.system_prompt,
      tools: raw.tools ?? [],
      runtime_config: raw.runtime_config ?? {},
      approval_policy: raw.approval_policy ?? {},
      mcp_server_ids: raw.mcp_server_ids ?? [],
      skill_ids: raw.skill_ids ?? [],
      workflow_pack_ids: raw.workflow_pack_ids ?? [],
      remote_computer_profile: raw.remote_computer_profile ?? {},
      semantic_scopes: raw.semantic_scopes ?? {},
    };
    return await this.requestJson<AgentVersion>(
      `/api/agents/${encodePathSegment(agentId)}/versions`,
      {
        method: "POST",
        body: normalized,
      },
    );
  }

  async listVersions(agentId: string): Promise<AgentVersion[]> {
    return await this.requestJson<AgentVersion[]>(
      `/api/agents/${encodePathSegment(agentId)}/versions`,
    );
  }

  async getVersion(agentId: string, version: number): Promise<AgentVersion> {
    return await this.requestJson<AgentVersion>(
      `/api/agents/${encodePathSegment(agentId)}/versions/${encodePathSegment(String(version))}`,
    );
  }

  async listReleases(agentId: string): Promise<AgentRelease[]> {
    return await this.requestJson<AgentRelease[]>(
      `/api/agents/${encodePathSegment(agentId)}/releases`,
    );
  }

  async requestRelease(agentId: string, input: RequestAgentReleaseInput): Promise<AgentRelease> {
    return await this.requestJson<AgentRelease>(
      `/api/agents/${encodePathSegment(agentId)}/release-requests`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  // -------------------------------------------------------------------------
  // Governed Sessions, Interactions, SSE Replay & Telemetry
  // -------------------------------------------------------------------------

  async createSession(input: CreateSessionInput): Promise<Session> {
    return await this.requestJson<Session>("/api/sessions", {
      method: "POST",
      body: input,
    });
  }

  async getSession(sessionId: string): Promise<Session> {
    return await this.requestJson<Session>(`/api/sessions/${encodePathSegment(sessionId)}`);
  }

  async listSessions(filter: SessionListFilter = {}): Promise<Session[]> {
    return await this.requestJson<Session[]>("/api/sessions", {
      query: {
        agent_id: filter.agent_id,
        agent_version_id: filter.agent_version_id,
        origin: filter.origin,
        origin_ref: filter.origin_ref,
        created_by: filter.created_by,
        limit: filter.limit,
        mcp_server_id: filter.mcp_server_id,
        target_ontology: filter.target_ontology,
        ontology: filter.ontology,
        mode: filter.mode,
        status: filter.status,
      },
    });
  }

  async sendEvent(
    sessionId: string,
    event: IncomingSessionEvent,
    options: { idempotencyKey?: string } = {},
  ): Promise<SessionEvent> {
    const events = await this.sendEvents(sessionId, [event], options);
    const first = events[0];
    if (!first) {
      throw new MdnAgentError("Server returned an empty events array from POST /api/sessions/{id}/events", {
        code: "EMPTY_RESPONSE",
      });
    }
    return first;
  }

  async sendEvents(
    sessionId: string,
    events: IncomingSessionEvent[],
    options: { idempotencyKey?: string } = {},
  ): Promise<SessionEvent[]> {
    if (events.length === 0) {
      throw new MdnValidationError("sendEvents requires at least one event");
    }
    const headers: Record<string, string> = {};
    if (options.idempotencyKey) {
      headers["Idempotency-Key"] = options.idempotencyKey;
    }
    return await this.requestJson<SessionEvent[]>(
      `/api/sessions/${encodePathSegment(sessionId)}/events`,
      {
        method: "POST",
        headers,
        body: {
          events: events.map((ev) => ({
            type: ev.type,
            payload: ev.payload ?? {},
            ...(ev.idempotency_key ? { idempotency_key: ev.idempotency_key } : {}),
          })),
        },
      },
    );
  }

  async sendMessage(
    sessionId: string,
    message: string,
    options: { mode?: string } = {},
  ): Promise<SessionEvent> {
    return await this.requestJson<SessionEvent>(
      `/api/sessions/${encodePathSegment(sessionId)}/messages`,
      {
        method: "POST",
        body: {
          message,
          ...(options.mode ? { mode: options.mode } : {}),
        },
      },
    );
  }

  async runSession(sessionId: string): Promise<Session> {
    return await this.requestJson<Session>(
      `/api/sessions/${encodePathSegment(sessionId)}/run`,
      { method: "POST" },
    );
  }

  async listEvents(sessionId: string): Promise<SessionEvent[]> {
    return await this.requestJson<SessionEvent[]>(
      `/api/sessions/${encodePathSegment(sessionId)}/events`,
    );
  }

  /**
   * Streams durable session events from `GET /api/sessions/{id}/stream` via SSE.
   * Supports `?after_seq=` and `Last-Event-ID` automatic reconnect with monotonic cursor deduplication.
   */
  async *streamSession(
    sessionId: string,
    options: StreamSessionOptions = {},
  ): AsyncGenerator<SessionEvent, void, void> {
    const reconnect = options.reconnect ?? true;
    const maxReconnects = options.maxReconnects ?? 5;
    let baseReconnectDelayMs = options.reconnectDelayMs ?? 100;
    let reconnectDelayMs = baseReconnectDelayMs;
    let cursorSeq: number | undefined = options.afterSeq;
    let lastEventId: string | undefined =
      options.lastEventId ?? (options.afterSeq !== undefined ? String(options.afterSeq) : undefined);

    if (cursorSeq !== undefined && (!Number.isInteger(cursorSeq) || cursorSeq < 0)) {
      throw new MdnValidationError("streamSession afterSeq must be a non-negative integer");
    }

    let reconnectAttempts = 0;

    while (!options.signal?.aborted) {
      const url = this.buildUrl(`/api/sessions/${encodePathSegment(sessionId)}/stream`, {
        after_seq: cursorSeq,
      });
      const headers = this.buildHeaders(
        {
          Accept: "text/event-stream",
          "Cache-Control": "no-cache",
          ...(lastEventId !== undefined ? { "Last-Event-ID": lastEventId } : {}),
        },
        false,
      );

      let response: Response;
      try {
        response = await this.fetchImpl(url, {
          method: "GET",
          headers,
          redirect: "manual",
          signal: options.signal,
        });
      } catch (err) {
        if (options.signal?.aborted) {
          return;
        }
        if (reconnect && reconnectAttempts < maxReconnects) {
          reconnectAttempts += 1;
          await sleepWithAbort(reconnectDelayMs, options.signal);
          reconnectDelayMs = Math.min(reconnectDelayMs * 2, 5_000);
          continue;
        }
        throw new MdnAgentError(`SSE connection failed: ${String(err)}`, {
          code: "SSE_NETWORK_ERROR",
          retryable: true,
          cause: err,
        });
      }

      if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
        throw new MdnAgentError(
          `SSE stream refused redirect response (HTTP ${response.status || 302})`,
          {
            status: response.status || 302,
            code: `HTTP_${response.status || 302}`,
            requestId: response.headers.get("x-request-id"),
            retryable: false,
          },
        );
      }

      if (!response.ok) {
        const errorBody = await readErrorBody(response);
        const retryable = response.status >= 500 || response.status === 429;
        if (reconnect && retryable && reconnectAttempts < maxReconnects) {
          reconnectAttempts += 1;
          await sleepWithAbort(reconnectDelayMs, options.signal);
          reconnectDelayMs = Math.min(reconnectDelayMs * 2, 5_000);
          continue;
        }
        throw new MdnAgentError(
          extractErrorMessage(errorBody, `SSE stream failed with HTTP ${response.status}`),
          {
            status: response.status,
            code: `HTTP_${response.status}`,
            body: errorBody,
            requestId: response.headers.get("x-request-id"),
            retryable,
          },
        );
      }

      if (!response.body) {
        throw new MdnAgentError("SSE response contained no readable body stream", {
          status: response.status,
          code: "SSE_NO_BODY",
          retryable: false,
        });
      }

      try {
        for await (const frame of parseSseStream(response.body, options.signal)) {
          if (frame.retry !== undefined) {
            baseReconnectDelayMs = frame.retry;
            reconnectDelayMs = baseReconnectDelayMs;
          }
          if (frame.id !== null) {
            lastEventId = frame.id;
          }
          const event = parseSessionEventFromFrame(frame);
          if (cursorSeq !== undefined && event.seq <= cursorSeq) {
            continue;
          }
          cursorSeq = event.seq;
          lastEventId = String(event.seq);
          reconnectAttempts = 0;
          if (frame.retry === undefined) {
            reconnectDelayMs = baseReconnectDelayMs;
          }

          yield event;

          if (options.signal?.aborted || options.stopWhen?.(event)) {
            return;
          }
        }
      } catch (err) {
        if (options.signal?.aborted) {
          return;
        }
        if (err instanceof MdnAgentError && !err.retryable) {
          throw err;
        }
        if (reconnect && reconnectAttempts < maxReconnects) {
          reconnectAttempts += 1;
          await sleepWithAbort(reconnectDelayMs, options.signal);
          reconnectDelayMs = Math.min(reconnectDelayMs * 2, 5_000);
          continue;
        }
        throw err;
      }

      // Stream ended by server (clean EOF or mid-stream drop).
      if (!reconnect || options.signal?.aborted || reconnectAttempts >= maxReconnects) {
        return;
      }
      reconnectAttempts += 1;
      await sleepWithAbort(reconnectDelayMs, options.signal);
      reconnectDelayMs = Math.min(reconnectDelayMs * 2, 5_000);
    }
  }

  async getInteraction(
    sessionId: string,
    options: { atSeq?: number; limit?: number } = {},
  ): Promise<SessionInteractionSnapshot> {
    if (options.atSeq !== undefined && (!Number.isInteger(options.atSeq) || options.atSeq < 0)) {
      throw new MdnValidationError("atSeq must be a non-negative integer");
    }
    if (options.limit !== undefined && (!Number.isInteger(options.limit) || options.limit < 1 || options.limit > 200)) {
      throw new MdnValidationError("limit must be an integer between 1 and 200");
    }
    return await this.requestJson<SessionInteractionSnapshot>(
      `/api/sessions/${encodePathSegment(sessionId)}/interaction`,
      {
        query: {
          at_seq: options.atSeq,
          limit: options.limit,
        },
      },
    );
  }

  /**
   * Point-in-time interaction state replay at a specific durable event sequence
   * (`GET /api/sessions/{id}/interaction?at_seq=`).
   */
  async replayAtSeq(
    sessionId: string,
    atSeq: number,
    options: { limit?: number } = {},
  ): Promise<SessionInteractionSnapshot> {
    return await this.getInteraction(sessionId, { atSeq, limit: options.limit });
  }

  /**
   * Submits a versioned `user.interaction` event through `POST /api/sessions/{id}/events`.
   */
  async submitInteraction(
    sessionId: string,
    input: SubmitInteractionInput,
  ): Promise<SessionEvent> {
    const requestId = input.request_id ?? crypto.randomUUID();
    return await this.sendEvent(sessionId, {
      type: "user.interaction",
      payload: {
        request_id: requestId,
        expected_revision: input.expected_revision,
        event_name: input.event_name,
        input: input.input,
      },
    });
  }

  async listContextPackets(sessionId: string): Promise<ContextPacket[]> {
    return await this.requestJson<ContextPacket[]>(
      `/api/sessions/${encodePathSegment(sessionId)}/context-packets`,
    );
  }

  async getLatestContextPacket(sessionId: string): Promise<ContextPacket> {
    return await this.requestJson<ContextPacket>(
      `/api/sessions/${encodePathSegment(sessionId)}/context-packet`,
    );
  }

  async createContextPacket(sessionId: string): Promise<ContextPacket> {
    return await this.requestJson<ContextPacket>(
      `/api/sessions/${encodePathSegment(sessionId)}/context-packet`,
      { method: "POST" },
    );
  }

  async listToolCalls(sessionId?: string): Promise<ToolCall[]> {
    const path = sessionId
      ? `/api/sessions/${encodePathSegment(sessionId)}/tool-calls`
      : "/api/tool-calls";
    return await this.requestJson<ToolCall[]>(path);
  }

  async listAuditLogs(sessionId?: string): Promise<AuditLog[]> {
    const path = sessionId
      ? `/api/sessions/${encodePathSegment(sessionId)}/audit-logs`
      : "/api/audit-logs";
    return await this.requestJson<AuditLog[]>(path);
  }

  async listThreads(sessionId?: string): Promise<SessionThread[]> {
    const path = sessionId
      ? `/api/sessions/${encodePathSegment(sessionId)}/threads`
      : "/api/session-threads";
    return await this.requestJson<SessionThread[]>(path);
  }

  async listArtifacts(sessionId: string): Promise<Artifact[]> {
    return await this.requestJson<Artifact[]>(
      `/api/sessions/${encodePathSegment(sessionId)}/artifacts`,
    );
  }

  async listRuntimeTurns(sessionId: string): Promise<JsonArray> {
    return await this.requestJson<JsonArray>(
      `/api/sessions/${encodePathSegment(sessionId)}/runtime-turns`,
    );
  }

  // -------------------------------------------------------------------------
  // Human-in-the-Loop Approvals
  // -------------------------------------------------------------------------

  async listApprovals(): Promise<Approval[]> {
    return await this.requestJson<Approval[]>("/api/approvals");
  }

  async decideApproval(
    approvalId: string,
    decision: ApprovalDecisionAction,
    options: DecideApprovalOptions = {},
  ): Promise<Approval> {
    const encodedId = encodePathSegment(approvalId);
    switch (decision) {
      case "approve":
      case "reject":
      case "expire":
        return await this.requestJson<Approval>(`/api/approvals/${encodedId}/${decision}`, {
          method: "POST",
        });
      case "modify":
        if (options.args === undefined) {
          throw new MdnValidationError("decideApproval('modify') requires options.args");
        }
        return await this.requestJson<Approval>(`/api/approvals/${encodedId}/modify`, {
          method: "POST",
          body: {
            args: options.args,
            ...(options.comment !== undefined ? { comment: options.comment } : {}),
          },
        });
      case "escalate":
        return await this.requestJson<Approval>(`/api/approvals/${encodedId}/escalate`, {
          method: "POST",
          body: {
            ...(options.group_id !== undefined ? { group_id: options.group_id } : {}),
            ...(options.reason !== undefined ? { reason: options.reason } : {}),
          },
        });
    }
  }

  // -------------------------------------------------------------------------
  // Scoped Runtime Bridge (`/api/runtime-bridge/*`)
  // -------------------------------------------------------------------------

  async initializeBridge(bridgeToken?: string): Promise<RuntimeBridgeInitializeResult> {
    return await this.forRuntimeBridge(bridgeToken ?? this.bridgeToken ?? "").initialize();
  }

  async listBridgeTools(bridgeToken?: string): Promise<RuntimeBridgeToolDescriptor[]> {
    return await this.forRuntimeBridge(bridgeToken ?? this.bridgeToken ?? "").listTools();
  }

  async invokeDelegatedTool(
    bridgeToolName: string,
    args: JsonObject = {},
    options: { idempotencyKey?: string; rpcId?: string | number; bridgeToken?: string } = {},
  ): Promise<RuntimeBridgeToolInvocationResult> {
    return await this.forRuntimeBridge(
      options.bridgeToken ?? this.bridgeToken ?? "",
    ).invokeDelegatedTool(bridgeToolName, args, {
      idempotencyKey: options.idempotencyKey,
      rpcId: options.rpcId,
    });
  }

  async requestSubgrant(
    request: RuntimeBridgeSubgrantRequest,
    options: { bridgeToken?: string } = {},
  ): Promise<RuntimeBridgeSubgrantResponse> {
    return await this.forRuntimeBridge(
      options.bridgeToken ?? this.bridgeToken ?? "",
    ).requestSubgrant(request);
  }

  async publishBridgeEvents(
    events: RuntimeBridgeEventInput[],
    options: { externalRunRef?: string; cursor?: string; bridgeToken?: string } = {},
  ): Promise<RuntimeBridgeEventsResponse> {
    return await this.forRuntimeBridge(
      options.bridgeToken ?? this.bridgeToken ?? "",
    ).publishEvents(events, {
      externalRunRef: options.externalRunRef,
      cursor: options.cursor,
    });
  }

  // -------------------------------------------------------------------------
  // AIP Evals (`/api/eval/*`)
  // -------------------------------------------------------------------------

  async createDataset(input: CreateEvalDatasetInput): Promise<EvalDataset> {
    return await this.requestJson<EvalDataset>("/api/eval/datasets", {
      method: "POST",
      body: input,
    });
  }

  async listDatasets(): Promise<EvalDataset[]> {
    return await this.requestJson<EvalDataset[]>("/api/eval/datasets");
  }

  async addCase(datasetId: string, input: CreateEvalCaseInput): Promise<EvalCase> {
    return await this.requestJson<EvalCase>(
      `/api/eval/datasets/${encodePathSegment(datasetId)}/cases`,
      {
        method: "POST",
        body: {
          input: input.input,
          ...(input.expected !== undefined ? { expected: input.expected } : {}),
          grading_policy: input.grading_policy ?? {},
        },
      },
    );
  }

  async listCases(datasetId: string): Promise<EvalCase[]> {
    return await this.requestJson<EvalCase[]>(
      `/api/eval/datasets/${encodePathSegment(datasetId)}/cases`,
    );
  }

  async captureWorkflowRunCase(
    datasetId: string,
    input: {
      workflow_run_id: string;
      label?: string;
      require_no_outcome_unknown?: boolean;
      required_tools?: string[];
      forbidden_tools?: string[];
      require_pre_action_interception?: boolean;
      expected_answer_fragments?: string[];
    },
  ): Promise<EvalCase> {
    return await this.requestJson<EvalCase>(
      `/api/eval/datasets/${encodePathSegment(datasetId)}/cases/from-workflow-run`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async generateCases(
    datasetId: string,
    input: GenerateEvalCasesInput,
  ): Promise<GenerateEvalCasesResponse> {
    if (input.rubric !== undefined && typeof input.rubric !== "string") {
      throw new MdnValidationError("generateCases rubric must be a string");
    }
    return await this.requestJson<GenerateEvalCasesResponse>(
      `/api/eval/datasets/${encodePathSegment(datasetId)}/generate-cases`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async runEval(datasetId: string, input: CreateEvalRunInput): Promise<EvalRun> {
    if (
      input.trials_per_case !== undefined &&
      (!Number.isInteger(input.trials_per_case) ||
        input.trials_per_case < 1 ||
        input.trials_per_case > 10)
    ) {
      throw new MdnValidationError("trials_per_case must be an integer between 1 and 10");
    }
    if (
      input.max_cost_usd !== undefined &&
      (typeof input.max_cost_usd !== "number" ||
        !Number.isFinite(input.max_cost_usd) ||
        input.max_cost_usd <= 0)
    ) {
      throw new MdnValidationError("max_cost_usd must be a finite positive number");
    }
    return await this.requestJson<EvalRun>(
      `/api/eval/datasets/${encodePathSegment(datasetId)}/runs`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async listEvalRuns(datasetId?: string): Promise<EvalRun[]> {
    const path = datasetId
      ? `/api/eval/datasets/${encodePathSegment(datasetId)}/runs`
      : "/api/eval/runs";
    return await this.requestJson<EvalRun[]>(path);
  }

  async getEvalRun(runId: string): Promise<EvalRunDetail> {
    return await this.requestJson<EvalRunDetail>(
      `/api/eval/runs/${encodePathSegment(runId)}`,
    );
  }

  async compareCandidates(
    datasetId: string,
    input: CompareEvalCandidatesInput,
  ): Promise<EvalComparisonMatrix> {
    if (!input.candidates.length) {
      throw new MdnValidationError("compareCandidates requires at least one candidate");
    }
    return await this.requestJson<EvalComparisonMatrix>(
      `/api/eval/datasets/${encodePathSegment(datasetId)}/compare`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async getRunTraces(
    runId: string,
    query: EvalRunTracesQuery = {},
  ): Promise<EvalRunTracesResponse> {
    return await this.requestJson<EvalRunTracesResponse>(
      `/api/eval/runs/${encodePathSegment(runId)}/traces`,
      {
        query: {
          case_id: query.case_id,
          trial_index: query.trial_index,
        },
      },
    );
  }

  async exportRun(runId: string, format: "json"): Promise<EvalRunDetail>;
  async exportRun(runId: string, format: "csv"): Promise<string>;
  async exportRun(
    runId: string,
    format: "json" | "csv" = "json",
  ): Promise<EvalRunDetail | string> {
    if (format === "csv") {
      return await this.requestText(
        `/api/eval/runs/${encodePathSegment(runId)}/export`,
        { query: { format: "csv" } },
      );
    }
    return await this.requestJson<EvalRunDetail>(
      `/api/eval/runs/${encodePathSegment(runId)}/export`,
      { query: { format: "json" } },
    );
  }

  async getMetricsHistory(
    datasetId: string,
    query: EvalMetricsHistoryQuery = {},
  ): Promise<EvalMetricsHistoryResponse> {
    if (query.limit !== undefined && (!Number.isInteger(query.limit) || query.limit < 1 || query.limit > 200)) {
      throw new MdnValidationError("metrics-history limit must be between 1 and 200");
    }
    return await this.requestJson<EvalMetricsHistoryResponse>(
      `/api/eval/datasets/${encodePathSegment(datasetId)}/metrics-history`,
      {
        query: {
          target_kind: query.target_kind,
          execution_mode: query.execution_mode,
          model: query.model,
          agent_id: query.agent_id,
          limit: query.limit,
        },
      },
    );
  }

  async evaluateGate(runId: string, input: EvalGateRequest = {}): Promise<EvalGateDecision> {
    return await this.requestJson<EvalGateDecision>(
      `/api/eval/runs/${encodePathSegment(runId)}/gate`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async getRunDrift(runId: string): Promise<EvalDriftDecision> {
    return await this.requestJson<EvalDriftDecision>(
      `/api/eval/runs/${encodePathSegment(runId)}/drift`,
    );
  }

  async createJudgeProfile(input: CreateEvalJudgeProfileInput): Promise<JsonObject> {
    return await this.requestJson<JsonObject>("/api/eval/judge-profiles", {
      method: "POST",
      body: input,
    });
  }

  // -------------------------------------------------------------------------
  // AIP Evolve Fleet Runs, Evolve Jobs & AI FDE Proposals
  // -------------------------------------------------------------------------

  async previewEvolveBrief(input: CreateEvolveRunInput): Promise<EvolvePreviewBriefResponse> {
    return await this.requestJson<EvolvePreviewBriefResponse>("/api/evolve/runs/preview-brief", {
      method: "POST",
      body: input,
    });
  }

  async createEvolveRun(input: CreateEvolveRunInput): Promise<EvolveFleetRun> {
    return await this.requestJson<EvolveFleetRun>("/api/evolve/runs", {
      method: "POST",
      body: input,
    });
  }

  async listEvolveRuns(filter: EvolveFleetRunFilter = {}): Promise<EvolveFleetRun[]> {
    return await this.requestJson<EvolveFleetRun[]>("/api/evolve/runs", {
      query: {
        team_id: filter.team_id,
        mcp_server_id: filter.mcp_server_id,
        workflow_id: filter.workflow_id,
        status: filter.status,
      },
    });
  }

  async getEvolveRun(runId: string): Promise<EvolveFleetRunDetail> {
    return await this.requestJson<EvolveFleetRunDetail>(
      `/api/evolve/runs/${encodePathSegment(runId)}`,
    );
  }

  async executeEvolveRun(
    runId: string,
    input: ExecuteEvolveRunInput = {},
  ): Promise<EvolveFleetRunDetail> {
    if (input.candidate_overrides !== undefined && !Array.isArray(input.candidate_overrides)) {
      throw new MdnValidationError(
        "executeEvolveRun candidate_overrides must be an array of candidate variant specs",
      );
    }
    return await this.requestJson<EvolveFleetRunDetail>(
      `/api/evolve/runs/${encodePathSegment(runId)}/execute`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async getAgentGraph(runId: string): Promise<EvolveAgentGraph> {
    return await this.requestJson<EvolveAgentGraph>(
      `/api/evolve/runs/${encodePathSegment(runId)}/graph`,
    );
  }

  async resumeEvolveRun(
    runId: string,
    input: ResumeEvolveRunInput,
  ): Promise<EvolveFleetRunDetail> {
    if (!input.instructions.trim()) {
      throw new MdnValidationError("resumeEvolveRun requires non-empty instructions");
    }
    return await this.requestJson<EvolveFleetRunDetail>(
      `/api/evolve/runs/${encodePathSegment(runId)}/resume`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async cancelEvolveRun(
    runId: string,
    input: CancelEvolveRunInput = {},
  ): Promise<EvolveFleetRun> {
    return await this.requestJson<EvolveFleetRun>(
      `/api/evolve/runs/${encodePathSegment(runId)}/cancel`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async listEvolveJobs(): Promise<EvolveJob[]> {
    return await this.requestJson<EvolveJob[]>("/api/evolve/jobs");
  }

  async getEvolveJob(jobId: string): Promise<JsonObject> {
    return await this.requestJson<JsonObject>(`/api/evolve/jobs/${encodePathSegment(jobId)}`);
  }

  async listFdeProposals(
    filter: { team_id?: string; mcp_server_id?: string; status?: string; mode?: string } = {},
  ): Promise<FdeProposalRecord[]> {
    return await this.requestJson<FdeProposalRecord[]>("/api/fde/proposals", {
      query: filter,
    });
  }

  async getFdeProposal(proposalId: string): Promise<FdeProposalRecord> {
    return await this.requestJson<FdeProposalRecord>(
      `/api/fde/proposals/${encodePathSegment(proposalId)}`,
    );
  }

  async approveFdeProposal(
    proposalId: string,
    input: ApproveFdeProposalInput = {},
  ): Promise<FdeProposalRecord> {
    return await this.requestJson<FdeProposalRecord>(
      `/api/fde/proposals/${encodePathSegment(proposalId)}/approve`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async rejectFdeProposal(
    proposalId: string,
    input: RejectFdeProposalInput,
  ): Promise<FdeProposalRecord> {
    if (!input.reason.trim()) {
      throw new MdnValidationError("rejectFdeProposal requires a non-empty reason");
    }
    return await this.requestJson<FdeProposalRecord>(
      `/api/fde/proposals/${encodePathSegment(proposalId)}/reject`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async continueFdeProposal(
    proposalId: string,
    input: ContinueFdeProposalInput = {},
  ): Promise<FdeProposalRecord> {
    return await this.requestJson<FdeProposalRecord>(
      `/api/fde/proposals/${encodePathSegment(proposalId)}/continue`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  async recordFdeProposalApplyReceipt(
    proposalId: string,
    input: RecordFdeProposalApplyReceiptInput,
  ): Promise<FdeProposalRecord> {
    return await this.requestJson<FdeProposalRecord>(
      `/api/fde/proposals/${encodePathSegment(proposalId)}/apply-receipt`,
      {
        method: "POST",
        body: input,
      },
    );
  }

  // -------------------------------------------------------------------------
  // Internal HTTP helpers
  // -------------------------------------------------------------------------

  private buildUrl(
    path: string,
    query?: Record<string, string | number | boolean | undefined | null>,
  ): string {
    const normalizedPath = path.startsWith("/") ? path : `/${path}`;
    const url = new URL(`${this.baseUrl}${normalizedPath}`);
    if (query) {
      for (const [key, value] of Object.entries(query)) {
        if (value !== undefined && value !== null) {
          url.searchParams.set(key, String(value));
        }
      }
    }
    return url.toString();
  }

  private buildHeaders(
    extra: Record<string, string> | undefined,
    useBridgeAuth: boolean,
  ): Record<string, string> {
    const authHeaders: Record<string, string> = {};
    if (this.tenantId) {
      authHeaders["x-mdn-agents-tenant-id"] = this.tenantId;
    }
    if (useBridgeAuth) {
      authHeaders["Authorization"] = `Bearer ${assertBridgeToken(this.bridgeToken)}`;
    } else {
      if (this.apiToken) {
        authHeaders["Authorization"] = `Bearer ${this.apiToken}`;
      }
      if (this.subject) {
        authHeaders["x-mdn-agents-subject"] = this.subject;
      }
      if (this.roles && this.roles.length > 0) {
        authHeaders["x-mdn-agents-roles"] = this.roles.join(",");
      }
    }
    return mergeHeadersCaseInsensitive(
      { Accept: "application/json" },
      this.defaultHeaders,
      authHeaders,
      extra,
    );
  }

  private async executeRaw(path: string, options: RequestOptions = {}): Promise<Response> {
    const url = this.buildUrl(path, options.query);
    const headers = this.buildHeaders(
      options.body !== undefined
        ? mergeHeadersCaseInsensitive(options.headers, { "Content-Type": "application/json" })
        : options.headers,
      options.useBridgeAuth ?? false,
    );
    const init: RequestInit = {
      method: options.method ?? "GET",
      headers,
      redirect: "error",
    };

    if (options.body !== undefined) {
      init.body = JSON.stringify(options.body);
    }

    const timeoutMs = options.timeoutMs ?? this.timeoutMs;
    const controller = new AbortController();
    let timedOut = false;
    const timer =
      timeoutMs > 0
        ? setTimeout(() => {
            timedOut = true;
            controller.abort();
          }, timeoutMs)
        : undefined;

    const onExternalAbort = () => controller.abort();
    if (options.signal) {
      if (options.signal.aborted) {
        if (timer) clearTimeout(timer);
        throw new MdnAgentError("Request aborted by caller", {
          code: "ABORTED",
          retryable: false,
        });
      }
      options.signal.addEventListener("abort", onExternalAbort, { once: true });
    }
    init.signal = controller.signal;

    try {
      const response = await this.fetchImpl(url, init);
      if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
        throw new MdnAgentError(
          `Request refused redirect response (HTTP ${response.status || 302})`,
          {
            status: response.status || 302,
            code: `HTTP_${response.status || 302}`,
            requestId: response.headers.get("x-request-id"),
            retryable: false,
          },
        );
      }

      if (!response.ok) {
        const body = await readErrorBody(response);
        throw new MdnAgentError(
          extractErrorMessage(body, `HTTP ${response.status} ${response.statusText} for ${path}`),
          {
            status: response.status,
            code: `HTTP_${response.status}`,
            body,
            requestId: response.headers.get("x-request-id"),
            retryable: response.status >= 500 || response.status === 429,
          },
        );
      }
      return response;
    } catch (err) {
      if (err instanceof MdnAgentError) {
        throw err;
      }
      if (options.signal?.aborted && !timedOut) {
        throw new MdnAgentError("Request aborted by caller", {
          code: "ABORTED",
          retryable: false,
          cause: err,
        });
      }
      if (timedOut) {
        throw new MdnAgentError(`Request to ${path} timed out after ${timeoutMs}ms`, {
          code: "TIMEOUT",
          retryable: true,
          cause: err,
        });
      }
      throw new MdnAgentError(`Network error calling ${path}: ${String(err)}`, {
        code: "NETWORK_ERROR",
        retryable: true,
        cause: err,
      });
    } finally {
      if (timer) clearTimeout(timer);
      options.signal?.removeEventListener("abort", onExternalAbort);
    }
  }

  private async requestJson<T>(path: string, options: RequestOptions = {}): Promise<T> {
    const response = await this.executeRaw(path, options);
    const text = await response.text();
    if (!text.trim()) {
      return undefined as unknown as T;
    }
    try {
      return JSON.parse(text) as T;
    } catch (err) {
      throw new MdnAgentError(`Failed to parse JSON response from ${path}`, {
        status: response.status,
        code: "INVALID_JSON",
        body: text,
        retryable: false,
        cause: err,
      });
    }
  }

  private async requestText(path: string, options: RequestOptions = {}): Promise<string> {
    const response = await this.executeRaw(path, {
      ...options,
      headers: { Accept: "text/csv, text/plain, */*", ...(options.headers ?? {}) },
    });
    return await response.text();
  }
}

// ---------------------------------------------------------------------------
// Dedicated Scoped Runtime Bridge Client (`/api/runtime-bridge/*`)
// ---------------------------------------------------------------------------

export interface MdnRuntimeBridgeClientOptions {
  baseUrl: string;
  bridgeToken: string;
  tenantId?: string;
  timeoutMs?: number;
  fetchImpl?: typeof fetch;
}

export class MdnRuntimeBridgeClient {
  readonly baseUrl: string;
  private readonly bridgeToken: string;
  private readonly tenantId?: string;
  private readonly timeoutMs: number;
  private readonly fetchImpl: typeof fetch;
  private rpcCounter = 1;

  constructor(options: MdnRuntimeBridgeClientOptions) {
    this.baseUrl = normalizeBaseUrl(options.baseUrl);
    this.bridgeToken = assertBridgeToken(options.bridgeToken);
    this.tenantId = options.tenantId;
    this.timeoutMs = options.timeoutMs ?? 30_000;
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
  }

  async initialize(): Promise<RuntimeBridgeInitializeResult> {
    return await this.callMcpRpc<RuntimeBridgeInitializeResult>("initialize", {});
  }

  async ping(): Promise<JsonObject> {
    return await this.callMcpRpc<JsonObject>("ping", {});
  }

  async listTools(): Promise<RuntimeBridgeToolDescriptor[]> {
    const res = await this.callMcpRpc<{ tools: RuntimeBridgeToolDescriptor[] }>("tools/list", {});
    return res.tools ?? [];
  }

  async readContext(
    args: {
      max_prompt_tokens?: number;
      max_objects?: number;
      allow_full_content?: boolean;
    } = {},
  ): Promise<RuntimeBridgeToolInvocationResult> {
    return await this.invokeDelegatedTool("forge_context_read", args as JsonObject);
  }

  async invokeDelegatedTool(
    bridgeToolName: string,
    args: JsonObject = {},
    options: { idempotencyKey?: string; rpcId?: string | number } = {},
  ): Promise<RuntimeBridgeToolInvocationResult> {
    const trimmedName = bridgeToolName.trim();
    if (!trimmedName) {
      throw new MdnBridgePolicyError("bridge tool name must not be empty");
    }
    const params: JsonObject = {
      name: trimmedName,
      arguments: args,
      ...(options.idempotencyKey ? { _meta: { idempotency_key: options.idempotencyKey } } : {}),
    };
    const rpcResult = await this.callMcpRpc<{
      content?: Array<{ type: string; text?: string }>;
      structuredContent?: JsonObject;
      isError?: boolean;
    }>("tools/call", params, options.rpcId);

    const structured = (rpcResult.structuredContent ?? {}) as JsonObject;
    const status = typeof structured["status"] === "string" ? structured["status"] : "completed";
    const isError = Boolean(rpcResult.isError);

    return {
      status,
      tool: typeof structured["tool"] === "string" ? structured["tool"] : undefined,
      tool_call_id:
        typeof structured["tool_call_id"] === "string" ? structured["tool_call_id"] : null,
      approval_id:
        typeof structured["approval_id"] === "string" ? structured["approval_id"] : null,
      action_directive:
        typeof structured["action_directive"] === "string"
          ? structured["action_directive"]
          : undefined,
      resume_after_event_seq:
        typeof structured["resume_after_event_seq"] === "number"
          ? structured["resume_after_event_seq"]
          : undefined,
      reason: typeof structured["reason"] === "string" ? structured["reason"] : null,
      result: structured["result"],
      error: typeof structured["error"] === "string" ? structured["error"] : undefined,
      idempotency_key:
        typeof structured["idempotency_key"] === "string"
          ? structured["idempotency_key"]
          : undefined,
      idempotent_replay: Boolean(structured["idempotent_replay"]),
      isError,
      rawContent: rpcResult.content ?? [],
      structuredContent: structured,
    };
  }

  async requestSubgrant(
    request: RuntimeBridgeSubgrantRequest,
  ): Promise<RuntimeBridgeSubgrantResponse> {
    return await this.postJson<RuntimeBridgeSubgrantResponse>(
      "/api/runtime-bridge/v1/subgrants",
      request,
    );
  }

  async publishEvents(
    events: RuntimeBridgeEventInput[],
    options: { externalRunRef?: string; cursor?: string } = {},
  ): Promise<RuntimeBridgeEventsResponse> {
    return await this.postJson<RuntimeBridgeEventsResponse>("/api/runtime-bridge/v1/events", {
      ...(options.externalRunRef ? { external_run_ref: options.externalRunRef } : {}),
      ...(options.cursor ? { cursor: options.cursor } : {}),
      events: events.map((ev) => ({
        event_type: ev.event_type,
        payload: ev.payload ?? {},
        ...(ev.cursor ? { cursor: ev.cursor } : {}),
        ...(ev.external_run_ref ? { external_run_ref: ev.external_run_ref } : {}),
      })),
    });
  }

  private async callMcpRpc<T>(
    method: string,
    params: JsonObject,
    rpcId?: string | number,
  ): Promise<T> {
    const id = rpcId ?? this.rpcCounter++;
    const envelope = await this.postJson<{
      jsonrpc: string;
      id: unknown;
      result?: T;
      error?: { code: number; message: string; data?: JsonValue };
    }>("/api/runtime-bridge/mcp", {
      jsonrpc: "2.0",
      id,
      method,
      params,
    });
    if (envelope.error) {
      throw new MdnBridgePolicyError(envelope.error.message, {
        status: envelope.error.code === -32601 ? 403 : 400,
        body: envelope.error,
      });
    }
    return envelope.result as T;
  }

  private async postJson<T>(path: string, body: unknown): Promise<T> {
    const normalizedPath = path.startsWith("/") ? path : `/${path}`;
    const url = new URL(`${this.baseUrl}${normalizedPath}`).toString();
    const headers: Record<string, string> = {
      Accept: "application/json",
      "Content-Type": "application/json",
      Authorization: `Bearer ${this.bridgeToken}`,
    };
    if (this.tenantId) {
      headers["x-mdn-agents-tenant-id"] = this.tenantId;
    }

    const controller = new AbortController();
    let timedOut = false;
    const timer =
      this.timeoutMs > 0
        ? setTimeout(() => {
            timedOut = true;
            controller.abort();
          }, this.timeoutMs)
        : undefined;
    try {
      const response = await this.fetchImpl(url, {
        method: "POST",
        headers,
        body: JSON.stringify(body),
        redirect: "error",
        signal: controller.signal,
      });
      if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
        throw new MdnAgentError(
          `Runtime bridge refused redirect response (HTTP ${response.status || 302})`,
          {
            status: response.status || 302,
            code: `HTTP_${response.status || 302}`,
            requestId: response.headers.get("x-request-id"),
            retryable: false,
          },
        );
      }

      if (!response.ok) {
        const errBody = await readErrorBody(response);
        const msg = extractErrorMessage(errBody, `Runtime bridge HTTP ${response.status}`);
        if (response.status === 401 || response.status === 403) {
          throw new MdnBridgePolicyError(msg, { status: response.status, body: errBody });
        }
        throw new MdnAgentError(msg, {
          status: response.status,
          code: `BRIDGE_HTTP_${response.status}`,
          body: errBody,
          retryable: response.status >= 500,
        });
      }
      const text = await response.text();
      if (!text.trim()) {
        return {} as T;
      }
      try {
        return JSON.parse(text) as T;
      } catch (err) {
        throw new MdnAgentError(`Failed to parse JSON response from ${path}`, {
          status: response.status,
          code: "INVALID_JSON",
          body: text,
          retryable: false,
          cause: err,
        });
      }
    } catch (err) {
      if (err instanceof MdnAgentError) {
        throw err;
      }
      if (timedOut) {
        throw new MdnAgentError(`Runtime bridge request to ${path} timed out after ${this.timeoutMs}ms`, {
          code: "TIMEOUT",
          retryable: true,
          cause: err,
        });
      }
      throw new MdnAgentError(`Runtime bridge network error calling ${path}: ${String(err)}`, {
        code: "NETWORK_ERROR",
        retryable: true,
        cause: err,
      });
    } finally {
      if (timer) clearTimeout(timer);
    }
  }
}

async function readErrorBody(response: Response): Promise<unknown> {
  const text = await response.text().catch(() => "");
  if (!text.trim()) return null;
  try {
    return JSON.parse(text);
  } catch {
    return text;
  }
}

function extractErrorMessage(body: unknown, fallback: string): string {
  if (typeof body === "object" && body !== null) {
    const record = body as Record<string, unknown>;
    if (typeof record["error"] === "string" && record["error"].trim()) {
      return record["error"];
    }
    if (typeof record["message"] === "string" && record["message"].trim()) {
      return record["message"];
    }
  }
  if (typeof body === "string" && body.trim()) {
    return body.trim();
  }
  return fallback;
}
