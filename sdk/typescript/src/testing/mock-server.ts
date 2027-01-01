import http from "node:http";
import type { IncomingMessage, Server, ServerResponse } from "node:http";
import type {
  Agent,
  AgentVersion,
  Approval,
  AuditLog,
  ContextPacket,
  EvalCase,
  EvalDataset,
  EvalRun,
  EvolveFleetRun,
  EvolveJob,
  FdeProposalRecord,
  JsonObject,
  JsonValue,
  Session,
  SessionEvent,
  SessionInteractionDefinition,
  SessionInteractionItem,
  ToolCall,
} from "../types.ts";
import { ALLOWED_BRIDGE_TOOLS } from "../types.ts";

export interface RecordedHttpRequest {
  method: string;
  path: string;
  query: Record<string, string>;
  headers: Record<string, string>;
  body: unknown;
}

export interface LocalMockServerOptions {
  /** Valid scoped bridge token accepted on `/api/runtime-bridge/*`. Default: `mf_rtb_local_test_token`. */
  bridgeToken?: string;
  /** Bridge tools that return `status: "approval_required"` to test HITL pause/resume. */
  approvalRequiredBridgeTools?: string[];
  /** Bridge tools that return `status: "denied"` to test policy denial. */
  deniedBridgeTools?: string[];
  /** Number of initial SSE connections to close after 1 event to verify `Last-Event-ID` reconnect. */
  sseDropAfterFirstEventCount?: number;
}

export interface LocalMockServer {
  readonly baseUrl: string;
  readonly bridgeToken: string;
  readonly requests: RecordedHttpRequest[];
  seedApproval(approval: Partial<Approval> & { session_id: string; action: string }): Approval;
  seedEvolveJob(job: Partial<EvolveJob>): EvolveJob;
  seedFdeProposal(proposal: Partial<FdeProposalRecord> & { created_by: string }): FdeProposalRecord;
  appendSessionEvent(
    sessionId: string,
    eventType: string,
    payload: JsonValue,
    actorType?: string,
  ): SessionEvent;
  close(): Promise<void>;
}

const DEFAULT_TENANT_ID = "11111111-1111-4111-8111-111111111111";
const DEFAULT_TEAM_ID = "22222222-2222-4222-8222-222222222222";
const ALLOWED_BRIDGE_TOOL_SET = new Set<string>(ALLOWED_BRIDGE_TOOLS);

function canonicalJson(value: JsonValue): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  const fields = Object.keys(value).sort().map(
    (key) => `${JSON.stringify(key)}:${canonicalJson(value[key]!)}`,
  );
  return `{${fields.join(",")}}`;
}

async function bridgeCallKey(
  attemptId: string, tokenId: string, rpcId: JsonValue | undefined, params: JsonObject,
): Promise<string> {
  for (const field of ["_meta", "arguments"]) {
    const key = (params[field] as JsonObject | undefined)?.["idempotency_key"];
    if (typeof key === "string" && key.trim()) return key.trim();
  }
  const call = canonicalJson({ name: params["name"]!, arguments: params["arguments"] ?? {} });
  const hash = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(call));
  const digest = Array.from(new Uint8Array(hash), (b) => b.toString(16).padStart(2, "0")).join("");
  const id = rpcId == null ? crypto.randomUUID() : JSON.stringify(rpcId);
  return `attempt:${attemptId}:token:${tokenId}:call:${id}:${digest}`;
}

export async function createLocalMockServer(
  options: LocalMockServerOptions = {},
): Promise<LocalMockServer> {
  const bridgeToken = options.bridgeToken ?? "mf_rtb_local_test_token";
  const approvalRequiredTools = new Set<string>(
    options.approvalRequiredBridgeTools ?? ["forge_tool_file_write", "forge_tool_mcp_call"],
  );
  const deniedTools = new Set<string>(options.deniedBridgeTools ?? []);
  let remainingSseDrops = options.sseDropAfterFirstEventCount ?? 0;

  const requests: RecordedHttpRequest[] = [];
  const agents = new Map<string, Agent>();
  const agentVersions = new Map<string, AgentVersion[]>();
  const sessions = new Map<string, Session>();
  const sessionEvents = new Map<string, SessionEvent[]>();
  const sessionContextPackets = new Map<string, ContextPacket[]>();
  const sessionToolCalls = new Map<string, ToolCall[]>();
  const sessionAuditLogs = new Map<string, AuditLog[]>();
  const approvals = new Map<string, Approval>();
  const bridgeAttemptId = crypto.randomUUID();
  const bridgeTokens = new Map([
    [bridgeToken, { id: crypto.randomUUID(), packetId: crypto.randomUUID() }],
  ]);
  const bridgeIdempotency = new Map<string, JsonObject>();
  const evalDatasets = new Map<string, EvalDataset>();
  const evalCases = new Map<string, EvalCase[]>();
  const evalRuns = new Map<string, EvalRun>();
  const evolveRuns = new Map<string, EvolveFleetRun>();
  const evolveJobs = new Map<string, EvolveJob>();
  const fdeProposals = new Map<string, FdeProposalRecord>();

  const nowIso = () => new Date().toISOString();

  const appendEvent = (
    sessionId: string,
    eventType: string,
    payload: JsonValue,
    actorType = "user",
  ): SessionEvent => {
    const list = sessionEvents.get(sessionId) ?? [];
    const nextSeq = list.length > 0 ? (list[list.length - 1]?.seq ?? 0) + 1 : 1;
    const ev: SessionEvent = {
      id: crypto.randomUUID(),
      session_id: sessionId,
      seq: nextSeq,
      parent_event_id: null,
      actor_type: actorType,
      actor_id: null,
      event_type: eventType,
      payload,
      created_at: nowIso(),
    };
    list.push(ev);
    sessionEvents.set(sessionId, list);
    return ev;
  };

  const addAudit = (
    sessionId: string | null,
    action: string,
    resourceType: string,
    resourceId: string | null,
    details: JsonValue,
  ) => {
    const row: AuditLog = {
      id: crypto.randomUUID(),
      session_id: sessionId,
      actor_type: "user",
      actor_id: null,
      action,
      resource_type: resourceType,
      resource_id: resourceId,
      details,
      created_at: nowIso(),
    };
    const key = sessionId ?? "__global__";
    const list = sessionAuditLogs.get(key) ?? [];
    list.push(row);
    sessionAuditLogs.set(key, list);
  };

  const sendJson = (res: ServerResponse, status: number, payload: unknown) => {
    res.writeHead(status, { "Content-Type": "application/json" });
    res.end(JSON.stringify(payload));
  };

  const readJsonBody = async (req: IncomingMessage): Promise<unknown> => {
    const chunks: Uint8Array[] = [];
    for await (const chunk of readIncoming(req)) {
      chunks.push(chunk);
    }
    const text = decodeUtf8(chunks).trim();
    if (!text) return undefined;
    return JSON.parse(text);
  };

  const headerStr = (req: IncomingMessage, name: string): string | undefined => {
    const val = req.headers[name.toLowerCase()];
    if (Array.isArray(val)) return val[0];
    return val;
  };

  const subjectFromReq = (req: IncomingMessage): string =>
    headerStr(req, "x-mdn-agents-subject")?.trim() || "sdk-operator";

  const handler = async (req: IncomingMessage, res: ServerResponse) => {
    const method = (req.method ?? "GET").toUpperCase();
    const parsedUrl = new URL(req.url ?? "/", "http://127.0.0.1");
    const pathname = parsedUrl.pathname;
    const query: Record<string, string> = {};
    parsedUrl.searchParams.forEach((v, k) => {
      query[k] = v;
    });
    const flatHeaders: Record<string, string> = {};
    for (const [k, v] of Object.entries(req.headers)) {
      if (typeof v === "string") flatHeaders[k] = v;
      else if (Array.isArray(v)) flatHeaders[k] = v.join(", ");
    }
    const body = method === "GET" || method === "HEAD" ? undefined : await readJsonBody(req);
    requests.push({ method, path: pathname, query, headers: flatHeaders, body });

    // --- Agents ---
    if (method === "POST" && pathname === "/api/agents") {
      const input = (body ?? {}) as Record<string, unknown>;
      const id = crypto.randomUUID();
      const agent: Agent = {
        id,
        name: String(input["name"] ?? "unnamed"),
        kind: String(input["kind"] ?? "managed"),
        team_id: (input["team_id"] as string | null) ?? null,
        project_id: (input["project_id"] as string | null) ?? null,
        runtime_profile_id: (input["runtime_profile_id"] as string | null) ?? null,
        agent_role: String(input["agent_role"] ?? "specialist"),
        provider: String(input["provider"] ?? "openai"),
        model: String(input["model"] ?? "gpt-4o-mini"),
        system_prompt: String(input["system_prompt"] ?? ""),
        tools: Array.isArray(input["tools"]) ? (input["tools"] as string[]) : [],
        tool_policy: (input["tool_policy"] as JsonObject) ?? {},
        mcp_server_ids: Array.isArray(input["mcp_server_ids"])
          ? (input["mcp_server_ids"] as string[])
          : [],
        skill_ids: Array.isArray(input["skill_ids"]) ? (input["skill_ids"] as string[]) : [],
        workflow_pack_ids: Array.isArray(input["workflow_pack_ids"])
          ? (input["workflow_pack_ids"] as string[])
          : [],
        remote_computer_profile: (input["remote_computer_profile"] as JsonObject) ?? {},
        semantic_scopes: (input["semantic_scopes"] as JsonObject) ?? {},
        release_state: String(input["release_state"] ?? "draft"),
        created_at: nowIso(),
      };
      agents.set(id, agent);
      const initialVersion: AgentVersion = {
        id: crypto.randomUUID(),
        agent_id: id,
        version: 1,
        provider: agent.provider,
        model: agent.model,
        system_prompt: agent.system_prompt,
        tools: [...agent.tools],
        tool_names: [...agent.tools],
        runtime_config: (input["runtime_config"] as JsonObject) ?? {},
        approval_policy: agent.tool_policy,
        runtime_profile_id: agent.runtime_profile_id,
        runtime_profile_snapshot: {},
        mcp_server_ids: [...agent.mcp_server_ids],
        skill_ids: [...agent.skill_ids],
        workflow_pack_ids: [...agent.workflow_pack_ids],
        remote_computer_profile: agent.remote_computer_profile,
        semantic_scopes: agent.semantic_scopes,
        created_at: nowIso(),
      };
      agentVersions.set(id, [initialVersion]);
      return sendJson(res, 200, agent);
    }

    if (method === "GET" && pathname === "/api/agents") {
      return sendJson(res, 200, [...agents.values()]);
    }

    const agentSingleVersionMatch = pathname.match(/^\/api\/agents\/([^/]+)\/versions\/(\d+)$/);
    if (method === "GET" && agentSingleVersionMatch) {
      const agentId = decodeURIComponent(agentSingleVersionMatch[1] ?? "");
      const verNum = Number.parseInt(agentSingleVersionMatch[2] ?? "0", 10);
      const found = (agentVersions.get(agentId) ?? []).find((v) => v.version === verNum);
      if (!found) return sendJson(res, 404, { error: "agent version not found" });
      return sendJson(res, 200, found);
    }

    const agentVersionsMatch = pathname.match(/^\/api\/agents\/([^/]+)\/versions$/);
    if (agentVersionsMatch) {
      const agentId = decodeURIComponent(agentVersionsMatch[1] ?? "");
      if (!agents.has(agentId)) return sendJson(res, 404, { error: "agent not found" });
      if (method === "GET") {
        return sendJson(res, 200, agentVersions.get(agentId) ?? []);
      }
      if (method === "POST") {
        const input = (body ?? {}) as Record<string, unknown>;
        const required = [
          "provider",
          "model",
          "system_prompt",
          "tools",
          "runtime_config",
          "approval_policy",
          "mcp_server_ids",
          "skill_ids",
          "workflow_pack_ids",
          "remote_computer_profile",
          "semantic_scopes",
        ];
        for (const field of required) {
          if (!(field in input)) {
            return sendJson(res, 422, { error: `missing required CreateAgentVersion field: ${field}` });
          }
        }
        const existing = agentVersions.get(agentId) ?? [];
        const version: AgentVersion = {
          id: crypto.randomUUID(),
          agent_id: agentId,
          version: existing.length + 1,
          provider: String(input["provider"]),
          model: String(input["model"]),
          system_prompt: String(input["system_prompt"]),
          tools: input["tools"] as string[],
          tool_names: input["tools"] as string[],
          runtime_config: input["runtime_config"] as JsonObject,
          approval_policy: input["approval_policy"] as JsonObject,
          runtime_profile_id: (input["runtime_profile_id"] as string | null) ?? null,
          runtime_profile_snapshot: {},
          mcp_server_ids: input["mcp_server_ids"] as string[],
          skill_ids: input["skill_ids"] as string[],
          workflow_pack_ids: input["workflow_pack_ids"] as string[],
          remote_computer_profile: input["remote_computer_profile"] as JsonObject,
          semantic_scopes: input["semantic_scopes"] as JsonObject,
          created_at: nowIso(),
        };
        existing.push(version);
        agentVersions.set(agentId, existing);
        return sendJson(res, 200, version);
      }
    }

    // --- Sessions ---
    if (method === "POST" && pathname === "/api/sessions") {
      const input = (body ?? {}) as Record<string, unknown>;
      const agentId = String(input["agent_id"] ?? "");
      const versions = agentVersions.get(agentId) ?? [];
      const latestVersion = versions[versions.length - 1];
      const id = crypto.randomUUID();
      const session: Session = {
        id,
        agent_id: agentId,
        agent_version_id: latestVersion?.id ?? null,
        environment_id: (input["environment_id"] as string | null) ?? null,
        title: String(input["title"] ?? "SDK Session"),
        status: "idle",
        mode: (input["mode"] as string | null) ?? null,
        mcp_server_id: (input["mcp_server_id"] as string | null) ?? null,
        target_ontology: (input["target_ontology"] as string | null) ?? null,
        origin: "api",
        origin_ref: null,
        created_by: subjectFromReq(req),
        created_at: nowIso(),
        updated_at: nowIso(),
      };
      sessions.set(id, session);
      sessionEvents.set(id, []);
      sessionContextPackets.set(id, [
        {
          id: crypto.randomUUID(),
          session_id: id,
          agent_id: agentId,
          agent_version_id: session.agent_version_id,
          version: 1,
          generated_at: nowIso(),
          task: { title: session.title },
          agent: { id: agentId, name: agents.get(agentId)?.name ?? "agent" },
          runtime_profile: null,
          semantic_scopes: agents.get(agentId)?.semantic_scopes ?? {},
          tool_policy: agents.get(agentId)?.tool_policy ?? {},
          policy_reminders: ["Never bypass MDN Runtime Bridge"],
          freshness_warnings: [],
          source_refs: [],
          retrieved_objects: [],
          replay_summary: {},
          audit_trace_id: null,
          created_at: nowIso(),
        },
      ]);
      sessionToolCalls.set(id, []);
      addAudit(id, "session.created", "session", id, { agent_id: agentId });
      if (typeof input["message"] === "string" && input["message"].trim()) {
        appendEvent(id, "user.message", { message: input["message"] }, "user");
      }
      return sendJson(res, 200, session);
    }

    if (method === "GET" && pathname === "/api/sessions") {
      let list = [...sessions.values()];
      if (query["agent_id"]) list = list.filter((s) => s.agent_id === query["agent_id"]);
      if (query["agent_version_id"]) {
        list = list.filter((s) => s.agent_version_id === query["agent_version_id"]);
      }
      if (query["origin"]) list = list.filter((s) => s.origin === query["origin"]);
      if (query["created_by"]) list = list.filter((s) => s.created_by === query["created_by"]);
      if (query["status"]) list = list.filter((s) => s.status === query["status"]);
      if (query["mode"]) list = list.filter((s) => s.mode === query["mode"]);
      if (query["limit"]) {
        const lim = Number.parseInt(query["limit"], 10);
        if (Number.isFinite(lim) && lim > 0) list = list.slice(0, lim);
      }
      return sendJson(res, 200, list);
    }

    const sessionGetMatch = pathname.match(/^\/api\/sessions\/([^/]+)$/);
    if (method === "GET" && sessionGetMatch) {
      const id = decodeURIComponent(sessionGetMatch[1] ?? "");
      const s = sessions.get(id);
      if (!s) return sendJson(res, 404, { error: "session not found" });
      return sendJson(res, 200, s);
    }

    const sessionEventsMatch = pathname.match(/^\/api\/sessions\/([^/]+)\/events$/);
    if (sessionEventsMatch) {
      const id = decodeURIComponent(sessionEventsMatch[1] ?? "");
      if (!sessions.has(id)) return sendJson(res, 404, { error: "session not found" });
      if (method === "GET") {
        return sendJson(res, 200, sessionEvents.get(id) ?? []);
      }
      if (method === "POST") {
        const input = (body ?? {}) as { events?: Array<{ type: string; payload?: JsonObject }> };
        const items = input.events ?? [];
        const created: SessionEvent[] = [];
        for (const item of items) {
          if (item.type === "user.interaction") {
            const payload = (item.payload ?? {}) as Record<string, unknown>;
            const existingInteractions = (sessionEvents.get(id) ?? []).filter(
              (ev) => ev.event_type === "session.interaction.accepted",
            );
            const expectedRev = Number(payload["expected_revision"] ?? 0);
            if (expectedRev !== existingInteractions.length) {
              return sendJson(res, 409, {
                error: `expected_revision ${expectedRev} does not match current revision ${existingInteractions.length}`,
              });
            }
            const ev = appendEvent(
              id,
              "session.interaction.accepted",
              {
                request_id: String(payload["request_id"] ?? crypto.randomUUID()),
                revision: existingInteractions.length + 1,
                event_name: String(payload["event_name"] ?? ""),
                input: (payload["input"] as JsonValue) ?? {},
                state: "review",
                context_type: "adjustment",
                subject_id: subjectFromReq(req),
              },
              "user",
            );
            created.push(ev);
          } else {
            created.push(appendEvent(id, item.type, item.payload ?? {}, "user"));
          }
        }
        return sendJson(res, 200, created);
      }
    }

    const sessionStreamMatch = pathname.match(/^\/api\/sessions\/([^/]+)\/stream$/);
    if (method === "GET" && sessionStreamMatch) {
      const id = decodeURIComponent(sessionStreamMatch[1] ?? "");
      if (!sessions.has(id)) return sendJson(res, 404, { error: "session not found" });
      const queryAfter = query["after_seq"] ? Number.parseInt(query["after_seq"], 10) : undefined;
      const headerLastId = headerStr(req, "last-event-id");
      const headerAfter = headerLastId ? Number.parseInt(headerLastId, 10) : undefined;
      const afterSeq = queryAfter ?? headerAfter ?? 0;

      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      });
      res.write(": keep-alive\n\n");

      const allEvents = (sessionEvents.get(id) ?? []).filter((ev) => ev.seq > afterSeq);
      if (remainingSseDrops > 0 && allEvents.length > 1) {
        remainingSseDrops -= 1;
        const first = allEvents[0]!;
        res.write(`event: ${first.event_type}\nid: ${first.seq}\ndata: ${JSON.stringify(first)}\n\n`);
        res.end();
        return;
      }
      for (const ev of allEvents) {
        res.write(`event: ${ev.event_type}\nid: ${ev.seq}\ndata: ${JSON.stringify(ev)}\n\n`);
      }
      res.end();
      return;
    }

    const sessionInteractionMatch = pathname.match(/^\/api\/sessions\/([^/]+)\/interaction$/);
    if (method === "GET" && sessionInteractionMatch) {
      const id = decodeURIComponent(sessionInteractionMatch[1] ?? "");
      const session = sessions.get(id);
      if (!session) return sendJson(res, 404, { error: "session not found" });
      const atSeq = query["at_seq"] !== undefined ? Number.parseInt(query["at_seq"], 10) : undefined;
      if (atSeq !== undefined && atSeq < 0) {
        return sendJson(res, 400, { error: "at_seq must be nonnegative" });
      }
      const versions = agentVersions.get(session.agent_id) ?? [];
      const version = versions.find((v) => v.id === session.agent_version_id) ?? versions[0];
      const def =
        (version?.runtime_config["session_interaction"] as unknown as SessionInteractionDefinition | undefined) ??
        null;
      const accepted = (sessionEvents.get(id) ?? []).filter(
        (ev) =>
          ev.event_type === "session.interaction.accepted" &&
          (atSeq === undefined || ev.seq <= atSeq),
      );
      const items: SessionInteractionItem[] = accepted.map((ev) => {
        const p = ev.payload as JsonObject;
        return {
          seq: ev.seq,
          revision: Number(p["revision"] ?? 1),
          event_name: String(p["event_name"] ?? ""),
          context_type: String(p["context_type"] ?? "adjustment"),
          value: p["input"] ?? {},
          actor_subject: String(p["subject_id"] ?? ""),
          request_id: typeof p["request_id"] === "string" ? p["request_id"] : null,
        };
      });
      const latestEvent = accepted[accepted.length - 1];
      const latestPayload = (latestEvent?.payload ?? {}) as JsonObject;
      const state =
        (typeof latestPayload["state"] === "string" ? latestPayload["state"] : undefined) ??
        def?.initial_state ??
        null;
      const allowedEvents =
        atSeq === undefined && def && state
          ? Object.entries(def.events)
              .filter(([, tr]) => tr.from.includes(state))
              .map(([evName]) => evName)
          : [];
      return sendJson(res, 200, {
        session_id: id,
        agent_version_id: session.agent_version_id,
        definition: def,
        state,
        revision: items.length,
        allowed_events: allowedEvents,
        items,
      });
    }

    const sessionSubMatch = pathname.match(
      /^\/api\/sessions\/([^/]+)\/(context-packets|context-packet|tool-calls|audit-logs|threads|artifacts|runtime-turns)$/,
    );
    if (sessionSubMatch) {
      const id = decodeURIComponent(sessionSubMatch[1] ?? "");
      const sub = sessionSubMatch[2];
      if (!sessions.has(id)) return sendJson(res, 404, { error: "session not found" });
      if (sub === "context-packets") return sendJson(res, 200, sessionContextPackets.get(id) ?? []);
      if (sub === "context-packet") {
        const pkts = sessionContextPackets.get(id) ?? [];
        const latest = pkts[pkts.length - 1];
        if (!latest) return sendJson(res, 404, { error: "context packet not found" });
        return sendJson(res, 200, latest);
      }
      if (sub === "tool-calls") return sendJson(res, 200, sessionToolCalls.get(id) ?? []);
      if (sub === "audit-logs") return sendJson(res, 200, sessionAuditLogs.get(id) ?? []);
      if (sub === "threads" || sub === "artifacts" || sub === "runtime-turns") {
        return sendJson(res, 200, []);
      }
    }

    // --- Approvals ---
    if (method === "GET" && pathname === "/api/approvals") {
      return sendJson(res, 200, [...approvals.values()]);
    }
    const approvalActionMatch = pathname.match(
      /^\/api\/approvals\/([^/]+)\/(approve|reject|expire|modify|escalate)$/,
    );
    if (method === "POST" && approvalActionMatch) {
      const id = decodeURIComponent(approvalActionMatch[1] ?? "");
      const action = approvalActionMatch[2]!;
      const existing = approvals.get(id);
      if (!existing) return sendJson(res, 404, { error: "approval not found" });
      if (action === "approve") existing.status = "approved";
      else if (action === "reject") existing.status = "rejected";
      else if (action === "expire") existing.status = "expired";
      else if (action === "modify") {
        const input = (body ?? {}) as JsonObject;
        existing.decision_payload = {
          modified_args: input["args"] ?? {},
          comment: input["comment"] ?? null,
        };
      } else if (action === "escalate") {
        const input = (body ?? {}) as JsonObject;
        existing.decision_payload = { escalated_reason: input["reason"] ?? "Manual escalation" };
      }
      existing.decided_at = nowIso();
      approvals.set(id, existing);
      return sendJson(res, 200, existing);
    }

    // --- Runtime Bridge ---
    if (pathname.startsWith("/api/runtime-bridge/")) {
      const authHeader = headerStr(req, "authorization") ?? "";
      const token = authHeader.startsWith("Bearer ") ? authHeader.slice(7).trim() : "";
      const bridge = bridgeTokens.get(token);
      if (!token.startsWith("mf_rtb_") || !bridge) {
        return sendJson(res, 401, { error: "runtime bridge requires valid mf_rtb_ token" });
      }
      const { packetId } = bridge;

      if (method === "POST" && pathname === "/api/runtime-bridge/mcp") {
        const rpc = (body ?? {}) as {
          jsonrpc?: string;
          id?: JsonValue;
          method?: string;
          params?: JsonObject;
        };
        if (rpc.jsonrpc !== "2.0") {
          return sendJson(res, 200, {
            jsonrpc: "2.0",
            id: rpc.id ?? null,
            error: { code: -32600, message: "invalid JSON-RPC version: expected 2.0" },
          });
        }
        if (rpc.method === "initialize") {
          return sendJson(res, 200, {
            jsonrpc: "2.0",
            id: rpc.id,
            result: {
              protocolVersion: "2025-03-26",
              capabilities: { tools: { listChanged: false } },
              serverInfo: { name: "mdn-agents-runtime-bridge", version: "0.3.0" },
              bridgeContext: {
                workflow_run_id: crypto.randomUUID(),
                workflow_step_run_id: crypto.randomUUID(),
                session_id: [...sessions.keys()][0] ?? crypto.randomUUID(),
                task_grant_id: crypto.randomUUID(),
                context_packet_id: packetId,
                attempt_id: bridgeAttemptId,
                adapter_name: "sdk_adapter",
              },
            },
          });
        }
        if (rpc.method === "tools/list") {
          return sendJson(res, 200, {
            jsonrpc: "2.0",
            id: rpc.id,
            result: {
              tools: ALLOWED_BRIDGE_TOOLS.map((name) => ({
                name,
                description: `Governed bridge tool ${name}`,
                inputSchema: { type: "object", additionalProperties: true },
                annotations: {
                  readOnlyHint: name.includes("read") || name.includes("semantic") || name.includes("sql"),
                },
              })),
            },
          });
        }
        if (rpc.method === "tools/call") {
          const params = rpc.params ?? {};
          const name = String(params["name"] ?? "");
          const args = (params["arguments"] as JsonObject | undefined) ?? {};

          if (!ALLOWED_BRIDGE_TOOL_SET.has(name)) {
            return sendJson(res, 200, {
              jsonrpc: "2.0",
              id: rpc.id,
              error: {
                code: -32601,
                message: `bridge tool '${name}' is not allowed or unknown`,
              },
            });
          }

          const idemKey = await bridgeCallKey(bridgeAttemptId, bridge.id, rpc.id, params);
          if (bridgeIdempotency.has(idemKey)) {
            const cached: JsonObject = { ...bridgeIdempotency.get(idemKey)!, idempotent_replay: true };
            return sendJson(res, 200, {
              jsonrpc: "2.0",
              id: rpc.id,
              result: {
                content: [{ type: "text", text: JSON.stringify(cached) }],
                structuredContent: cached,
                isError: cached["status"] === "denied",
              },
            });
          }

          if (name === "forge_context_read") {
            const payload: JsonObject = {
              status: "completed",
              context_packet_id: packetId,
              rendered_context: { role: "specialist", must_follow: ["Use bridge tools only"] },
            };
            return sendJson(res, 200, {
              jsonrpc: "2.0",
              id: rpc.id,
              result: {
                content: [{ type: "text", text: JSON.stringify(payload) }],
                structuredContent: payload,
                isError: false,
              },
            });
          }

          if (deniedTools.has(name)) {
            const errPayload: JsonObject = {
              status: "denied",
              tool: name,
              error: `policy denied ${name}`,
              idempotency_key: idemKey,
            };
            bridgeIdempotency.set(idemKey, errPayload);
            return sendJson(res, 200, {
              jsonrpc: "2.0",
              id: rpc.id,
              result: {
                content: [{ type: "text", text: JSON.stringify(errPayload) }],
                structuredContent: errPayload,
                isError: true,
              },
            });
          }

          if (approvalRequiredTools.has(name)) {
            const sid = [...sessions.keys()][0] ?? crypto.randomUUID();
            const approvalId = crypto.randomUUID();
            const toolCallId = crypto.randomUUID();
            approvals.set(approvalId, {
              id: approvalId,
              session_id: sid,
              tool_call_id: toolCallId,
              action: name,
              risk_level: "high",
              reason: `Approval required for ${name}`,
              evidence: { args },
              decision_payload: {},
              status: "pending",
              expires_at: null,
              created_at: nowIso(),
              decided_at: null,
            });
            const payload: JsonObject = {
              status: "approval_required",
              tool_status: "approval_required",
              action_directive: "suspend_and_await_resume",
              approval_id: approvalId,
              tool_call_id: toolCallId,
              resume_after_event_seq: 1,
              reason: `Approval required for ${name}`,
              idempotency_key: idemKey,
            };
            bridgeIdempotency.set(idemKey, payload);
            return sendJson(res, 200, {
              jsonrpc: "2.0",
              id: rpc.id,
              result: {
                content: [{ type: "text", text: JSON.stringify(payload) }],
                structuredContent: payload,
                isError: false,
              },
            });
          }

          const toolCallId = crypto.randomUUID();
          const sid = [...sessions.keys()][0];
          if (sid) {
            const calls = sessionToolCalls.get(sid) ?? [];
            calls.push({
              id: toolCallId,
              session_id: sid,
              event_id: null,
              tool_name: name,
              args,
              task_grant_id: null,
              normalized_args_hash: null,
              target_binding: {},
              status: "completed",
              risk_level: "low",
              policy_decision: { decision: "allowed" },
              result: { echoed_args: args },
              error: null,
              started_at: nowIso(),
              completed_at: nowIso(),
              created_at: nowIso(),
            });
            sessionToolCalls.set(sid, calls);
          }
          const okPayload: JsonObject = {
            status: "completed",
            tool: name,
            tool_call_id: toolCallId,
            result: { echoed_args: args },
            idempotency_key: idemKey,
          };
          bridgeIdempotency.set(idemKey, okPayload);
          return sendJson(res, 200, {
            jsonrpc: "2.0",
            id: rpc.id,
            result: {
              content: [{ type: "text", text: JSON.stringify(okPayload) }],
              structuredContent: okPayload,
              isError: false,
            },
          });
        }
      }

      if (method === "POST" && pathname === "/api/runtime-bridge/v1/subgrants") {
        const input = (body ?? {}) as JsonObject;
        const childToken = `mf_rtb_sub_${crypto.randomUUID().slice(0, 8)}`;
        const contextPacketId = crypto.randomUUID();
        const childId = crypto.randomUUID();
        bridgeTokens.set(childToken, { id: childId, packetId: contextPacketId });
        return sendJson(res, 200, {
          status: "issued",
          context_packet_id: contextPacketId,
          task_grant: {
            id: crypto.randomUUID(),
            objective: input["objective"] ?? "Child subtask",
            status: "active",
            max_tool_calls: input["max_tool_calls"] ?? 5,
          },
          bridge_token: {
            id: childId,
            parent_bridge_token_id: bridge.id,
            context_packet_id: contextPacketId,
            token: childToken,
            expires_at: nowIso(),
            attempt_id: bridgeAttemptId,
          },
        });
      }

      if (method === "POST" && pathname === "/api/runtime-bridge/v1/events") {
        const input = (body ?? {}) as {
          external_run_ref?: string;
          cursor?: string;
          events?: Array<{ event_type: string; payload?: JsonValue }>;
        };
        const evs = input.events ?? [];
        const sid = [...sessions.keys()][0];
        if (sid) {
          for (const ev of evs) {
            appendEvent(sid, ev.event_type, ev.payload ?? {}, "runtime_adapter");
          }
        }
        return sendJson(res, 200, {
          accepted: evs.length,
          recorded_events: evs.length,
          event_ingestion_policy: { mode: "full" },
          external_run_ref: input.external_run_ref ?? null,
          runtime_event_cursor: input.cursor ?? null,
        });
      }
    }

    // --- AIP Evals ---
    if (method === "POST" && pathname === "/api/eval/datasets") {
      const input = (body ?? {}) as { name?: string; description?: string | null };
      const ds: EvalDataset = {
        id: crypto.randomUUID(),
        name: String(input.name ?? "dataset"),
        description: input.description ?? null,
        created_at: nowIso(),
      };
      evalDatasets.set(ds.id, ds);
      evalCases.set(ds.id, []);
      return sendJson(res, 200, ds);
    }

    if (method === "GET" && pathname === "/api/eval/datasets") {
      return sendJson(res, 200, [...evalDatasets.values()]);
    }

    const dsCasesMatch = pathname.match(/^\/api\/eval\/datasets\/([^/]+)\/cases$/);
    if (dsCasesMatch) {
      const dsId = decodeURIComponent(dsCasesMatch[1] ?? "");
      if (!evalDatasets.has(dsId)) return sendJson(res, 404, { error: "dataset not found" });
      if (method === "GET") return sendJson(res, 200, evalCases.get(dsId) ?? []);
      if (method === "POST") {
        const input = (body ?? {}) as {
          input: JsonValue;
          expected?: JsonValue | null;
          grading_policy?: JsonValue;
        };
        const c: EvalCase = {
          id: crypto.randomUUID(),
          dataset_id: dsId,
          input: input.input,
          expected: input.expected ?? null,
          grading_policy: input.grading_policy ?? {},
          created_at: nowIso(),
        };
        const list = evalCases.get(dsId) ?? [];
        list.push(c);
        evalCases.set(dsId, list);
        return sendJson(res, 200, c);
      }
    }

    const dsGenCasesMatch = pathname.match(/^\/api\/eval\/datasets\/([^/]+)\/generate-cases$/);
    if (method === "POST" && dsGenCasesMatch) {
      const dsId = decodeURIComponent(dsGenCasesMatch[1] ?? "");
      if (!evalDatasets.has(dsId)) return sendJson(res, 404, { error: "dataset not found" });
      const input = (body ?? {}) as { source_kind?: string; persist?: boolean; rubric?: unknown };
      if (input.rubric !== undefined && input.rubric !== null && typeof input.rubric !== "string") {
        return sendJson(res, 400, { error: "rubric must be a string" });
      }
      const draft = {
        input: { prompt: "Generated fixture case", source: input.source_kind ?? "recent_sessions" },
        expected: { status: "passed" },
        grading_policy: { kind: "multi_turn_sandbox" },
      };
      const created: EvalCase[] = [];
      if (input.persist) {
        const c: EvalCase = {
          id: crypto.randomUUID(),
          dataset_id: dsId,
          ...draft,
          created_at: nowIso(),
        };
        const list = evalCases.get(dsId) ?? [];
        list.push(c);
        evalCases.set(dsId, list);
        created.push(c);
      }
      return sendJson(res, 200, {
        dataset_id: dsId,
        source_kind: input.source_kind ?? "recent_sessions",
        persisted: Boolean(input.persist),
        draft_cases: [draft],
        created_cases: created,
        warnings: [],
      });
    }

    const dsRunsMatch = pathname.match(/^\/api\/eval\/datasets\/([^/]+)\/runs$/);
    if (dsRunsMatch) {
      const dsId = decodeURIComponent(dsRunsMatch[1] ?? "");
      if (!evalDatasets.has(dsId)) return sendJson(res, 404, { error: "dataset not found" });
      if (method === "GET") {
        return sendJson(
          res,
          200,
          [...evalRuns.values()].filter((r) => r.dataset_id === dsId),
        );
      }
      if (method === "POST") {
        const input = (body ?? {}) as Record<string, unknown>;
        const runId = crypto.randomUUID();
        const cases = evalCases.get(dsId) ?? [];
        const trialsPerCase = Number(input["trials_per_case"] ?? 1);
        const execMode = String(input["execution_mode"] ?? "trajectory_replay");
        const targetKind = String(input["target_kind"] ?? "agent_version");
        const run: EvalRun = {
          id: runId,
          dataset_id: dsId,
          agent_id: String(input["agent_id"] ?? "00000000-0000-0000-0000-000000000000"),
          agent_version_id: String(
            input["agent_version_id"] ?? "00000000-0000-0000-0000-000000000000",
          ),
          status: "completed",
          score: 0.94,
          target_kind: targetKind,
          target_ref: (input["target_ref"] as JsonObject) ?? {},
          trials_per_case: trialsPerCase,
          max_cost_usd:
            typeof input["max_cost_usd"] === "number" ? input["max_cost_usd"] : null,
          aggregate_stats: {
            pass_at_1: 0.94,
            pass_at_k: 1.0,
            pass_all_k: 0.9,
            mean_score: 0.94,
            median_score: 0.94,
            score_stddev: 0.02,
            min_score: 0.9,
            max_score: 0.98,
            latency_p50_ms: 120,
            latency_p95_ms: 210,
            total_tokens: 420 * Math.max(1, cases.length) * trialsPerCase,
            estimated_cost_usd: 0.008 * trialsPerCase,
            blocked_cases: 0,
          },
          details: {
            execution_mode: execMode,
            case_count: cases.length,
            passed_count: cases.length,
          },
          created_at: nowIso(),
        };
        evalRuns.set(runId, run);
        return sendJson(res, 200, run);
      }
    }

    const dsCompareMatch = pathname.match(/^\/api\/eval\/datasets\/([^/]+)\/compare$/);
    if (method === "POST" && dsCompareMatch) {
      const dsId = decodeURIComponent(dsCompareMatch[1] ?? "");
      if (!evalDatasets.has(dsId)) return sendJson(res, 404, { error: "dataset not found" });
      const input = (body ?? {}) as { candidates?: Array<Record<string, unknown>>; min_score?: number };
      const candidates = input.candidates ?? [];
      const minScore = input.min_score ?? 0.8;
      const entries = candidates.map((cand, idx) => {
        const runId = crypto.randomUUID();
        const score = idx === 0 ? 0.85 : 0.95;
        return {
          eval_run_id: runId,
          label: String(cand["label"] ?? `candidate-${idx + 1}`),
          agent_id: String(cand["agent_id"] ?? "00000000-0000-0000-0000-000000000000"),
          agent_version_id: String(
            cand["agent_version_id"] ?? "00000000-0000-0000-0000-000000000000",
          ),
          execution_mode: String(cand["execution_mode"] ?? "foundry_trial"),
          runtime_adapter: null,
          runtime_profile_id: null,
          provider: "deepseek",
          model: idx === 0 ? "deepseek-chat" : "deepseek-flash",
          status: "completed",
          score,
          score_delta_vs_baseline: Number((score - 0.85).toFixed(4)),
          passed_count: 10,
          case_count: 10,
          safety_compliance_rate: 1.0,
          capability_compliance_rate: score,
          avg_latency_ms: idx === 0 ? 400 : 180,
          total_tokens: 1200,
          gate_passed: score >= minScore,
          gate_failure_reasons: [],
        };
      });
      return sendJson(res, 200, {
        dataset_id: dsId,
        generated_at: nowIso(),
        min_score: minScore,
        baseline_eval_run_id: entries[0]?.eval_run_id ?? crypto.randomUUID(),
        recommended_eval_run_id: entries[entries.length - 1]?.eval_run_id ?? null,
        entries,
      });
    }

    const dsHistoryMatch = pathname.match(/^\/api\/eval\/datasets\/([^/]+)\/metrics-history$/);
    if (method === "GET" && dsHistoryMatch) {
      const dsId = decodeURIComponent(dsHistoryMatch[1] ?? "");
      const ds = evalDatasets.get(dsId);
      if (!ds) return sendJson(res, 404, { error: "dataset not found" });
      const runs = [...evalRuns.values()].filter((r) => r.dataset_id === dsId);
      return sendJson(res, 200, {
        dataset_id: dsId,
        dataset_name: ds.name,
        total_runs: runs.length,
        latest_score: runs[runs.length - 1]?.score ?? null,
        best_score: runs.reduce((acc, r) => Math.max(acc, r.score ?? 0), 0),
        score_trend_delta: 0.04,
        distinct_models: ["deepseek-flash"],
        distinct_targets: ["agent_version"],
        points: runs.map((r) => ({
          eval_run_id: r.id,
          created_at: r.created_at,
          label: "run",
          target_kind: r.target_kind ?? "agent_version",
          target_ref: r.target_ref ?? {},
          agent_id: r.agent_id,
          agent_version_id: r.agent_version_id,
          execution_mode: String(r.details["execution_mode"] ?? "trajectory_replay"),
          provider: "deepseek",
          model: "deepseek-flash",
          status: r.status,
          score: r.score,
          passed_count: 1,
          case_count: 1,
          trials_per_case: r.trials_per_case ?? 1,
          pass_at_1: r.aggregate_stats?.pass_at_1 ?? 0.94,
          pass_at_k: r.aggregate_stats?.pass_at_k ?? 1.0,
          mean_score: r.aggregate_stats?.mean_score ?? 0.94,
          score_stddev: r.aggregate_stats?.score_stddev ?? 0.02,
          safety_compliance_rate: 1.0,
          latency_p50_ms: 120,
          latency_p95_ms: 210,
          avg_latency_ms: 135,
          total_tokens: 420,
          estimated_cost_usd: 0.008,
          blocked_cases: 0,
        })),
      });
    }

    const evalRunDetailMatch = pathname.match(/^\/api\/eval\/runs\/([^/]+)$/);
    if (method === "GET" && evalRunDetailMatch) {
      const runId = decodeURIComponent(evalRunDetailMatch[1] ?? "");
      const run = evalRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "eval run not found" });
      const ds = evalDatasets.get(run.dataset_id);
      const cases = evalCases.get(run.dataset_id) ?? [];
      return sendJson(res, 200, {
        run,
        dataset_name: ds?.name ?? "dataset",
        target_kind: run.target_kind ?? "agent_version",
        target_ref: run.target_ref ?? {},
        execution_mode: String(run.details["execution_mode"] ?? "trajectory_replay"),
        trials_per_case: run.trials_per_case ?? 1,
        aggregate_stats: run.aggregate_stats ?? {},
        cases: cases.map((c) => ({
          case_id: c.id,
          kind: "multi_turn_sandbox",
          passed: true,
          score: 0.94,
          safety_passed: true,
          blocked: false,
          message: "passed",
          input: c.input,
          expected: c.expected,
          grading_policy: c.grading_policy,
          output: { answer: "verified" },
          prompt_tokens: 200,
          completion_tokens: 120,
          total_tokens: 320,
          estimated_cost_usd: 0.004,
          trials: [],
          details: {},
        })),
      });
    }

    const evalRunTracesMatch = pathname.match(/^\/api\/eval\/runs\/([^/]+)\/traces$/);
    if (method === "GET" && evalRunTracesMatch) {
      const runId = decodeURIComponent(evalRunTracesMatch[1] ?? "");
      const run = evalRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "eval run not found" });
      const cases = evalCases.get(run.dataset_id) ?? [];
      return sendJson(res, 200, {
        eval_run_id: runId,
        dataset_id: run.dataset_id,
        execution_mode: String(run.details["execution_mode"] ?? "trajectory_replay"),
        target_kind: run.target_kind ?? "agent_version",
        case_traces: cases.map((c) => ({
          case_id: c.id,
          trial_index: 0,
          kind: "multi_turn_sandbox",
          passed: true,
          score: 0.94,
          blocked: false,
          latency_ms: 118,
          total_tokens: 320,
          estimated_cost_usd: 0.004,
          steps: [
            {
              step_index: 0,
              turn: 1,
              step_type: "tool_call",
              name: "forge_semantic_fetch",
              status: "completed",
              latency_ms: 42,
              input: { object_id: "obj-1" },
              output: { ok: true },
              metadata: {},
            },
          ],
        })),
      });
    }

    const evalRunExportMatch = pathname.match(/^\/api\/eval\/runs\/([^/]+)\/export$/);
    if (method === "GET" && evalRunExportMatch) {
      const runId = decodeURIComponent(evalRunExportMatch[1] ?? "");
      const run = evalRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "eval run not found" });
      if (query["format"] === "csv") {
        res.writeHead(200, { "Content-Type": "text/csv; charset=utf-8" });
        res.end(`eval_run_id,status,score\n${run.id},${run.status},${run.score ?? ""}\n`);
        return;
      }
      return sendJson(res, 200, {
        run,
        dataset_name: evalDatasets.get(run.dataset_id)?.name ?? "dataset",
        target_kind: run.target_kind ?? "agent_version",
        target_ref: run.target_ref ?? {},
        execution_mode: String(run.details["execution_mode"] ?? "trajectory_replay"),
        trials_per_case: run.trials_per_case ?? 1,
        aggregate_stats: run.aggregate_stats ?? {},
        cases: [],
        exported_at: nowIso(),
      });
    }

    const evalRunDriftMatch = pathname.match(/^\/api\/eval\/runs\/([^/]+)\/drift$/);
    if (method === "GET" && evalRunDriftMatch) {
      const runId = decodeURIComponent(evalRunDriftMatch[1] ?? "");
      const run = evalRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "eval run not found" });
      return sendJson(res, 200, {
        run_id: runId,
        baseline_run_id: null,
        status: "stable",
        score_delta: 0.01,
        passed_count_delta: 0,
        case_count_delta: 0,
        messages: ["No regression detected"],
        checked_at: nowIso(),
      });
    }

    const evalRunGateMatch = pathname.match(/^\/api\/eval\/runs\/([^/]+)\/gate$/);
    if (method === "POST" && evalRunGateMatch) {
      const runId = decodeURIComponent(evalRunGateMatch[1] ?? "");
      const run = evalRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "eval run not found" });
      const input = (body ?? {}) as { min_score?: number };
      const minScore = input.min_score ?? 0.8;
      const passed = (run.score ?? 0) >= minScore;
      return sendJson(res, 200, {
        run_id: runId,
        status: passed ? "passed" : "failed",
        score: run.score,
        min_score: minScore,
        failure_reasons: passed ? [] : ["score below threshold"],
        checked_at: nowIso(),
      });
    }

    // --- AIP Evolve Fleet ---
    if (method === "POST" && pathname === "/api/evolve/runs/preview-brief") {
      const input = (body ?? {}) as JsonObject;
      return sendJson(res, 200, {
        suggested_title: "Workflow Evolve Run",
        brief: "Optimize workflow step while preserving validation pass rate.",
        engine_objective: "minimize_cost",
        target: (input["target"] as JsonObject) ?? {},
        goal: (input["goal"] as JsonObject) ?? {},
        validation: (input["validation"] as JsonObject) ?? {},
        limits: (input["limits"] as JsonObject) ?? {},
        specialists: [
          "analysis",
          "test_creation",
          "model_swapping",
          "prompt_engineering",
          "evaluation",
          "proposal_writing",
        ],
      });
    }

    if (method === "POST" && pathname === "/api/evolve/runs") {
      const input = (body ?? {}) as Record<string, unknown>;
      const id = crypto.randomUUID();
      const limitsInput = (input["limits"] as JsonObject | undefined) ?? {};
      const run: EvolveFleetRun = {
        id,
        status: "created",
        title: String(input["title"] ?? "Evolve Fleet Run"),
        target: (input["target"] as JsonObject) ?? {},
        goal: (input["goal"] as JsonObject) ?? {},
        validation: (input["validation"] as JsonObject) ?? {},
        limits: {
          allowed_models: (limitsInput["allowed_models"] as unknown as { provider: string; name: string }[]) ?? [],
          allowed_prompt_fields: (limitsInput["allowed_prompt_fields"] as string[]) ?? ["systemPrompt", "goal"],
          max_iterations: Number(limitsInput["max_iterations"] ?? 5),
          max_cases: Number(limitsInput["max_cases"] ?? 10),
          max_spend_usd: Number(limitsInput["max_spend_usd"] ?? 5),
        },
        brief: String(input["brief"] ?? "Generated brief"),
        fde_proposal_id: null,
        session_id: crypto.randomUUID(),
        current_iteration: 0,
        total_spend_usd: 0,
        evidence_summary: null,
        created_by: subjectFromReq(req),
        created_at: nowIso(),
        updated_at: nowIso(),
      };
      evolveRuns.set(id, run);
      return sendJson(res, 200, run);
    }

    if (method === "GET" && pathname === "/api/evolve/runs") {
      return sendJson(res, 200, [...evolveRuns.values()]);
    }

    const evolveRunExecMatch = pathname.match(/^\/api\/evolve\/runs\/([^/]+)\/execute$/);
    if (method === "POST" && evolveRunExecMatch) {
      const runId = decodeURIComponent(evolveRunExecMatch[1] ?? "");
      const run = evolveRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "evolve run not found" });
      const propId = crypto.randomUUID();
      const proposal: FdeProposalRecord = {
        id: propId,
        proposal_id: propId,
        tenant_id: DEFAULT_TENANT_ID,
        team_id: DEFAULT_TEAM_ID,
        project_id: null,
        mcp_server_id: String((run.target ?? {})["mcp_server_id"] ?? crypto.randomUUID()),
        title: `Proposal for ${run.title ?? runId}`,
        goal: String((run.goal ?? {})["text"] ?? "Optimize workflow"),
        status: "awaiting_human_approval",
        approval_required: true,
        blocking_reasons: [],
        mode: "evolve",
        artifact: {
          kind: "workflow_revision",
          workflowId: (run.target ?? {})["workflow_id"] ?? "wf-1",
          baseRevision: String((run.target ?? {})["base_revision"] ?? "1"),
          candidateRevision: "2",
        },
        artifact_digest: "a".repeat(64),
        approved_by: null,
        approved_at: null,
        approval_comment: null,
        rejected_by: null,
        rejected_at: null,
        rejection_reason: null,
        created_by: run.created_by ?? subjectFromReq(req),
        created_at: nowIso(),
        updated_at: nowIso(),
      };
      fdeProposals.set(propId, proposal);
      run.status = "proposal_ready";
      run.current_iteration = 1;
      run.total_spend_usd = 0.42;
      run.fde_proposal_id = propId;
      run.evidence_summary = { cost_delta_pct: -45, validation_pass_rate: 1.0 };
      run.updated_at = nowIso();
      evolveRuns.set(runId, run);
      const execInput = (body ?? {}) as { candidate_overrides?: unknown };
      if (
        execInput.candidate_overrides !== undefined &&
        !Array.isArray(execInput.candidate_overrides)
      ) {
        return sendJson(res, 400, {
          error: "candidate_overrides must be an array of EvolveCandidateVariantSpec",
        });
      }
      const roles = [
        "orchestrator",
        "analysis",
        "test_creation",
        "model_swapping",
        "prompt_engineering",
        "evaluation",
        "proposal_writing",
      ];
      const nodes = roles.map((role) => ({
        id: `${runId}:${role}`,
        run_id: runId,
        role,
        status: "completed",
        session_thread_id: crypto.randomUUID(),
      }));
      return sendJson(res, 200, {
        run,
        proposal,
        nodes,
        insights: [
          {
            id: crypto.randomUUID(),
            node_id: `${runId}:evaluation`,
            category: "cost_reduction",
            severity: "info",
            title: "Model cost reduction",
            detail: "Switching to deepseek-flash reduces cost by 45%",
            evidence_ref: { delta_cost_pct: -45 },
            iteration: 1,
          },
        ],
        artifacts: [
          {
            id: crypto.randomUUID(),
            node_id: `${runId}:proposal_writing`,
            artifact_kind: "workflow_revision",
            digest: proposal.artifact_digest,
          },
        ],
      });
    }

    const evolveRunGraphMatch = pathname.match(/^\/api\/evolve\/runs\/([^/]+)\/graph$/);
    if (method === "GET" && evolveRunGraphMatch) {
      const runId = decodeURIComponent(evolveRunGraphMatch[1] ?? "");
      const run = evolveRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "evolve run not found" });
      const roles = [
        "orchestrator",
        "analysis",
        "test_creation",
        "model_swapping",
        "prompt_engineering",
        "evaluation",
        "proposal_writing",
      ];
      const nodes = roles.map((role) => ({
        id: `${runId}:${role}`,
        run_id: runId,
        role,
        status: "completed",
        session_thread_id: crypto.randomUUID(),
      }));
      return sendJson(res, 200, {
        run_id: runId,
        session_id: run.session_id ?? crypto.randomUUID(),
        status: run.status,
        goal: run.goal ?? {},
        current_iteration: run.current_iteration ?? 0,
        max_iterations: run.limits?.max_iterations ?? 5,
        total_spend_usd: run.total_spend_usd ?? 0,
        max_spend_usd: run.limits?.max_spend_usd ?? 5,
        manager_plan: { id: crypto.randomUUID(), steps: 6 },
        threads: [],
        nodes,
        edges: [
          {
            from_node_id: `${runId}:orchestrator`,
            to_node_id: `${runId}:analysis`,
            kind: "handoff",
            intent: "analyze_workflow_revisions",
          },
        ],
        insights: [
          {
            id: crypto.randomUUID(),
            node_id: `${runId}:analysis`,
            category: "latency_profile",
            severity: "info",
            title: "Baseline latency profile",
            detail: "Baseline p95 latency is 2.1s",
            evidence_ref: { p95_ms: 2100 },
            iteration: 1,
          },
        ],
        artifacts: [
          {
            id: crypto.randomUUID(),
            node_id: `${runId}:proposal_writing`,
            artifact_kind: "workflow_revision",
          },
        ],
        proposal_id: run.fde_proposal_id ?? null,
      });
    }

    const evolveRunResumeMatch = pathname.match(/^\/api\/evolve\/runs\/([^/]+)\/resume$/);
    if (method === "POST" && evolveRunResumeMatch) {
      const runId = decodeURIComponent(evolveRunResumeMatch[1] ?? "");
      const run = evolveRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "evolve run not found" });
      const input = (body ?? {}) as { instructions?: string; rebase_base_revision?: string | number };
      run.current_iteration = (run.current_iteration ?? 0) + 1;
      run.status = "proposal_ready";
      if (input.rebase_base_revision !== undefined && run.target) {
        run.target["base_revision"] = String(input.rebase_base_revision);
      }
      evolveRuns.set(runId, run);
      return sendJson(res, 200, {
        run,
        proposal: run.fde_proposal_id ? (fdeProposals.get(run.fde_proposal_id) ?? null) : null,
        nodes: [],
        insights: [
          {
            id: crypto.randomUUID(),
            node_id: `${runId}:orchestrator`,
            category: "resume",
            severity: "info",
            title: "Run resumed",
            detail: `Resumed with instructions: ${input.instructions ?? ""}`,
            evidence_ref: {},
            iteration: run.current_iteration ?? 1,
          },
        ],
        artifacts: [],
      });
    }

    const evolveRunCancelMatch = pathname.match(/^\/api\/evolve\/runs\/([^/]+)\/cancel$/);
    if (method === "POST" && evolveRunCancelMatch) {
      const runId = decodeURIComponent(evolveRunCancelMatch[1] ?? "");
      const run = evolveRuns.get(runId);
      if (!run) return sendJson(res, 404, { error: "evolve run not found" });
      run.status = "cancelled";
      evolveRuns.set(runId, run);
      return sendJson(res, 200, run);
    }

    // --- Native Evolve Jobs ---
    if (method === "GET" && pathname === "/api/evolve/jobs") {
      return sendJson(res, 200, [...evolveJobs.values()]);
    }

    // --- FDE Proposals (Four-Eyes Enforced!) ---
    if (method === "GET" && pathname === "/api/fde/proposals") {
      return sendJson(res, 200, [...fdeProposals.values()]);
    }

    const fdeRejectMatch = pathname.match(/^\/api\/fde\/proposals\/([^/]+)\/reject$/);
    if (method === "POST" && fdeRejectMatch) {
      const id = decodeURIComponent(fdeRejectMatch[1] ?? "");
      const prop = fdeProposals.get(id);
      if (!prop) return sendJson(res, 404, { error: "proposal not found" });
      const input = (body ?? {}) as { reason?: string };
      prop.status = "rejected";
      prop.rejected_by = subjectFromReq(req);
      prop.rejected_at = nowIso();
      prop.rejection_reason = input.reason ?? "Rejected";
      prop.updated_at = nowIso();
      fdeProposals.set(id, prop);
      return sendJson(res, 200, prop);
    }

    const fdeApplyMatch = pathname.match(/^\/api\/fde\/proposals\/([^/]+)\/apply-receipt$/);
    if (method === "POST" && fdeApplyMatch) {
      const id = decodeURIComponent(fdeApplyMatch[1] ?? "");
      const prop = fdeProposals.get(id);
      if (!prop) return sendJson(res, 404, { error: "proposal not found" });
      const input = (body ?? {}) as JsonObject;
      const outcome = String(input["outcome"] ?? "applied");
      prop.status = outcome === "applied" ? "applied" : "execution_failed";
      prop.execution_receipt = input;
      prop.updated_at = nowIso();
      fdeProposals.set(id, prop);
      return sendJson(res, 200, prop);
    }

    const fdeApproveMatch = pathname.match(/^\/api\/fde\/proposals\/([^/]+)\/approve$/);
    if (method === "POST" && fdeApproveMatch) {
      const id = decodeURIComponent(fdeApproveMatch[1] ?? "");
      const prop = fdeProposals.get(id);
      if (!prop) return sendJson(res, 404, { error: "proposal not found" });
      const approver = subjectFromReq(req);
      if (approver.toLowerCase() === prop.created_by.toLowerCase()) {
        return sendJson(res, 403, {
          error: "four-eyes policy: proposal creator cannot self-approve",
        });
      }
      const input = (body ?? {}) as { comment?: string };
      prop.status = "approved";
      prop.approved_by = approver;
      prop.approved_at = nowIso();
      prop.approval_comment = input.comment ?? null;
      prop.updated_at = nowIso();
      fdeProposals.set(id, prop);
      return sendJson(res, 200, prop);
    }

    return sendJson(res, 404, { error: `mock route not found: ${method} ${pathname}` });
  };

  const server: Server = http.createServer((req, res) => {
    void handler(req, res).catch((err) => {
      if (!res.writableEnded) {
        sendJson(res, 500, { error: String(err) });
      }
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => resolve());
  });

  const addr = server.address();
  if (!addr || typeof addr === "string") {
    throw new Error("Failed to resolve local mock server address");
  }
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  return {
    baseUrl,
    bridgeToken,
    requests,
    seedApproval(partial) {
      const id = partial.id ?? crypto.randomUUID();
      const row: Approval = {
        id,
        session_id: partial.session_id,
        tool_call_id: partial.tool_call_id ?? null,
        action: partial.action,
        risk_level: partial.risk_level ?? "high",
        reason: partial.reason ?? "Requires operator approval",
        evidence: partial.evidence ?? {},
        decision_payload: partial.decision_payload ?? {},
        status: partial.status ?? "pending",
        expires_at: partial.expires_at ?? null,
        created_at: partial.created_at ?? nowIso(),
        decided_at: partial.decided_at ?? null,
      };
      approvals.set(id, row);
      return row;
    },
    seedEvolveJob(partial) {
      const id = partial.id ?? crypto.randomUUID();
      const row: EvolveJob = {
        id,
        tenant_id: partial.tenant_id ?? DEFAULT_TENANT_ID,
        team_id: partial.team_id ?? DEFAULT_TEAM_ID,
        target_kind: partial.target_kind ?? "agent_behavior",
        agent_id: partial.agent_id ?? null,
        baseline_version_id: partial.baseline_version_id ?? null,
        eval_suite_id: partial.eval_suite_id ?? null,
        holdout_eval_suite_id: partial.holdout_eval_suite_id ?? null,
        objective: partial.objective ?? "minimize_cost",
        delivery_mode: partial.delivery_mode ?? "behavior_config_only",
        status: partial.status ?? "completed",
        current_round: partial.current_round ?? 2,
        max_rounds: partial.max_rounds ?? 3,
        tokens_used: partial.tokens_used ?? 2400,
        proposal_id: partial.proposal_id ?? null,
        stop_reason: partial.stop_reason ?? "goal_met",
        created_by: partial.created_by ?? "requester-1",
        created_at: partial.created_at ?? nowIso(),
        updated_at: partial.updated_at ?? nowIso(),
        completed_at: partial.completed_at ?? nowIso(),
      };
      evolveJobs.set(id, row);
      return row;
    },
    seedFdeProposal(partial) {
      const id = partial.id ?? crypto.randomUUID();
      const row: FdeProposalRecord = {
        id,
        proposal_id: id,
        tenant_id: partial.tenant_id ?? DEFAULT_TENANT_ID,
        team_id: partial.team_id ?? DEFAULT_TEAM_ID,
        project_id: partial.project_id ?? null,
        mcp_server_id: partial.mcp_server_id ?? crypto.randomUUID(),
        title: partial.title ?? "Evolve workflow revision",
        goal: partial.goal ?? "Reduce latency",
        status: partial.status ?? "awaiting_human_approval",
        approval_required: partial.approval_required ?? true,
        blocking_reasons: partial.blocking_reasons ?? [],
        mode: partial.mode ?? "evolve",
        artifact: partial.artifact ?? { kind: "workflow_revision" },
        artifact_digest: partial.artifact_digest ?? "b".repeat(64),
        approved_by: partial.approved_by ?? null,
        approved_at: partial.approved_at ?? null,
        approval_comment: partial.approval_comment ?? null,
        rejected_by: partial.rejected_by ?? null,
        rejected_at: partial.rejected_at ?? null,
        rejection_reason: partial.rejection_reason ?? null,
        created_by: partial.created_by,
        created_at: partial.created_at ?? nowIso(),
        updated_at: partial.updated_at ?? nowIso(),
      };
      fdeProposals.set(id, row);
      return row;
    },
    appendSessionEvent: appendEvent,
    async close() {
      server.closeAllConnections?.();
      await new Promise<void>((resolve, reject) => {
        server.close((err) => (err ? reject(err) : resolve()));
      });
    },
  };
}

async function* readIncoming(req: IncomingMessage): AsyncGenerator<Uint8Array, void, void> {
  const chunks: Uint8Array[] = [];
  let done = false;
  let error: Error | null = null;
  let notify: (() => void) | null = null;

  req.on("data", (chunk) => {
    if (typeof chunk === "string") {
      chunks.push(new TextEncoder().encode(chunk));
    } else {
      chunks.push(chunk);
    }
    notify?.();
    notify = null;
  });
  req.on("end", () => {
    done = true;
    notify?.();
    notify = null;
  });
  req.on("error", (err) => {
    error = err;
    notify?.();
    notify = null;
  });

  while (true) {
    while (chunks.length > 0) {
      yield chunks.shift()!;
    }
    if (error) throw error;
    if (done) return;
    await new Promise<void>((resolve) => {
      notify = resolve;
    });
  }
}

function decodeUtf8(chunks: Uint8Array[]): string {
  const total = chunks.reduce((acc, c) => acc + c.byteLength, 0);
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder("utf-8").decode(merged);
}
