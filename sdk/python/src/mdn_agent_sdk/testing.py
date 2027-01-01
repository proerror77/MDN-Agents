from __future__ import annotations

import datetime
import hashlib
import http.server
import json
import re
import threading
import urllib.parse
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, NoReturn

from .client import ALLOWED_BRIDGE_TOOLS, MdnAgentClient
from .errors import MdnBridgePolicyError, MdnValidationError
from .primitives import AgentSpec, validate_json_schema

_ALLOWED_BRIDGE_TOOL_SET = frozenset(ALLOWED_BRIDGE_TOOLS)
_DEFAULT_TENANT_ID = "11111111-1111-4111-8111-111111111111"
_DEFAULT_TEAM_ID = "22222222-2222-4222-8222-222222222222"


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def _bridge_call_key(
    attempt_id: str, token_id: str, rpc_id: Any, params: dict[str, Any]
) -> str:
    for field in ("_meta", "arguments"):
        key = (params.get(field) or {}).get("idempotency_key")
        if isinstance(key, str) and key.strip():
            return key.strip()
    call = {"name": params["name"], "arguments": params.get("arguments", {})}
    canonical = json.dumps(call, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    request_id = json.dumps(rpc_id, ensure_ascii=False) if rpc_id is not None else str(uuid.uuid4())
    return f"attempt:{attempt_id}:token:{token_id}:call:{request_id}:{digest}"


class LocalMockMdnServer:
    """
    Real stdlib `ThreadingHTTPServer` loopback stub speaking exact MDN Agents REST,
    SSE (`?after_seq=` / `Last-Event-ID`), and Runtime Bridge JSON-RPC 2.0 wire contracts.
    """

    def __init__(
        self,
        *,
        bridge_token: str = "mf_rtb_py_local_token",
        approval_required_bridge_tools: set[str] | None = None,
        denied_bridge_tools: set[str] | None = None,
        sse_drop_after_first_event_count: int = 0,
    ) -> None:
        self.bridge_token = bridge_token
        self.approval_required_tools = set(
            approval_required_bridge_tools
            if approval_required_bridge_tools is not None
            else {"forge_tool_file_write", "forge_tool_mcp_call"}
        )
        self.denied_tools = set(denied_bridge_tools or set())
        self._remaining_sse_drops = sse_drop_after_first_event_count
        self._lock = threading.Lock()

        self.requests: list[dict[str, Any]] = []
        self.agents: dict[str, dict[str, Any]] = {}
        self.agent_versions: dict[str, list[dict[str, Any]]] = {}
        self.sessions: dict[str, dict[str, Any]] = {}
        self.session_events: dict[str, list[dict[str, Any]]] = {}
        self.session_context_packets: dict[str, list[dict[str, Any]]] = {}
        self.session_tool_calls: dict[str, list[dict[str, Any]]] = {}
        self.session_audit_logs: dict[str, list[dict[str, Any]]] = {}
        self.approvals: dict[str, dict[str, Any]] = {}
        self.bridge_tokens: set[str] = {bridge_token}
        self._bridge_attempt_id = str(uuid.uuid4())
        self._bridge_token_ids = {bridge_token: str(uuid.uuid4())}
        self._bridge_packets = {bridge_token: str(uuid.uuid4())}
        self.bridge_idempotency: dict[str, dict[str, Any]] = {}
        self.eval_datasets: dict[str, dict[str, Any]] = {}
        self.eval_cases: dict[str, list[dict[str, Any]]] = {}
        self.eval_runs: dict[str, dict[str, Any]] = {}
        self.evolve_runs: dict[str, dict[str, Any]] = {}
        self.evolve_jobs: dict[str, dict[str, Any]] = {}
        self.fde_proposals: dict[str, dict[str, Any]] = {}

        outer = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:
                outer._handle(self, "GET")

            def do_POST(self) -> None:
                outer._handle(self, "POST")

            def do_PATCH(self) -> None:
                outer._handle(self, "PATCH")

            def do_DELETE(self) -> None:
                outer._handle(self, "DELETE")

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        host, port = self._httpd.server_address
        self.base_url = f"http://{host}:{port}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def __enter__(self) -> LocalMockMdnServer:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5.0)

    def seed_evolve_job(self, **overrides: Any) -> dict[str, Any]:
        job_id = str(overrides.get("id") or uuid.uuid4())
        row = {
            "id": job_id,
            "tenant_id": _DEFAULT_TENANT_ID,
            "team_id": _DEFAULT_TEAM_ID,
            "target_kind": "agent_behavior",
            "objective": "minimize_cost",
            "delivery_mode": "behavior_config_only",
            "status": "completed",
            "current_round": 2,
            "max_rounds": 3,
            "tokens_used": 1800,
            "created_by": "requester-1",
            "created_at": _now_iso(),
            "updated_at": _now_iso(),
            **overrides,
        }
        with self._lock:
            self.evolve_jobs[job_id] = row
        return row

    def seed_fde_proposal(self, *, created_by: str, **overrides: Any) -> dict[str, Any]:
        prop_id = str(overrides.get("id") or uuid.uuid4())
        row = {
            "id": prop_id,
            "proposal_id": prop_id,
            "tenant_id": _DEFAULT_TENANT_ID,
            "team_id": _DEFAULT_TEAM_ID,
            "project_id": None,
            "mcp_server_id": str(uuid.uuid4()),
            "title": "Workflow revision proposal",
            "goal": "Reduce cost",
            "status": "awaiting_human_approval",
            "approval_required": True,
            "blocking_reasons": [],
            "mode": "evolve",
            "artifact": {"kind": "workflow_revision"},
            "artifact_digest": "a" * 64,
            "created_by": created_by,
            "created_at": _now_iso(),
            "updated_at": _now_iso(),
            **overrides,
        }
        with self._lock:
            self.fde_proposals[prop_id] = row
        return row

    def append_session_event(
        self, session_id: str, event_type: str, payload: Any, actor_type: str = "user"
    ) -> dict[str, Any]:
        with self._lock:
            return self._append_event_locked(session_id, event_type, payload, actor_type)

    def _append_event_locked(
        self, session_id: str, event_type: str, payload: Any, actor_type: str = "user"
    ) -> dict[str, Any]:
        events = self.session_events.setdefault(session_id, [])
        next_seq = (events[-1]["seq"] + 1) if events else 1
        ev = {
            "id": str(uuid.uuid4()),
            "session_id": session_id,
            "seq": next_seq,
            "parent_event_id": None,
            "actor_type": actor_type,
            "actor_id": None,
            "event_type": event_type,
            "payload": payload,
            "created_at": _now_iso(),
        }
        events.append(ev)
        return ev

    def _send_json(
        self, handler: http.server.BaseHTTPRequestHandler, status: int, payload: Any
    ) -> None:
        encoded = json.dumps(payload).encode("utf-8")
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(encoded)))
        handler.end_headers()
        handler.wfile.write(encoded)

    def _handle(self, handler: http.server.BaseHTTPRequestHandler, method: str) -> None:
        parsed = urllib.parse.urlparse(handler.path)
        pathname = parsed.path
        query = {k: vals[0] for k, vals in urllib.parse.parse_qs(parsed.query).items() if vals}
        headers = {k.lower(): v for k, v in handler.headers.items()}
        length = int(headers.get("content-length", "0") or "0")
        raw_body = handler.rfile.read(length) if length > 0 else b""
        body = json.loads(raw_body.decode("utf-8")) if raw_body.strip() else None
        subject = headers.get("x-mdn-agents-subject", "sdk-operator").strip() or "sdk-operator"

        with self._lock:
            self.requests.append(
                {
                    "method": method,
                    "path": pathname,
                    "query": query,
                    "headers": headers,
                    "body": body,
                }
            )

            # --- Agents ---
            if method == "POST" and pathname == "/api/agents":
                inp = body or {}
                aid = str(uuid.uuid4())
                agent = {
                    "id": aid,
                    "name": inp.get("name", "unnamed"),
                    "kind": inp.get("kind", "managed"),
                    "team_id": inp.get("team_id"),
                    "project_id": inp.get("project_id"),
                    "runtime_profile_id": inp.get("runtime_profile_id"),
                    "agent_role": inp.get("agent_role", "specialist"),
                    "provider": inp.get("provider", "openai"),
                    "model": inp.get("model", "deepseek-flash"),
                    "system_prompt": inp.get("system_prompt", ""),
                    "tools": inp.get("tools", []),
                    "tool_policy": inp.get("tool_policy", {}),
                    "mcp_server_ids": inp.get("mcp_server_ids", []),
                    "skill_ids": inp.get("skill_ids", []),
                    "workflow_pack_ids": inp.get("workflow_pack_ids", []),
                    "remote_computer_profile": inp.get("remote_computer_profile", {}),
                    "semantic_scopes": inp.get("semantic_scopes", {}),
                    "release_state": inp.get("release_state", "draft"),
                    "created_at": _now_iso(),
                }
                self.agents[aid] = agent
                self.agent_versions[aid] = [
                    {
                        "id": str(uuid.uuid4()),
                        "agent_id": aid,
                        "version": 1,
                        "provider": agent["provider"],
                        "model": agent["model"],
                        "system_prompt": agent["system_prompt"],
                        "tools": list(agent["tools"]),
                        "tool_names": list(agent["tools"]),
                        "runtime_config": inp.get("runtime_config", {}),
                        "approval_policy": agent["tool_policy"],
                        "runtime_profile_id": agent["runtime_profile_id"],
                        "runtime_profile_snapshot": {},
                        "mcp_server_ids": list(agent["mcp_server_ids"]),
                        "skill_ids": list(agent["skill_ids"]),
                        "workflow_pack_ids": list(agent["workflow_pack_ids"]),
                        "remote_computer_profile": agent["remote_computer_profile"],
                        "semantic_scopes": agent["semantic_scopes"],
                        "created_at": _now_iso(),
                    }
                ]
                return self._send_json(handler, 200, agent)

            if method == "GET" and pathname == "/api/agents":
                return self._send_json(handler, 200, list(self.agents.values()))

            m = re.match(r"^/api/agents/([^/]+)/versions/(\d+)$", pathname)
            if method == "GET" and m:
                aid, ver_num = urllib.parse.unquote(m.group(1)), int(m.group(2))
                for v in self.agent_versions.get(aid, []):
                    if v["version"] == ver_num:
                        return self._send_json(handler, 200, v)
                return self._send_json(handler, 404, {"error": "agent version not found"})

            m = re.match(r"^/api/agents/([^/]+)/versions$", pathname)
            if m:
                aid = urllib.parse.unquote(m.group(1))
                if aid not in self.agents:
                    return self._send_json(handler, 404, {"error": "agent not found"})
                if method == "GET":
                    return self._send_json(handler, 200, self.agent_versions.get(aid, []))
                if method == "POST":
                    inp = body or {}
                    required = (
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
                    )
                    for req_field in required:
                        if req_field not in inp:
                            return self._send_json(
                                handler, 422, {"error": f"missing required field: {req_field}"}
                            )
                    vers = self.agent_versions.setdefault(aid, [])
                    ver = {
                        "id": str(uuid.uuid4()),
                        "agent_id": aid,
                        "version": len(vers) + 1,
                        "provider": inp["provider"],
                        "model": inp["model"],
                        "system_prompt": inp["system_prompt"],
                        "tools": inp["tools"],
                        "tool_names": inp["tools"],
                        "runtime_config": inp["runtime_config"],
                        "approval_policy": inp["approval_policy"],
                        "runtime_profile_id": inp.get("runtime_profile_id"),
                        "runtime_profile_snapshot": {},
                        "mcp_server_ids": inp["mcp_server_ids"],
                        "skill_ids": inp["skill_ids"],
                        "workflow_pack_ids": inp["workflow_pack_ids"],
                        "remote_computer_profile": inp["remote_computer_profile"],
                        "semantic_scopes": inp["semantic_scopes"],
                        "created_at": _now_iso(),
                    }
                    vers.append(ver)
                    return self._send_json(handler, 200, ver)

            # --- Sessions ---
            if method == "POST" and pathname == "/api/sessions":
                inp = body or {}
                aid = str(inp.get("agent_id", ""))
                vers = self.agent_versions.get(aid, [])
                latest_vid = vers[-1]["id"] if vers else None
                sid = str(uuid.uuid4())
                sess = {
                    "id": sid,
                    "agent_id": aid,
                    "agent_version_id": latest_vid,
                    "environment_id": inp.get("environment_id"),
                    "title": inp.get("title", "SDK Session"),
                    "status": "idle",
                    "mode": inp.get("mode"),
                    "mcp_server_id": inp.get("mcp_server_id"),
                    "target_ontology": inp.get("target_ontology"),
                    "origin": "api",
                    "origin_ref": None,
                    "created_by": subject,
                    "created_at": _now_iso(),
                    "updated_at": _now_iso(),
                }
                self.sessions[sid] = sess
                self.session_events[sid] = []
                self.session_context_packets[sid] = [
                    {
                        "id": str(uuid.uuid4()),
                        "session_id": sid,
                        "agent_id": aid,
                        "agent_version_id": latest_vid,
                        "version": 1,
                        "generated_at": _now_iso(),
                        "policy_reminders": ["Never bypass MDN Runtime Bridge"],
                        "retrieved_objects": [],
                    }
                ]
                self.session_tool_calls[sid] = []
                self.session_audit_logs[sid] = [
                    {
                        "id": str(uuid.uuid4()),
                        "session_id": sid,
                        "actor_type": "user",
                        "action": "session.created",
                        "resource_type": "session",
                        "resource_id": sid,
                        "details": {"agent_id": aid},
                        "created_at": _now_iso(),
                    }
                ]
                msg = inp.get("message")
                if isinstance(msg, str) and msg.strip():
                    self._append_event_locked(sid, "user.message", {"message": msg})
                return self._send_json(handler, 200, sess)

            if method == "GET" and pathname == "/api/sessions":
                rows = list(self.sessions.values())
                if "agent_id" in query:
                    rows = [r for r in rows if r["agent_id"] == query["agent_id"]]
                if "agent_version_id" in query:
                    rows = [r for r in rows if r["agent_version_id"] == query["agent_version_id"]]
                if "origin" in query:
                    rows = [r for r in rows if r["origin"] == query["origin"]]
                if "created_by" in query:
                    rows = [r for r in rows if r["created_by"] == query["created_by"]]
                if "limit" in query:
                    rows = rows[: int(query["limit"])]
                return self._send_json(handler, 200, rows)

            m = re.match(r"^/api/sessions/([^/]+)$", pathname)
            if method == "GET" and m:
                sid = urllib.parse.unquote(m.group(1))
                sess = self.sessions.get(sid)
                if not sess:
                    return self._send_json(handler, 404, {"error": "session not found"})
                return self._send_json(handler, 200, sess)

            m = re.match(r"^/api/sessions/([^/]+)/events$", pathname)
            if m:
                sid = urllib.parse.unquote(m.group(1))
                if sid not in self.sessions:
                    return self._send_json(handler, 404, {"error": "session not found"})
                if method == "GET":
                    return self._send_json(handler, 200, self.session_events.get(sid, []))
                if method == "POST":
                    created = []
                    for item in (body or {}).get("events", []):
                        if item.get("type") == "user.interaction":
                            payload = item.get("payload") or {}
                            accepted = [
                                e
                                for e in self.session_events.get(sid, [])
                                if e["event_type"] == "session.interaction.accepted"
                            ]
                            expected_rev = int(payload.get("expected_revision", 0))
                            if expected_rev != len(accepted):
                                return self._send_json(
                                    handler,
                                    409,
                                    {"error": f"expected_revision {expected_rev} != {len(accepted)}"},
                                )
                            ev = self._append_event_locked(
                                sid,
                                "session.interaction.accepted",
                                {
                                    "request_id": payload.get("request_id"),
                                    "revision": len(accepted) + 1,
                                    "event_name": payload.get("event_name"),
                                    "input": payload.get("input"),
                                    "state": "review",
                                    "context_type": "adjustment",
                                    "subject_id": subject,
                                },
                            )
                            created.append(ev)
                        else:
                            created.append(
                                self._append_event_locked(
                                    sid, str(item.get("type")), item.get("payload", {})
                                )
                            )
                    return self._send_json(handler, 200, created)

            m = re.match(r"^/api/sessions/([^/]+)/stream$", pathname)
            if method == "GET" and m:
                sid = urllib.parse.unquote(m.group(1))
                if sid not in self.sessions:
                    return self._send_json(handler, 404, {"error": "session not found"})
                after_seq = int(
                    query.get("after_seq", headers.get("last-event-id", "0")) or "0"
                )
                evs = [e for e in self.session_events.get(sid, []) if e["seq"] > after_seq]
                chunks = [": keep-alive\n\n"]
                if self._remaining_sse_drops > 0 and len(evs) > 1:
                    self._remaining_sse_drops -= 1
                    first = evs[0]
                    chunks.append(
                        f"event: {first['event_type']}\nid: {first['seq']}\ndata: {json.dumps(first)}\n\n"
                    )
                else:
                    for ev in evs:
                        chunks.append(
                            f"event: {ev['event_type']}\nid: {ev['seq']}\ndata: {json.dumps(ev)}\n\n"
                        )
                wire = "".join(chunks).encode("utf-8")
                handler.send_response(200)
                handler.send_header("Content-Type", "text/event-stream")
                handler.send_header("Cache-Control", "no-cache")
                handler.send_header("Content-Length", str(len(wire)))
                handler.end_headers()
                handler.wfile.write(wire)
                return

            m = re.match(r"^/api/sessions/([^/]+)/interaction$", pathname)
            if method == "GET" and m:
                sid = urllib.parse.unquote(m.group(1))
                sess = self.sessions.get(sid)
                if not sess:
                    return self._send_json(handler, 404, {"error": "session not found"})
                at_seq = int(query["at_seq"]) if "at_seq" in query else None
                vers = self.agent_versions.get(sess["agent_id"], [])
                ver = next((v for v in vers if v["id"] == sess["agent_version_id"]), vers[0] if vers else None)
                defn = (ver or {}).get("runtime_config", {}).get("session_interaction")
                accepted = [
                    e
                    for e in self.session_events.get(sid, [])
                    if e["event_type"] == "session.interaction.accepted"
                    and (at_seq is None or e["seq"] <= at_seq)
                ]
                items = [
                    {
                        "seq": e["seq"],
                        "revision": e["payload"]["revision"],
                        "event_name": e["payload"]["event_name"],
                        "context_type": e["payload"]["context_type"],
                        "value": e["payload"]["input"],
                        "actor_subject": e["payload"].get("subject_id", ""),
                        "request_id": e["payload"].get("request_id"),
                    }
                    for e in accepted
                ]
                state = (
                    accepted[-1]["payload"].get("state")
                    if accepted
                    else (defn["initial_state"] if defn else None)
                )
                return self._send_json(
                    handler,
                    200,
                    {
                        "session_id": sid,
                        "agent_version_id": sess["agent_version_id"],
                        "definition": defn,
                        "state": state,
                        "revision": len(items),
                        "allowed_events": [],
                        "items": items,
                    },
                )

            m = re.match(
                r"^/api/sessions/([^/]+)/(context-packets|context-packet|tool-calls|audit-logs|threads|artifacts|runtime-turns)$",
                pathname,
            )
            if method == "GET" and m:
                sid, sub = urllib.parse.unquote(m.group(1)), m.group(2)
                if sid not in self.sessions:
                    return self._send_json(handler, 404, {"error": "session not found"})
                if sub == "context-packets":
                    return self._send_json(handler, 200, self.session_context_packets.get(sid, []))
                if sub == "context-packet":
                    pkts = self.session_context_packets.get(sid, [])
                    return self._send_json(handler, 200, pkts[-1]) if pkts else self._send_json(handler, 404, {"error": "not found"})
                if sub == "tool-calls":
                    return self._send_json(handler, 200, self.session_tool_calls.get(sid, []))
                if sub == "audit-logs":
                    return self._send_json(handler, 200, self.session_audit_logs.get(sid, []))
                return self._send_json(handler, 200, [])

            # --- Approvals ---
            if method == "GET" and pathname == "/api/approvals":
                return self._send_json(handler, 200, list(self.approvals.values()))

            m = re.match(r"^/api/approvals/([^/]+)/(approve|reject|expire|modify|escalate)$", pathname)
            if method == "POST" and m:
                aid, act = urllib.parse.unquote(m.group(1)), m.group(2)
                row = self.approvals.get(aid)
                if not row:
                    return self._send_json(handler, 404, {"error": "approval not found"})
                if act == "approve":
                    row["status"] = "approved"
                elif act == "reject":
                    row["status"] = "rejected"
                elif act == "expire":
                    row["status"] = "expired"
                elif act == "modify":
                    row["decision_payload"] = {
                        "modified_args": (body or {}).get("args"),
                        "comment": (body or {}).get("comment"),
                    }
                elif act == "escalate":
                    row["decision_payload"] = {"escalated_reason": (body or {}).get("reason")}
                row["decided_at"] = _now_iso()
                return self._send_json(handler, 200, row)

            # --- Runtime Bridge ---
            if pathname.startswith("/api/runtime-bridge/"):
                auth = headers.get("authorization", "")
                tok = auth[7:].strip() if auth.startswith("Bearer ") else ""
                if not tok.startswith("mf_rtb_") or tok not in self.bridge_tokens:
                    return self._send_json(
                        handler, 401, {"error": "runtime bridge requires valid mf_rtb_ token"}
                    )
                if method == "POST" and pathname == "/api/runtime-bridge/mcp":
                    rpc = body or {}
                    rpc_id = rpc.get("id")
                    rpc_method = rpc.get("method")
                    if rpc_method == "initialize":
                        return self._send_json(
                            handler,
                            200,
                            {
                                "jsonrpc": "2.0",
                                "id": rpc_id,
                                "result": {
                                    "protocolVersion": "2025-03-26",
                                    "capabilities": {"tools": {"listChanged": False}},
                                    "bridgeContext": {
                                        "workflow_run_id": str(uuid.uuid4()),
                                        "workflow_step_run_id": str(uuid.uuid4()),
                                        "session_id": next(iter(self.sessions), str(uuid.uuid4())),
                                        "task_grant_id": str(uuid.uuid4()),
                                        "context_packet_id": self._bridge_packets[tok],
                                        "attempt_id": self._bridge_attempt_id,
                                        "adapter_name": "sdk_program",
                                    },
                                    "serverInfo": {"name": "mdn-agents-runtime-bridge", "version": "0.3.0"},
                                },
                            },
                        )
                    if rpc_method == "tools/list":
                        return self._send_json(
                            handler,
                            200,
                            {
                                "jsonrpc": "2.0",
                                "id": rpc_id,
                                "result": {
                                    "tools": [{"name": t, "description": t} for t in ALLOWED_BRIDGE_TOOLS]
                                },
                            },
                        )
                    if rpc_method == "tools/call":
                        params = rpc.get("params") or {}
                        tname = str(params.get("name", ""))
                        targs = params.get("arguments") or {}
                        if tname not in _ALLOWED_BRIDGE_TOOL_SET:
                            return self._send_json(
                                handler,
                                200,
                                {
                                    "jsonrpc": "2.0",
                                    "id": rpc_id,
                                    "error": {"code": -32601, "message": f"bridge tool '{tname}' denied"},
                                },
                            )
                        idem = _bridge_call_key(
                            self._bridge_attempt_id, self._bridge_token_ids[tok], rpc_id, params
                        )
                        if idem in self.bridge_idempotency:
                            cached = {**self.bridge_idempotency[idem], "idempotent_replay": True}
                            return self._send_json(
                                handler,
                                200,
                                {
                                    "jsonrpc": "2.0",
                                    "id": rpc_id,
                                    "result": {
                                        "content": [{"type": "text", "text": json.dumps(cached)}],
                                        "structuredContent": cached,
                                        "isError": cached.get("status") == "denied",
                                    },
                                },
                            )
                        if tname == "forge_context_read":
                            payload = {
                                "status": "completed",
                                "context_packet_id": self._bridge_packets[tok],
                                "rendered_context": {"role": "specialist"},
                            }
                            return self._send_json(
                                handler,
                                200,
                                {
                                    "jsonrpc": "2.0",
                                    "id": rpc_id,
                                    "result": {
                                        "content": [{"type": "text", "text": json.dumps(payload)}],
                                        "structuredContent": payload,
                                        "isError": False,
                                    },
                                },
                            )
                        if tname in self.denied_tools:
                            err_p = {"status": "denied", "tool": tname, "error": f"policy denied {tname}", "idempotency_key": idem}
                            self.bridge_idempotency[idem] = err_p
                            return self._send_json(
                                handler,
                                200,
                                {
                                    "jsonrpc": "2.0",
                                    "id": rpc_id,
                                    "result": {
                                        "content": [{"type": "text", "text": json.dumps(err_p)}],
                                        "structuredContent": err_p,
                                        "isError": True,
                                    },
                                },
                            )
                        if tname in self.approval_required_tools:
                            sid = next(iter(self.sessions.keys()), str(uuid.uuid4()))
                            aid = str(uuid.uuid4())
                            tcid = str(uuid.uuid4())
                            self.approvals[aid] = {
                                "id": aid,
                                "session_id": sid,
                                "tool_call_id": tcid,
                                "action": tname,
                                "risk_level": "high",
                                "reason": f"Approval required for {tname}",
                                "evidence": {"args": targs},
                                "decision_payload": {},
                                "status": "pending",
                                "created_at": _now_iso(),
                            }
                            payload = {
                                "status": "approval_required",
                                "action_directive": "suspend_and_await_resume",
                                "approval_id": aid,
                                "tool_call_id": tcid,
                                "resume_after_event_seq": 1,
                                "reason": f"Approval required for {tname}",
                                "idempotency_key": idem,
                            }
                            self.bridge_idempotency[idem] = payload
                            return self._send_json(
                                handler,
                                200,
                                {
                                    "jsonrpc": "2.0",
                                    "id": rpc_id,
                                    "result": {
                                        "content": [{"type": "text", "text": json.dumps(payload)}],
                                        "structuredContent": payload,
                                        "isError": False,
                                    },
                                },
                            )
                        tcid = str(uuid.uuid4())
                        sid = next(iter(self.sessions.keys()), None)
                        if sid:
                            self.session_tool_calls.setdefault(sid, []).append(
                                {"id": tcid, "session_id": sid, "tool_name": tname, "args": targs, "status": "completed"}
                            )
                        ok_p = {
                            "status": "completed",
                            "tool": tname,
                            "tool_call_id": tcid,
                            "result": {"echoed_args": targs},
                            "idempotency_key": idem,
                        }
                        self.bridge_idempotency[idem] = ok_p
                        return self._send_json(
                            handler,
                            200,
                            {
                                "jsonrpc": "2.0",
                                "id": rpc_id,
                                "result": {
                                    "content": [{"type": "text", "text": json.dumps(ok_p)}],
                                    "structuredContent": ok_p,
                                    "isError": False,
                                },
                            },
                        )

                if method == "POST" and pathname == "/api/runtime-bridge/v1/subgrants":
                    child_tok = f"mf_rtb_sub_{uuid.uuid4().hex[:8]}"
                    self.bridge_tokens.add(child_tok)
                    self._bridge_token_ids[child_tok] = str(uuid.uuid4())
                    cpid = str(uuid.uuid4())
                    self._bridge_packets[child_tok] = cpid
                    return self._send_json(
                        handler,
                        200,
                        {
                            "status": "issued",
                            "context_packet_id": cpid,
                            "task_grant": {"id": str(uuid.uuid4()), "status": "active"},
                            "bridge_token": {
                                "id": self._bridge_token_ids[child_tok],
                                "parent_bridge_token_id": self._bridge_token_ids[tok],
                                "attempt_id": self._bridge_attempt_id,
                                "context_packet_id": cpid,
                                "token": child_tok,
                                "expires_at": _now_iso(),
                            },
                        },
                    )

                if method == "POST" and pathname == "/api/runtime-bridge/v1/events":
                    evs = (body or {}).get("events", [])
                    sid = next(iter(self.sessions.keys()), None)
                    if sid:
                        for ev in evs:
                            self._append_event_locked(
                                sid, str(ev.get("event_type")), ev.get("payload", {}), "runtime_adapter"
                            )
                    return self._send_json(
                        handler,
                        200,
                        {
                            "accepted": len(evs),
                            "recorded_events": len(evs),
                            "external_run_ref": (body or {}).get("external_run_ref"),
                            "runtime_event_cursor": (body or {}).get("cursor"),
                        },
                    )

            # --- AIP Evals ---
            if method == "POST" and pathname == "/api/eval/datasets":
                ds_id = str(uuid.uuid4())
                ds = {
                    "id": ds_id,
                    "name": (body or {}).get("name", "dataset"),
                    "description": (body or {}).get("description"),
                    "created_at": _now_iso(),
                }
                self.eval_datasets[ds_id] = ds
                self.eval_cases[ds_id] = []
                return self._send_json(handler, 200, ds)

            if method == "GET" and pathname == "/api/eval/datasets":
                return self._send_json(handler, 200, list(self.eval_datasets.values()))

            m = re.match(r"^/api/eval/datasets/([^/]+)/cases$", pathname)
            if m:
                ds_id = urllib.parse.unquote(m.group(1))
                if ds_id not in self.eval_datasets:
                    return self._send_json(handler, 404, {"error": "dataset not found"})
                if method == "GET":
                    return self._send_json(handler, 200, self.eval_cases.get(ds_id, []))
                if method == "POST":
                    c = {
                        "id": str(uuid.uuid4()),
                        "dataset_id": ds_id,
                        "input": (body or {}).get("input"),
                        "expected": (body or {}).get("expected"),
                        "grading_policy": (body or {}).get("grading_policy", {}),
                        "created_at": _now_iso(),
                    }
                    self.eval_cases.setdefault(ds_id, []).append(c)
                    return self._send_json(handler, 200, c)

            m = re.match(r"^/api/eval/datasets/([^/]+)/generate-cases$", pathname)
            if method == "POST" and m:
                ds_id = urllib.parse.unquote(m.group(1))
                rubric = (body or {}).get("rubric")
                if rubric is not None and not isinstance(rubric, str):
                    return self._send_json(handler, 400, {"error": "rubric must be a string"})
                draft = {
                    "input": {"prompt": "Generated fixture case"},
                    "expected": {"status": "passed"},
                    "grading_policy": {"kind": "multi_turn_sandbox"},
                }
                created = []
                if (body or {}).get("persist"):
                    c = {"id": str(uuid.uuid4()), "dataset_id": ds_id, **draft, "created_at": _now_iso()}
                    self.eval_cases.setdefault(ds_id, []).append(c)
                    created.append(c)
                return self._send_json(
                    handler,
                    200,
                    {
                        "dataset_id": ds_id,
                        "source_kind": (body or {}).get("source_kind", "recent_sessions"),
                        "persisted": bool((body or {}).get("persist")),
                        "draft_cases": [draft],
                        "created_cases": created,
                        "warnings": [],
                    },
                )

            m = re.match(r"^/api/eval/datasets/([^/]+)/runs$", pathname)
            if m:
                ds_id = urllib.parse.unquote(m.group(1))
                if method == "GET":
                    return self._send_json(
                        handler, 200, [r for r in self.eval_runs.values() if r["dataset_id"] == ds_id]
                    )
                if method == "POST":
                    inp = body or {}
                    run_id = str(uuid.uuid4())
                    run = {
                        "id": run_id,
                        "dataset_id": ds_id,
                        "agent_id": inp.get("agent_id") or "00000000-0000-0000-0000-000000000000",
                        "agent_version_id": inp.get("agent_version_id") or "00000000-0000-0000-0000-000000000000",
                        "status": "completed",
                        "score": 0.93,
                        "target_kind": inp.get("target_kind", "agent_version"),
                        "target_ref": inp.get("target_ref", {}),
                        "trials_per_case": inp.get("trials_per_case", 1),
                        "aggregate_stats": {
                            "pass_at_1": 0.93,
                            "pass_at_k": 1.0,
                            "pass_all_k": 0.9,
                            "mean_score": 0.93,
                            "median_score": 0.93,
                            "score_stddev": 0.02,
                            "min_score": 0.9,
                            "max_score": 0.96,
                            "latency_p50_ms": 115,
                            "latency_p95_ms": 195,
                            "total_tokens": 500,
                            "estimated_cost_usd": 0.01,
                            "blocked_cases": 0,
                        },
                        "details": {"execution_mode": inp.get("execution_mode", "trajectory_replay")},
                        "created_at": _now_iso(),
                    }
                    self.eval_runs[run_id] = run
                    return self._send_json(handler, 200, run)

            m = re.match(r"^/api/eval/datasets/([^/]+)/compare$", pathname)
            if method == "POST" and m:
                ds_id = urllib.parse.unquote(m.group(1))
                cands = (body or {}).get("candidates", [])
                entries = [
                    {
                        "eval_run_id": str(uuid.uuid4()),
                        "label": c.get("label", f"cand-{i}"),
                        "score": 0.85 if i == 0 else 0.95,
                        "gate_passed": True,
                    }
                    for i, c in enumerate(cands)
                ]
                return self._send_json(
                    handler,
                    200,
                    {
                        "dataset_id": ds_id,
                        "min_score": (body or {}).get("min_score", 0.8),
                        "baseline_eval_run_id": entries[0]["eval_run_id"],
                        "recommended_eval_run_id": entries[-1]["eval_run_id"],
                        "entries": entries,
                    },
                )

            m = re.match(r"^/api/eval/datasets/([^/]+)/metrics-history$", pathname)
            if method == "GET" and m:
                ds_id = urllib.parse.unquote(m.group(1))
                runs = [r for r in self.eval_runs.values() if r["dataset_id"] == ds_id]
                return self._send_json(
                    handler,
                    200,
                    {
                        "dataset_id": ds_id,
                        "dataset_name": self.eval_datasets[ds_id]["name"],
                        "total_runs": len(runs),
                        "points": [{"eval_run_id": r["id"], "score": r["score"]} for r in runs],
                    },
                )

            m = re.match(r"^/api/eval/runs/([^/]+)$", pathname)
            if method == "GET" and m:
                rid = urllib.parse.unquote(m.group(1))
                run = self.eval_runs.get(rid)
                if not run:
                    return self._send_json(handler, 404, {"error": "eval run not found"})
                return self._send_json(
                    handler,
                    200,
                    {
                        "run": run,
                        "dataset_name": self.eval_datasets[run["dataset_id"]]["name"],
                        "cases": [{"case_id": c["id"], "passed": True} for c in self.eval_cases.get(run["dataset_id"], [])],
                    },
                )

            m = re.match(r"^/api/eval/runs/([^/]+)/traces$", pathname)
            if method == "GET" and m:
                rid = urllib.parse.unquote(m.group(1))
                run = self.eval_runs.get(rid)
                if not run:
                    return self._send_json(handler, 404, {"error": "eval run not found"})
                return self._send_json(
                    handler,
                    200,
                    {
                        "eval_run_id": rid,
                        "dataset_id": run["dataset_id"],
                        "execution_mode": run["details"]["execution_mode"],
                        "target_kind": run["target_kind"],
                        "case_traces": [
                            {"case_id": c["id"], "trial_index": 0, "steps": [{"step_type": "tool_call"}]}
                            for c in self.eval_cases.get(run["dataset_id"], [])
                        ],
                    },
                )

            m = re.match(r"^/api/eval/runs/([^/]+)/export$", pathname)
            if method == "GET" and m:
                rid = urllib.parse.unquote(m.group(1))
                run = self.eval_runs.get(rid)
                if not run:
                    return self._send_json(handler, 404, {"error": "eval run not found"})
                if query.get("format") == "csv":
                    csv_bytes = f"eval_run_id,status,score\n{rid},{run['status']},{run['score']}\n".encode("utf-8")
                    handler.send_response(200)
                    handler.send_header("Content-Type", "text/csv; charset=utf-8")
                    handler.send_header("Content-Length", str(len(csv_bytes)))
                    handler.end_headers()
                    handler.wfile.write(csv_bytes)
                    return
                return self._send_json(handler, 200, {"run": run, "exported_at": _now_iso()})

            m = re.match(r"^/api/eval/runs/([^/]+)/drift$", pathname)
            if method == "GET" and m:
                rid = urllib.parse.unquote(m.group(1))
                if rid not in self.eval_runs:
                    return self._send_json(handler, 404, {"error": "eval run not found"})
                return self._send_json(
                    handler,
                    200,
                    {
                        "run_id": rid,
                        "baseline_run_id": None,
                        "status": "stable",
                        "score_delta": 0.01,
                        "passed_count_delta": 0,
                        "case_count_delta": 0,
                        "messages": ["No regression detected"],
                        "checked_at": _now_iso(),
                    },
                )

            m = re.match(r"^/api/eval/runs/([^/]+)/gate$", pathname)
            if method == "POST" and m:
                rid = urllib.parse.unquote(m.group(1))
                run = self.eval_runs.get(rid)
                if not run:
                    return self._send_json(handler, 404, {"error": "eval run not found"})
                min_score = float((body or {}).get("min_score", 0.8))
                passed = float(run.get("score") or 0.0) >= min_score
                return self._send_json(
                    handler,
                    200,
                    {
                        "run_id": rid,
                        "status": "passed" if passed else "failed",
                        "score": run.get("score"),
                        "min_score": min_score,
                        "failure_reasons": [] if passed else ["below threshold"],
                        "checked_at": _now_iso(),
                    },
                )

            # --- AIP Evolve Fleet & Jobs & FDE Proposals ---
            if method == "POST" and pathname == "/api/evolve/runs/preview-brief":
                return self._send_json(
                    handler,
                    200,
                    {
                        "suggested_title": "Workflow Evolve Run",
                        "brief": "Optimize workflow step.",
                        "engine_objective": "minimize_cost",
                        "specialists": [
                            "analysis",
                            "test_creation",
                            "model_swapping",
                            "prompt_engineering",
                            "evaluation",
                            "proposal_writing",
                        ],
                    },
                )

            if method == "POST" and pathname == "/api/evolve/runs":
                rid = str(uuid.uuid4())
                inp = body or {}
                limits_in = inp.get("limits") or {}
                run = {
                    "id": rid,
                    "status": "created",
                    "title": inp.get("title", "Evolve Run"),
                    "target": inp.get("target", {}),
                    "goal": inp.get("goal", {}),
                    "validation": inp.get("validation", {}),
                    "limits": {
                        "allowed_models": limits_in.get("allowed_models", []),
                        "allowed_prompt_fields": limits_in.get("allowed_prompt_fields", ["systemPrompt", "goal"]),
                        "max_iterations": int(limits_in.get("max_iterations", 5)),
                        "max_cases": int(limits_in.get("max_cases", 10)),
                        "max_spend_usd": float(limits_in.get("max_spend_usd", 5.0)),
                    },
                    "fde_proposal_id": None,
                    "session_id": str(uuid.uuid4()),
                    "current_iteration": 0,
                    "total_spend_usd": 0.0,
                    "evidence_summary": None,
                    "created_by": subject,
                    "created_at": _now_iso(),
                }
                self.evolve_runs[rid] = run
                return self._send_json(handler, 200, run)

            if method == "GET" and pathname == "/api/evolve/runs":
                return self._send_json(handler, 200, list(self.evolve_runs.values()))

            m = re.match(r"^/api/evolve/runs/([^/]+)/execute$", pathname)
            if method == "POST" and m:
                rid = urllib.parse.unquote(m.group(1))
                run = self.evolve_runs.get(rid)
                if not run:
                    return self._send_json(handler, 404, {"error": "evolve run not found"})
                overrides = (body or {}).get("candidate_overrides")
                if overrides is not None and not isinstance(overrides, list):
                    return self._send_json(
                        handler, 400, {"error": "candidate_overrides must be a list"}
                    )
                prop = {
                    "id": str(uuid.uuid4()),
                    "status": "awaiting_human_approval",
                    "mode": "evolve",
                    "artifact": {"kind": "workflow_revision"},
                    "artifact_digest": "c" * 64,
                    "created_by": run["created_by"],
                }
                self.fde_proposals[prop["id"]] = prop
                run["status"] = "proposal_ready"
                run["current_iteration"] = 1
                run["total_spend_usd"] = 0.42
                run["fde_proposal_id"] = prop["id"]
                run["evidence_summary"] = {"cost_delta_pct": -45, "validation_pass_rate": 1.0}
                roles = (
                    "orchestrator",
                    "analysis",
                    "test_creation",
                    "model_swapping",
                    "prompt_engineering",
                    "evaluation",
                    "proposal_writing",
                )
                nodes = [
                    {
                        "id": f"{rid}:{r}",
                        "run_id": rid,
                        "role": r,
                        "status": "completed",
                        "session_thread_id": str(uuid.uuid4()),
                    }
                    for r in roles
                ]
                return self._send_json(
                    handler,
                    200,
                    {
                        "run": run,
                        "proposal": prop,
                        "nodes": nodes,
                        "insights": [
                            {
                                "id": str(uuid.uuid4()),
                                "node_id": f"{rid}:evaluation",
                                "category": "cost_reduction",
                                "severity": "info",
                                "title": "Model cost reduction",
                                "detail": "45% cheaper on deepseek-flash",
                                "evidence_ref": {"delta_cost_pct": -45},
                                "iteration": 1,
                            }
                        ],
                        "artifacts": [
                            {
                                "id": str(uuid.uuid4()),
                                "node_id": f"{rid}:proposal_writing",
                                "artifact_kind": "workflow_revision",
                                "digest": prop["artifact_digest"],
                            }
                        ],
                    },
                )

            m = re.match(r"^/api/evolve/runs/([^/]+)/graph$", pathname)
            if method == "GET" and m:
                rid = urllib.parse.unquote(m.group(1))
                run = self.evolve_runs.get(rid)
                if not run:
                    return self._send_json(handler, 404, {"error": "evolve run not found"})
                roles = (
                    "orchestrator",
                    "analysis",
                    "test_creation",
                    "model_swapping",
                    "prompt_engineering",
                    "evaluation",
                    "proposal_writing",
                )
                nodes = [
                    {
                        "id": f"{rid}:{r}",
                        "run_id": rid,
                        "role": r,
                        "status": "completed",
                        "session_thread_id": str(uuid.uuid4()),
                    }
                    for r in roles
                ]
                return self._send_json(
                    handler,
                    200,
                    {
                        "run_id": rid,
                        "session_id": run["session_id"],
                        "status": run["status"],
                        "goal": run["goal"],
                        "current_iteration": run["current_iteration"],
                        "max_iterations": run["limits"]["max_iterations"],
                        "total_spend_usd": run["total_spend_usd"],
                        "max_spend_usd": run["limits"]["max_spend_usd"],
                        "nodes": nodes,
                        "edges": [
                            {
                                "from_node_id": f"{rid}:orchestrator",
                                "to_node_id": f"{rid}:analysis",
                                "kind": "handoff",
                                "intent": "analyze_workflow_revisions",
                            }
                        ],
                        "insights": [
                            {
                                "id": str(uuid.uuid4()),
                                "node_id": f"{rid}:analysis",
                                "category": "latency_profile",
                                "severity": "info",
                                "title": "Baseline latency profile",
                                "detail": "Baseline p95 latency is 2.1s",
                                "evidence_ref": {"p95_ms": 2100},
                                "iteration": 1,
                            }
                        ],
                        "artifacts": [
                            {
                                "id": str(uuid.uuid4()),
                                "node_id": f"{rid}:proposal_writing",
                                "artifact_kind": "workflow_revision",
                            }
                        ],
                        "proposal_id": run.get("fde_proposal_id"),
                    },
                )

            m = re.match(r"^/api/evolve/runs/([^/]+)/resume$", pathname)
            if method == "POST" and m:
                rid = urllib.parse.unquote(m.group(1))
                run = self.evolve_runs.get(rid)
                if not run:
                    return self._send_json(handler, 404, {"error": "evolve run not found"})
                run["current_iteration"] = int(run.get("current_iteration", 0)) + 1
                return self._send_json(handler, 200, {"run": run, "nodes": [], "insights": [], "artifacts": []})

            m = re.match(r"^/api/evolve/runs/([^/]+)/cancel$", pathname)
            if method == "POST" and m:
                rid = urllib.parse.unquote(m.group(1))
                run = self.evolve_runs.get(rid)
                if not run:
                    return self._send_json(handler, 404, {"error": "evolve run not found"})
                run["status"] = "cancelled"
                return self._send_json(handler, 200, run)

            if method == "GET" and pathname == "/api/evolve/jobs":
                return self._send_json(handler, 200, list(self.evolve_jobs.values()))

            m = re.match(r"^/api/fde/proposals/([^/]+)/reject$", pathname)
            if method == "POST" and m:
                pid = urllib.parse.unquote(m.group(1))
                prop = self.fde_proposals.get(pid)
                if not prop:
                    return self._send_json(handler, 404, {"error": "proposal not found"})
                prop["status"] = "rejected"
                prop["rejected_by"] = subject
                prop["rejection_reason"] = (body or {}).get("reason", "Rejected")
                return self._send_json(handler, 200, prop)

            m = re.match(r"^/api/fde/proposals/([^/]+)/approve$", pathname)
            if method == "POST" and m:
                pid = urllib.parse.unquote(m.group(1))
                prop = self.fde_proposals.get(pid)
                if not prop:
                    return self._send_json(handler, 404, {"error": "proposal not found"})
                if subject.lower() == str(prop["created_by"]).lower():
                    return self._send_json(
                        handler,
                        403,
                        {"error": "four-eyes policy: proposal creator cannot self-approve"},
                    )
                prop["status"] = "approved"
                prop["approved_by"] = subject
                prop["approval_comment"] = (body or {}).get("comment")
                return self._send_json(handler, 200, prop)

            m = re.match(r"^/api/fde/proposals/([^/]+)/apply-receipt$", pathname)
            if method == "POST" and m:
                pid = urllib.parse.unquote(m.group(1))
                prop = self.fde_proposals.get(pid)
                if not prop:
                    return self._send_json(handler, 404, {"error": "proposal not found"})
                outcome = (body or {}).get("outcome", "applied")
                prop["status"] = "applied" if outcome == "applied" else "execution_failed"
                prop["execution_receipt"] = body
                return self._send_json(handler, 200, prop)

            return self._send_json(handler, 404, {"error": f"mock route not found: {method} {pathname}"})


@dataclass(frozen=True)
class LocalTool:
    """
    Stands in for a server tool during a local test. The handler never runs on MDN Agents.
    A stand-in for `mcp.call` receives `{"server", "tool", "args"}`.
    """

    name: str
    input_schema: dict[str, Any]
    handler: Callable[[dict[str, Any]], Any]


# Tools that the server runs itself. Any other tool name in a rule is an MCP tool.
BUILT_IN_TOOLS = frozenset(
    {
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
    }
)


class AgentTestHarness:
    """
    Runs the tool calls of an agent against local stand-ins, under the tool list and the tool rules
    that the definition publishes. The server also applies tenant policy, TaskGrants and MCP server
    allowlists. Those are outside this harness.
    """

    def __init__(self, agent: AgentSpec, stand_ins: Sequence[LocalTool] = ()) -> None:
        for stand_in in stand_ins:
            if stand_in.name not in agent.tools:
                raise MdnValidationError(
                    f"Stand-in '{stand_in.name}' is not a tool of agent '{agent.name}'"
                )
        self.agent = agent
        self.invocations: list[dict[str, Any]] = []
        self._stand_ins = {stand_in.name: stand_in for stand_in in stand_ins}
        self._approved: set[str] = set()

    def validate_interaction(self, event_name: str, payload: Any) -> None:
        """Checks the input of a `user.interaction` event against the declared context type."""
        contract = self.agent.interaction_contract() or {"events": {}, "context_types": {}}
        event = contract["events"].get(event_name)
        schema = contract["context_types"].get(event["context_type"]) if event else None
        if schema is None:
            raise MdnValidationError(
                f"Event '{event_name}' is not declared on agent '{self.agent.name}'"
            )
        issues = validate_json_schema(schema, payload, event_name)
        if issues:
            raise MdnValidationError(f"Invalid input for event '{event_name}'", issues)

    def grant_approval_for(self, name: str) -> None:
        """Approves later calls of a tool, or of an MCP tool that the agent calls through `mcp.call`."""
        self._approved.add(name)

    def invoke_tool(self, tool_name: str, payload: dict[str, Any]) -> dict[str, Any]:
        mcp_tool = payload.get("tool") if tool_name == "mcp.call" else None
        names = [tool_name, mcp_tool] if isinstance(mcp_tool, str) else [tool_name]
        policy = self.agent.published_policy()

        if any(name in policy["blocked_tools"] for name in names):
            self._deny(tool_name, "tool is blocked by agent approval_policy")
        if tool_name not in self.agent.tools:
            self._deny(tool_name, "tool is not listed on agent")
        allowed = policy.get("allowed_tools")
        if allowed is not None:
            # The list narrows `mcp.call` only if it names an MCP tool.
            narrowed = any(name not in BUILT_IN_TOOLS for name in allowed)
            if any(name not in allowed for name in (names if narrowed else names[:1])):
                self._deny(tool_name, "tool is not allowed by agent approval_policy")

        stand_in = self._stand_ins.get(tool_name)
        if stand_in is None:
            raise MdnValidationError(f"Tool '{tool_name}' has no stand-in in this harness")
        issues = validate_json_schema(stand_in.input_schema, payload, f"tool({tool_name}).input")
        if issues:
            raise MdnValidationError(f"Invalid input for tool '{tool_name}'", issues)

        gated = {
            rule if isinstance(rule, str) else rule["tool"] for rule in policy["approval_required"]
        }
        # The server selects one approval rule. An MCP tool rule takes precedence.
        waiting = next((name for name in reversed(names) if name in gated), None)
        if waiting is not None and waiting not in self._approved:
            return self._record({"name": tool_name, "status": "approval_required"})
        output = stand_in.handler(payload)
        return self._record({"name": tool_name, "status": "completed", "output": output})

    def _deny(self, tool_name: str, reason: str) -> NoReturn:
        self._record({"name": tool_name, "status": "denied", "reason": reason})
        raise MdnBridgePolicyError(reason, tool_name=tool_name)

    def _record(self, invocation: dict[str, Any]) -> dict[str, Any]:
        self.invocations.append(invocation)
        return invocation

    @staticmethod
    def client_for_server(
        server: LocalMockMdnServer, *, subject: str = "harness-operator", roles: list[str] | None = None
    ) -> MdnAgentClient:
        return MdnAgentClient(
            base_url=server.base_url,
            bridge_token=server.bridge_token,
            subject=subject,
            roles=roles or ["admin"],
        )
