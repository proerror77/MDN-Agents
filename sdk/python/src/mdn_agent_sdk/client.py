from __future__ import annotations

import http.client
import json
import math
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable, Iterator, Literal

from .errors import MdnAgentError, MdnBridgePolicyError, MdnValidationError
from .primitives import AgentSpec
from .sse import stream_sse_session_events

BRIDGE_TOKEN_PREFIX = "mf_rtb_"

ALLOWED_BRIDGE_TOOLS: tuple[str, ...] = (
    "forge_context_read",
    "forge_subtask_request_grant",
    "forge_semantic_fetch",
    "forge_semantic_search",
    "forge_semantic_expand",
    "forge_tool_file_read",
    "forge_tool_file_write",
    "forge_tool_sql_get_schema",
    "forge_tool_sql_query",
    "forge_tool_artifact_create",
    "forge_tool_approval_request",
    "forge_tool_mcp_call",
    "forge_tool_native_connector_call",
    "forge_tool_shell_exec",
)


def _assert_bridge_token(token: str | None) -> str:
    trimmed = (token or "").strip()
    if not trimmed:
        raise MdnBridgePolicyError(
            "runtime bridge requires a scoped mf_rtb_ bearer token (fail-closed)",
            status=401,
        )
    if not trimmed.startswith(BRIDGE_TOKEN_PREFIX):
        raise MdnBridgePolicyError(
            f"runtime bridge accepts only '{BRIDGE_TOKEN_PREFIX}' scoped tokens (fail-closed)",
            status=401,
        )
    return trimmed


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail-closed redirect blocker preventing Bearer/tenant header leakage on 3xx."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            f"HTTP {code} redirect blocked (fail-closed)",
            headers,
            fp,
        )


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def _encode_path_segment(raw: str, label: str = "identifier") -> str:
    if not isinstance(raw, str):
        raise MdnValidationError(f"Invalid {label} path segment")
    trimmed = raw.strip()
    if not trimmed or trimmed in (".", ".."):
        raise MdnValidationError(f"Invalid {label} path segment '{raw}'")
    return urllib.parse.quote(raw, safe="")


def _merge_headers_case_insensitive(
    *sources: dict[str, str] | None,
) -> dict[str, str]:
    canonical: dict[str, tuple[str, str]] = {}
    for source in sources:
        if not source:
            continue
        for name, value in source.items():
            canonical[name.lower()] = (name, value)
    return {name: value for name, value in canonical.values()}


def _normalize_base_url(raw: str) -> str:
    trimmed = raw.strip().rstrip("/")
    parsed = urllib.parse.urlparse(trimmed)
    if not trimmed or parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise MdnValidationError(f"Invalid base_url '{raw}'")
    return trimmed


def _extract_error_message(body: Any, fallback: str) -> str:
    if isinstance(body, dict):
        for key in ("error", "message"):
            val = body.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    if isinstance(body, str) and body.strip():
        return body.strip()
    return fallback


class MdnRuntimeBridgeClient:
    """Scoped client for `/api/runtime-bridge/*` requiring an `mf_rtb_` bearer token."""

    def __init__(
        self,
        *,
        base_url: str,
        bridge_token: str,
        tenant_id: str | None = None,
        timeout_sec: float = 30.0,
    ) -> None:
        self.base_url = _normalize_base_url(base_url)
        self._bridge_token = _assert_bridge_token(bridge_token)
        self._tenant_id = tenant_id
        self._timeout_sec = timeout_sec
        self._rpc_counter = 1

    def initialize(self) -> dict[str, Any]:
        return self._call_mcp_rpc("initialize", {})

    def ping(self) -> dict[str, Any]:
        return self._call_mcp_rpc("ping", {})

    def list_tools(self) -> list[dict[str, Any]]:
        result = self._call_mcp_rpc("tools/list", {})
        tools = result.get("tools")
        return list(tools) if isinstance(tools, list) else []

    def read_context(
        self,
        *,
        max_prompt_tokens: int | None = None,
        max_objects: int | None = None,
        allow_full_content: bool | None = None,
    ) -> dict[str, Any]:
        args: dict[str, Any] = {}
        if max_prompt_tokens is not None:
            args["max_prompt_tokens"] = max_prompt_tokens
        if max_objects is not None:
            args["max_objects"] = max_objects
        if allow_full_content is not None:
            args["allow_full_content"] = allow_full_content
        return self.invoke_delegated_tool("forge_context_read", args)

    def invoke_delegated_tool(
        self,
        bridge_tool_name: str,
        args: dict[str, Any] | None = None,
        *,
        idempotency_key: str | None = None,
        rpc_id: str | int | None = None,
    ) -> dict[str, Any]:
        trimmed_name = bridge_tool_name.strip()
        if not trimmed_name:
            raise MdnBridgePolicyError("bridge tool name must not be empty")
        params: dict[str, Any] = {
            "name": trimmed_name,
            "arguments": dict(args or {}),
        }
        if idempotency_key:
            params["_meta"] = {"idempotency_key": idempotency_key}
        rpc_result = self._call_mcp_rpc("tools/call", params, rpc_id=rpc_id)
        structured = rpc_result.get("structuredContent")
        if not isinstance(structured, dict):
            structured = {}
        return {
            "status": structured.get("status", "completed"),
            "tool": structured.get("tool"),
            "tool_call_id": structured.get("tool_call_id"),
            "approval_id": structured.get("approval_id"),
            "action_directive": structured.get("action_directive"),
            "resume_after_event_seq": structured.get("resume_after_event_seq"),
            "reason": structured.get("reason"),
            "result": structured.get("result"),
            "error": structured.get("error"),
            "idempotency_key": structured.get("idempotency_key"),
            "idempotent_replay": bool(structured.get("idempotent_replay", False)),
            "isError": bool(rpc_result.get("isError", False)),
            "rawContent": rpc_result.get("content", []),
            "structuredContent": structured,
        }

    def request_subgrant(self, request: dict[str, Any]) -> dict[str, Any]:
        return self._post_json("/api/runtime-bridge/v1/subgrants", request)

    def publish_events(
        self,
        events: list[dict[str, Any]],
        *,
        external_run_ref: str | None = None,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"events": events}
        if external_run_ref:
            payload["external_run_ref"] = external_run_ref
        if cursor:
            payload["cursor"] = cursor
        return self._post_json("/api/runtime-bridge/v1/events", payload)

    def _call_mcp_rpc(
        self,
        method: str,
        params: dict[str, Any],
        *,
        rpc_id: str | int | None = None,
    ) -> dict[str, Any]:
        req_id = rpc_id if rpc_id is not None else self._rpc_counter
        if rpc_id is None:
            self._rpc_counter += 1
        envelope = self._post_json(
            "/api/runtime-bridge/mcp",
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": method,
                "params": params,
            },
        )
        if "error" in envelope and envelope["error"] is not None:
            err = envelope["error"]
            code = err.get("code", -32000) if isinstance(err, dict) else -32000
            msg = err.get("message", "MCP JSON-RPC error") if isinstance(err, dict) else str(err)
            raise MdnBridgePolicyError(
                msg,
                status=403 if code == -32601 else 400,
                body=err,
            )
        result = envelope.get("result")
        return result if isinstance(result, dict) else {}

    def _post_json(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self._bridge_token}",
        }
        if self._tenant_id:
            headers["x-mdn-agents-tenant-id"] = self._tenant_id
        data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self._timeout_sec) as resp:
                raw = resp.read().decode("utf-8")
                if not raw.strip():
                    return {}
                try:
                    return json.loads(raw)
                except json.JSONDecodeError as exc:
                    raise MdnAgentError(
                        f"Failed to parse JSON response from {path}: {exc}",
                        status=getattr(resp, "status", None),
                        code="INVALID_JSON",
                        body=raw,
                        retryable=False,
                    ) from exc
        except urllib.error.HTTPError as exc:
            err_body = _read_http_error_body(exc)
            msg = _extract_error_message(err_body, f"Runtime bridge HTTP {exc.code}")
            if exc.code in (401, 403):
                raise MdnBridgePolicyError(msg, status=exc.code, body=err_body) from exc
            raise MdnAgentError(
                msg,
                status=exc.code,
                code=f"BRIDGE_HTTP_{exc.code}",
                body=err_body,
                retryable=exc.code >= 500,
            ) from exc
        except (OSError, http.client.HTTPException) as exc:
            raise MdnAgentError(
                f"Runtime bridge network error: {exc}",
                code="NETWORK_ERROR",
                retryable=True,
            ) from exc


class MdnAgentClient:
    """Typed Python client for the full MDN Agents REST/SSE, Runtime Bridge, Eval, and Evolve API."""

    def __init__(
        self,
        *,
        base_url: str,
        api_token: str | None = None,
        bridge_token: str | None = None,
        tenant_id: str | None = None,
        subject: str | None = None,
        roles: list[str] | None = None,
        default_headers: dict[str, str] | None = None,
        timeout_sec: float = 30.0,
    ) -> None:
        self.base_url = _normalize_base_url(base_url)
        self._api_token = api_token
        self._bridge_token = bridge_token
        self._tenant_id = tenant_id
        self._subject = subject
        self._roles = list(roles) if roles else None
        self._default_headers = dict(default_headers or {})
        self._timeout_sec = timeout_sec

    def for_runtime_bridge(self, bridge_token: str | None = None) -> MdnRuntimeBridgeClient:
        token = _assert_bridge_token(bridge_token if bridge_token is not None else self._bridge_token)
        return MdnRuntimeBridgeClient(
            base_url=self.base_url,
            bridge_token=token,
            tenant_id=self._tenant_id,
            timeout_sec=self._timeout_sec,
        )

    # -----------------------------------------------------------------------
    # Agent Registry & Versioning
    # -----------------------------------------------------------------------

    def register_agent(self, agent: AgentSpec | dict[str, Any]) -> dict[str, Any]:
        payload = agent.to_create_agent_payload() if isinstance(agent, AgentSpec) else agent
        return self._request_json("POST", "/api/agents", body=payload)

    def list_agents(self) -> list[dict[str, Any]]:
        return self._request_json("GET", "/api/agents")

    def publish_version(
        self,
        agent_id: str,
        version: AgentSpec | dict[str, Any],
    ) -> dict[str, Any]:
        raw = version.to_create_version_payload() if isinstance(version, AgentSpec) else dict(version)
        normalized = {
            "provider": raw["provider"],
            "model": raw["model"],
            "runtime_profile_id": raw.get("runtime_profile_id"),
            "system_prompt": raw["system_prompt"],
            "tools": raw.get("tools", []),
            "runtime_config": raw.get("runtime_config", {}),
            "approval_policy": raw.get("approval_policy", {}),
            "mcp_server_ids": raw.get("mcp_server_ids", []),
            "skill_ids": raw.get("skill_ids", []),
            "workflow_pack_ids": raw.get("workflow_pack_ids", []),
            "remote_computer_profile": raw.get("remote_computer_profile", {}),
            "semantic_scopes": raw.get("semantic_scopes", {}),
        }
        return self._request_json(
            "POST",
            f"/api/agents/{_encode_path_segment(agent_id)}/versions",
            body=normalized,
        )

    def list_versions(self, agent_id: str) -> list[dict[str, Any]]:
        return self._request_json(
            "GET", f"/api/agents/{_encode_path_segment(agent_id)}/versions"
        )

    def get_version(self, agent_id: str, version: int) -> dict[str, Any]:
        if isinstance(version, bool) or not isinstance(version, int) or version < 0:
            raise MdnValidationError(f"Invalid version '{version}'")
        return self._request_json(
            "GET",
            f"/api/agents/{_encode_path_segment(agent_id, 'agent_id')}/versions/{_encode_path_segment(str(version), 'version')}",
        )

    def list_releases(self, agent_id: str) -> list[dict[str, Any]]:
        return self._request_json(
            "GET", f"/api/agents/{_encode_path_segment(agent_id)}/releases"
        )

    def request_release(self, agent_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request_json(
            "POST",
            f"/api/agents/{_encode_path_segment(agent_id)}/release-requests",
            body=payload,
        )

    # -----------------------------------------------------------------------
    # Governed Sessions, SSE Replay & Versioned Interactions
    # -----------------------------------------------------------------------

    def create_session(
        self,
        *,
        agent_id: str,
        title: str | None = None,
        message: str | None = None,
        environment_id: str | None = None,
        mode: str | None = None,
        mcp_server_id: str | None = None,
        target_ontology: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"agent_id": agent_id}
        if title is not None:
            payload["title"] = title
        if message is not None:
            payload["message"] = message
        if environment_id is not None:
            payload["environment_id"] = environment_id
        if mode is not None:
            payload["mode"] = mode
        if mcp_server_id is not None:
            payload["mcp_server_id"] = mcp_server_id
        if target_ontology is not None:
            payload["target_ontology"] = target_ontology
        return self._request_json("POST", "/api/sessions", body=payload)

    def get_session(self, session_id: str) -> dict[str, Any]:
        return self._request_json(
            "GET", f"/api/sessions/{_encode_path_segment(session_id)}"
        )

    def list_sessions(
        self,
        *,
        agent_id: str | None = None,
        agent_version_id: str | None = None,
        origin: str | None = None,
        origin_ref: str | None = None,
        created_by: str | None = None,
        limit: int | None = None,
        mcp_server_id: str | None = None,
        target_ontology: str | None = None,
        ontology: str | None = None,
        mode: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        return self._request_json(
            "GET",
            "/api/sessions",
            query={
                "agent_id": agent_id,
                "agent_version_id": agent_version_id,
                "origin": origin,
                "origin_ref": origin_ref,
                "created_by": created_by,
                "limit": limit,
                "mcp_server_id": mcp_server_id,
                "target_ontology": target_ontology,
                "ontology": ontology,
                "mode": mode,
                "status": status,
            },
        )

    def send_event(
        self,
        session_id: str,
        *,
        event_type: str,
        payload: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        events = self.send_events(
            session_id,
            [{"type": event_type, "payload": payload or {}}],
            idempotency_key=idempotency_key,
        )
        if not events:
            raise MdnAgentError("Empty event response from POST /api/sessions/{id}/events")
        return events[0]

    def send_events(
        self,
        session_id: str,
        events: list[dict[str, Any]],
        *,
        idempotency_key: str | None = None,
    ) -> list[dict[str, Any]]:
        if not events:
            raise MdnValidationError("send_events requires at least one event")
        extra_headers = {"Idempotency-Key": idempotency_key} if idempotency_key else None
        return self._request_json(
            "POST",
            f"/api/sessions/{_encode_path_segment(session_id)}/events",
            body={"events": events},
            extra_headers=extra_headers,
        )

    def send_message(
        self, session_id: str, message: str, *, mode: str | None = None
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"message": message}
        if mode is not None:
            payload["mode"] = mode
        return self._request_json(
            "POST",
            f"/api/sessions/{_encode_path_segment(session_id)}/messages",
            body=payload,
        )

    def run_session(self, session_id: str) -> dict[str, Any]:
        return self._request_json(
            "POST", f"/api/sessions/{_encode_path_segment(session_id)}/run"
        )

    def list_events(self, session_id: str) -> list[dict[str, Any]]:
        return self._request_json(
            "GET", f"/api/sessions/{_encode_path_segment(session_id)}/events"
        )

    def stream_session(
        self,
        session_id: str,
        *,
        after_seq: int | None = None,
        last_event_id: str | None = None,
        reconnect: bool = True,
        max_reconnects: int = 5,
        reconnect_delay_sec: float = 0.05,
        stop_when: Callable[[dict[str, Any]], bool] | None = None,
    ) -> Iterator[dict[str, Any]]:
        _encode_path_segment(session_id, "session_id")
        if after_seq is not None and (
            isinstance(after_seq, bool) or not isinstance(after_seq, int) or after_seq < 0
        ):
            raise MdnValidationError("after_seq must be a non-negative integer")
        return stream_sse_session_events(
            base_url=self.base_url,
            session_id=session_id,
            headers_factory=lambda extra: self._build_headers(extra),
            after_seq=after_seq,
            last_event_id=last_event_id,
            reconnect=reconnect,
            max_reconnects=max_reconnects,
            reconnect_delay_sec=reconnect_delay_sec,
            timeout_sec=self._timeout_sec,
            stop_when=stop_when,
        )

    def get_interaction(
        self,
        session_id: str,
        *,
        at_seq: int | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        if at_seq is not None and (
            isinstance(at_seq, bool) or not isinstance(at_seq, int) or at_seq < 0
        ):
            raise MdnValidationError("at_seq must be non-negative")
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 200)
        ):
            raise MdnValidationError("limit must be between 1 and 200")
        return self._request_json(
            "GET",
            f"/api/sessions/{_encode_path_segment(session_id)}/interaction",
            query={"at_seq": at_seq, "limit": limit},
        )

    def replay_at_seq(
        self, session_id: str, at_seq: int, *, limit: int | None = None
    ) -> dict[str, Any]:
        return self.get_interaction(session_id, at_seq=at_seq, limit=limit)

    def submit_interaction(
        self,
        session_id: str,
        *,
        event_name: str,
        expected_revision: int,
        input_data: Any,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return self.send_event(
            session_id,
            event_type="user.interaction",
            payload={
                "request_id": request_id or str(uuid.uuid4()),
                "expected_revision": expected_revision,
                "event_name": event_name,
                "input": input_data,
            },
        )

    def list_context_packets(self, session_id: str) -> list[dict[str, Any]]:
        return self._request_json(
            "GET",
            f"/api/sessions/{_encode_path_segment(session_id)}/context-packets",
        )

    def get_latest_context_packet(self, session_id: str) -> dict[str, Any]:
        return self._request_json(
            "GET",
            f"/api/sessions/{_encode_path_segment(session_id)}/context-packet",
        )

    def create_context_packet(self, session_id: str) -> dict[str, Any]:
        return self._request_json(
            "POST",
            f"/api/sessions/{_encode_path_segment(session_id)}/context-packet",
        )

    def list_tool_calls(self, session_id: str | None = None) -> list[dict[str, Any]]:
        path = (
            f"/api/sessions/{_encode_path_segment(session_id)}/tool-calls"
            if session_id
            else "/api/tool-calls"
        )
        return self._request_json("GET", path)

    def list_audit_logs(self, session_id: str | None = None) -> list[dict[str, Any]]:
        path = (
            f"/api/sessions/{_encode_path_segment(session_id)}/audit-logs"
            if session_id
            else "/api/audit-logs"
        )
        return self._request_json("GET", path)

    def list_threads(self, session_id: str | None = None) -> list[dict[str, Any]]:
        path = (
            f"/api/sessions/{_encode_path_segment(session_id)}/threads"
            if session_id
            else "/api/session-threads"
        )
        return self._request_json("GET", path)

    def list_artifacts(self, session_id: str) -> list[dict[str, Any]]:
        return self._request_json(
            "GET", f"/api/sessions/{_encode_path_segment(session_id)}/artifacts"
        )

    def list_runtime_turns(self, session_id: str) -> list[dict[str, Any]]:
        return self._request_json(
            "GET", f"/api/sessions/{_encode_path_segment(session_id)}/runtime-turns"
        )

    # -----------------------------------------------------------------------
    # Human-in-the-Loop Approvals
    # -----------------------------------------------------------------------

    def list_approvals(self) -> list[dict[str, Any]]:
        return self._request_json("GET", "/api/approvals")

    def decide_approval(
        self,
        approval_id: str,
        decision: Literal["approve", "reject", "expire", "modify", "escalate"],
        *,
        args: Any = None,
        comment: str | None = None,
        group_id: str | None = None,
        reason: str | None = None,
    ) -> dict[str, Any]:
        encoded = _encode_path_segment(approval_id, "approval_id")
        if decision in ("approve", "reject", "expire"):
            return self._request_json("POST", f"/api/approvals/{encoded}/{decision}")
        if decision == "modify":
            if args is None:
                raise MdnValidationError("decide_approval('modify') requires args")
            body: dict[str, Any] = {"args": args}
            if comment is not None:
                body["comment"] = comment
            return self._request_json("POST", f"/api/approvals/{encoded}/modify", body=body)
        if decision == "escalate":
            body = {}
            if group_id is not None:
                body["group_id"] = group_id
            if reason is not None:
                body["reason"] = reason
            return self._request_json("POST", f"/api/approvals/{encoded}/escalate", body=body)
        raise MdnValidationError(f"Unsupported approval decision '{decision}'")

    # -----------------------------------------------------------------------
    # Scoped Runtime Bridge convenience delegates
    # -----------------------------------------------------------------------

    def initialize_bridge(self, *, bridge_token: str | None = None) -> dict[str, Any]:
        return self.for_runtime_bridge(bridge_token).initialize()

    def list_bridge_tools(self, *, bridge_token: str | None = None) -> list[dict[str, Any]]:
        return self.for_runtime_bridge(bridge_token).list_tools()

    def invoke_delegated_tool(
        self,
        bridge_tool_name: str,
        args: dict[str, Any] | None = None,
        *,
        idempotency_key: str | None = None,
        rpc_id: str | int | None = None,
        bridge_token: str | None = None,
    ) -> dict[str, Any]:
        return self.for_runtime_bridge(bridge_token).invoke_delegated_tool(
            bridge_tool_name,
            args,
            idempotency_key=idempotency_key,
            rpc_id=rpc_id,
        )

    def request_subgrant(
        self, request: dict[str, Any], *, bridge_token: str | None = None
    ) -> dict[str, Any]:
        return self.for_runtime_bridge(bridge_token).request_subgrant(request)

    def publish_bridge_events(
        self,
        events: list[dict[str, Any]],
        *,
        external_run_ref: str | None = None,
        cursor: str | None = None,
        bridge_token: str | None = None,
    ) -> dict[str, Any]:
        return self.for_runtime_bridge(bridge_token).publish_events(
            events, external_run_ref=external_run_ref, cursor=cursor
        )

    # -----------------------------------------------------------------------
    # AIP Evals
    # -----------------------------------------------------------------------

    def create_dataset(self, *, name: str, description: str | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"name": name}
        if description is not None:
            payload["description"] = description
        return self._request_json("POST", "/api/eval/datasets", body=payload)

    def list_datasets(self) -> list[dict[str, Any]]:
        return self._request_json("GET", "/api/eval/datasets")

    def add_case(
        self,
        dataset_id: str,
        *,
        input_data: Any,
        expected: Any = None,
        grading_policy: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "input": input_data,
            "grading_policy": grading_policy or {},
        }
        if expected is not None:
            payload["expected"] = expected
        return self._request_json(
            "POST",
            f"/api/eval/datasets/{_encode_path_segment(dataset_id)}/cases",
            body=payload,
        )

    def list_cases(self, dataset_id: str) -> list[dict[str, Any]]:
        return self._request_json(
            "GET", f"/api/eval/datasets/{_encode_path_segment(dataset_id)}/cases"
        )

    def generate_cases(self, dataset_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        rubric = payload.get("rubric")
        if rubric is not None and not isinstance(rubric, str):
            raise MdnValidationError("generate_cases rubric must be a string")
        return self._request_json(
            "POST",
            f"/api/eval/datasets/{_encode_path_segment(dataset_id)}/generate-cases",
            body=payload,
        )

    def run_eval(self, dataset_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        trials = payload.get("trials_per_case")
        if trials is not None and (
            isinstance(trials, bool) or not isinstance(trials, int) or not (1 <= trials <= 10)
        ):
            raise MdnValidationError("trials_per_case must be an integer between 1 and 10")
        max_cost = payload.get("max_cost_usd")
        if max_cost is not None:
            if (
                isinstance(max_cost, bool)
                or not isinstance(max_cost, (int, float))
                or not math.isfinite(float(max_cost))
                or float(max_cost) <= 0
            ):
                raise MdnValidationError("max_cost_usd must be a finite positive number")
        return self._request_json(
            "POST",
            f"/api/eval/datasets/{_encode_path_segment(dataset_id, 'dataset_id')}/runs",
            body=payload,
        )

    def list_eval_runs(self, dataset_id: str | None = None) -> list[dict[str, Any]]:
        path = (
            f"/api/eval/datasets/{_encode_path_segment(dataset_id)}/runs"
            if dataset_id
            else "/api/eval/runs"
        )
        return self._request_json("GET", path)

    def get_eval_run(self, run_id: str) -> dict[str, Any]:
        return self._request_json(
            "GET", f"/api/eval/runs/{_encode_path_segment(run_id)}"
        )

    def compare_candidates(self, dataset_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        if not payload.get("candidates"):
            raise MdnValidationError("compare_candidates requires at least one candidate")
        return self._request_json(
            "POST",
            f"/api/eval/datasets/{_encode_path_segment(dataset_id)}/compare",
            body=payload,
        )

    def get_run_traces(
        self,
        run_id: str,
        *,
        case_id: str | None = None,
        trial_index: int | None = None,
    ) -> dict[str, Any]:
        return self._request_json(
            "GET",
            f"/api/eval/runs/{_encode_path_segment(run_id)}/traces",
            query={"case_id": case_id, "trial_index": trial_index},
        )

    def export_run(
        self, run_id: str, *, export_format: Literal["json", "csv"] = "json"
    ) -> dict[str, Any] | str:
        path = f"/api/eval/runs/{_encode_path_segment(run_id)}/export"
        if export_format == "csv":
            return self._request_text(
                "GET",
                path,
                query={"format": "csv"},
                extra_headers={"Accept": "text/csv, text/plain, */*"},
            )
        return self._request_json("GET", path, query={"format": "json"})

    def get_metrics_history(
        self,
        dataset_id: str,
        *,
        target_kind: str | None = None,
        execution_mode: str | None = None,
        model: str | None = None,
        agent_id: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 200)
        ):
            raise MdnValidationError("metrics-history limit must be between 1 and 200")
        return self._request_json(
            "GET",
            f"/api/eval/datasets/{_encode_path_segment(dataset_id)}/metrics-history",
            query={
                "target_kind": target_kind,
                "execution_mode": execution_mode,
                "model": model,
                "agent_id": agent_id,
                "limit": limit,
            },
        )

    def evaluate_gate(
        self,
        run_id: str,
        *,
        min_score: float | None = None,
        require_completed: bool | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if min_score is not None:
            body["min_score"] = min_score
        if require_completed is not None:
            body["require_completed"] = require_completed
        return self._request_json(
            "POST",
            f"/api/eval/runs/{_encode_path_segment(run_id)}/gate",
            body=body,
        )

    def get_run_drift(self, run_id: str) -> dict[str, Any]:
        return self._request_json(
            "GET", f"/api/eval/runs/{_encode_path_segment(run_id)}/drift"
        )

    def capture_workflow_run_case(
        self, dataset_id: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        return self._request_json(
            "POST",
            f"/api/eval/datasets/{_encode_path_segment(dataset_id)}/cases/from-workflow-run",
            body=payload,
        )

    def create_judge_profile(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request_json("POST", "/api/eval/judge-profiles", body=payload)

    # -----------------------------------------------------------------------
    # AIP Evolve Fleet Runs, Native Jobs & AI FDE Proposals
    # -----------------------------------------------------------------------

    def preview_evolve_brief(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request_json("POST", "/api/evolve/runs/preview-brief", body=payload)

    def create_evolve_run(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request_json("POST", "/api/evolve/runs", body=payload)

    def list_evolve_runs(
        self,
        *,
        team_id: str | None = None,
        mcp_server_id: str | None = None,
        workflow_id: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        return self._request_json(
            "GET",
            "/api/evolve/runs",
            query={
                "team_id": team_id,
                "mcp_server_id": mcp_server_id,
                "workflow_id": workflow_id,
                "status": status,
            },
        )

    def get_evolve_run(self, run_id: str) -> dict[str, Any]:
        return self._request_json(
            "GET", f"/api/evolve/runs/{_encode_path_segment(run_id)}"
        )

    def execute_evolve_run(
        self, run_id: str, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        body = payload or {}
        overrides = body.get("candidate_overrides")
        if overrides is not None and not isinstance(overrides, list):
            raise MdnValidationError(
                "execute_evolve_run candidate_overrides must be a list of candidate variant specs"
            )
        return self._request_json(
            "POST",
            f"/api/evolve/runs/{_encode_path_segment(run_id)}/execute",
            body=body,
        )

    def get_agent_graph(self, run_id: str) -> dict[str, Any]:
        return self._request_json(
            "GET", f"/api/evolve/runs/{_encode_path_segment(run_id)}/graph"
        )

    def resume_evolve_run(
        self,
        run_id: str,
        *,
        instructions: str,
        rebase_base_revision: str | int | None = None,
        max_additional_iterations: int | None = None,
        additional_spend_usd: float | None = None,
        auto_execute: bool | None = None,
    ) -> dict[str, Any]:
        if not instructions.strip():
            raise MdnValidationError("resume_evolve_run requires non-empty instructions")
        body: dict[str, Any] = {"instructions": instructions}
        if rebase_base_revision is not None:
            body["rebase_base_revision"] = rebase_base_revision
        if max_additional_iterations is not None:
            body["max_additional_iterations"] = max_additional_iterations
        if additional_spend_usd is not None:
            body["additional_spend_usd"] = additional_spend_usd
        if auto_execute is not None:
            body["auto_execute"] = auto_execute
        return self._request_json(
            "POST",
            f"/api/evolve/runs/{_encode_path_segment(run_id)}/resume",
            body=body,
        )

    def cancel_evolve_run(self, run_id: str, *, reason: str | None = None) -> dict[str, Any]:
        body = {"reason": reason} if reason is not None else {}
        return self._request_json(
            "POST",
            f"/api/evolve/runs/{_encode_path_segment(run_id)}/cancel",
            body=body,
        )

    def list_evolve_jobs(self) -> list[dict[str, Any]]:
        return self._request_json("GET", "/api/evolve/jobs")

    def get_evolve_job(self, job_id: str) -> dict[str, Any]:
        return self._request_json(
            "GET", f"/api/evolve/jobs/{_encode_path_segment(job_id)}"
        )

    def list_fde_proposals(
        self,
        *,
        team_id: str | None = None,
        mcp_server_id: str | None = None,
        status: str | None = None,
        mode: str | None = None,
    ) -> list[dict[str, Any]]:
        return self._request_json(
            "GET",
            "/api/fde/proposals",
            query={
                "team_id": team_id,
                "mcp_server_id": mcp_server_id,
                "status": status,
                "mode": mode,
            },
        )

    def get_fde_proposal(self, proposal_id: str) -> dict[str, Any]:
        return self._request_json(
            "GET", f"/api/fde/proposals/{_encode_path_segment(proposal_id)}"
        )

    def approve_fde_proposal(
        self, proposal_id: str, *, comment: str | None = None
    ) -> dict[str, Any]:
        body = {"comment": comment} if comment is not None else {}
        return self._request_json(
            "POST",
            f"/api/fde/proposals/{_encode_path_segment(proposal_id)}/approve",
            body=body,
        )

    def reject_fde_proposal(self, proposal_id: str, *, reason: str) -> dict[str, Any]:
        if not reason.strip():
            raise MdnValidationError("reject_fde_proposal requires a non-empty reason")
        return self._request_json(
            "POST",
            f"/api/fde/proposals/{_encode_path_segment(proposal_id)}/reject",
            body={"reason": reason},
        )

    def continue_fde_proposal(
        self, proposal_id: str, *, note: str | None = None
    ) -> dict[str, Any]:
        body = {"note": note} if note is not None else {}
        return self._request_json(
            "POST",
            f"/api/fde/proposals/{_encode_path_segment(proposal_id)}/continue",
            body=body,
        )

    def record_fde_proposal_apply_receipt(
        self, proposal_id: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        return self._request_json(
            "POST",
            f"/api/fde/proposals/{_encode_path_segment(proposal_id)}/apply-receipt",
            body=payload,
        )

    # -----------------------------------------------------------------------
    # Internal HTTP transport (stdlib urllib)
    # -----------------------------------------------------------------------

    def _build_headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        auth_headers: dict[str, str] = {}
        if self._tenant_id:
            auth_headers["x-mdn-agents-tenant-id"] = self._tenant_id
        if self._api_token:
            auth_headers["Authorization"] = f"Bearer {self._api_token}"
        if self._subject:
            auth_headers["x-mdn-agents-subject"] = self._subject
        if self._roles:
            auth_headers["x-mdn-agents-roles"] = ",".join(self._roles)
        return _merge_headers_case_insensitive(
            {"Accept": "application/json"},
            self._default_headers,
            auth_headers,
            extra,
        )

    def _build_url(self, path: str, query: dict[str, Any] | None = None) -> str:
        url = f"{self.base_url}{path}"
        if query:
            filtered = {k: str(v) for k, v in query.items() if v is not None}
            if filtered:
                url = f"{url}?{urllib.parse.urlencode(filtered)}"
        return url

    def _request_text(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        body: Any = None,
        extra_headers: dict[str, str] | None = None,
    ) -> str:
        url = self._build_url(path, query)
        effective_extra = (
            _merge_headers_case_insensitive(extra_headers, {"Content-Type": "application/json"})
            if body is not None
            else extra_headers
        )
        headers = self._build_headers(effective_extra)
        data: bytes | None = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=self._timeout_sec) as resp:
                return resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            err_body = _read_http_error_body(exc)
            raise MdnAgentError(
                _extract_error_message(err_body, f"HTTP {exc.code} for {path}"),
                status=exc.code,
                code=f"HTTP_{exc.code}",
                body=err_body,
                request_id=exc.headers.get("x-request-id") if exc.headers else None,
                retryable=exc.code >= 500 or exc.code == 429,
            ) from exc
        except (OSError, http.client.HTTPException) as exc:
            raise MdnAgentError(
                f"Network error calling {path}: {exc}",
                code="NETWORK_ERROR",
                retryable=True,
            ) from exc

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        body: Any = None,
        extra_headers: dict[str, str] | None = None,
    ) -> Any:
        text = self._request_text(
            method, path, query=query, body=body, extra_headers=extra_headers
        )
        if not text.strip():
            return None
        try:
            return json.loads(text)
        except json.JSONDecodeError as exc:
            raise MdnAgentError(
                f"Invalid JSON response from {path}: {exc}",
                code="INVALID_JSON",
                body=text,
                retryable=False,
            ) from exc


def _read_http_error_body(exc: urllib.error.HTTPError) -> Any:
    try:
        raw = exc.read().decode("utf-8", errors="replace").strip()
    except Exception:
        return None
    finally:
        try:
            exc.close()
        except Exception:
            pass
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw
