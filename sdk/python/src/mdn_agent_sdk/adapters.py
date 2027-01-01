from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any, Callable

from .client import ALLOWED_BRIDGE_TOOLS, MdnAgentClient, MdnRuntimeBridgeClient
from .errors import MdnBridgePolicyError, MdnValidationError

FORBIDDEN_BRIDGE_TOOLS: frozenset[str] = frozenset(
    {"agent_cli.exec", "codex.exec", "claude_code.exec", "pi.exec"}
)

AUTHORITATIVE_OVERRIDE_KEYS: frozenset[str] = frozenset(
    {
        "session_id",
        "task_grant_id",
        "context_packet_id",
        "tenant_id",
        "workflow_run_id",
        "workflow_step_run_id",
        "idempotency_key",
        "_meta",
    }
)

_ALLOWED_BRIDGE_TOOL_SET = frozenset(ALLOWED_BRIDGE_TOOLS)


def sanitize_tool_args(args: Any) -> dict[str, Any]:
    """Strips authoritative context override keys so external SDK loops cannot spoof scope."""
    if not isinstance(args, dict):
        return {}
    cleaned: dict[str, Any] = {}
    for key, value in args.items():
        if key in AUTHORITATIVE_OVERRIDE_KEYS:
            continue
        if key == "args" and isinstance(value, dict):
            cleaned[key] = sanitize_tool_args(value)
        else:
            cleaned[key] = value
    return cleaned


@dataclass(frozen=True)
class GovernedApprovalSuspended:
    external_tool_name: str
    bridge_tool_name: str
    approval_id: str | None
    tool_call_id: str | None
    resume_after_event_seq: int | None
    reason: str | None
    idempotency_key: str | None
    action_directive: str = "suspend_and_await_resume"


@dataclass(frozen=True)
class GovernedToolOutcome:
    ok: bool
    suspended_for_approval: bool
    external_tool_name: str
    bridge_tool_name: str
    status: str
    output: Any
    raw: dict[str, Any]
    approval: GovernedApprovalSuspended | None = None


class GovernedThirdPartyBridgeCore:
    """Shared fail-closed governance kernel for Claude / OpenAI / Google ADK adapters."""

    def __init__(
        self,
        *,
        adapter_name: str,
        client: MdnAgentClient | None = None,
        session_id: str,
        bridge: MdnRuntimeBridgeClient,
        tool_map: dict[str, str],
        external_run_ref: str | None = None,
        on_approval_required: Callable[[GovernedApprovalSuspended], None] | None = None,
    ) -> None:
        self.adapter_name = adapter_name
        self.session_id = session_id
        self._client = client
        self._bridge = bridge
        self._external_run_ref = external_run_ref
        self._on_approval_required = on_approval_required
        self._event_seq = 0
        self._tool_map: dict[str, str] = {}

        for ext_name, bridge_name in tool_map.items():
            ext = ext_name.strip()
            target = bridge_name.strip()
            if not ext or not target:
                raise MdnBridgePolicyError(
                    f"invalid tool_map entry '{ext_name}' -> '{bridge_name}'",
                    tool_name=ext_name,
                )
            if ext in FORBIDDEN_BRIDGE_TOOLS or target in FORBIDDEN_BRIDGE_TOOLS:
                raise MdnBridgePolicyError(
                    "nested harness execution tools are permanently forbidden on the Runtime Bridge",
                    tool_name=ext_name,
                )
            if target not in _ALLOWED_BRIDGE_TOOL_SET:
                raise MdnBridgePolicyError(
                    f"bridge target '{target}' is not in the MDN Runtime Bridge allowlist",
                    tool_name=ext_name,
                )
            self._tool_map[ext] = target

    def resolve_bridge_tool(self, external_tool_name: str) -> str:
        trimmed = external_tool_name.strip()
        if trimmed in FORBIDDEN_BRIDGE_TOOLS:
            raise MdnBridgePolicyError(
                "nested harness execution tools are permanently forbidden",
                tool_name=trimmed,
            )
        mapped = self._tool_map.get(trimmed)
        if not mapped:
            raise MdnBridgePolicyError(
                "tool is not mapped to an allowlisted MDN Runtime Bridge tool (zero-bypass fail-closed)",
                tool_name=trimmed,
            )
        return mapped

    def invoke_tool(
        self,
        external_tool_name: str,
        raw_args: Any,
        *,
        idempotency_key: str | None = None,
        call_id: str | None = None,
    ) -> GovernedToolOutcome:
        bridge_tool_name = self.resolve_bridge_tool(external_tool_name)
        sanitized = sanitize_tool_args(raw_args)
        idem = (
            idempotency_key
            or f"{self.adapter_name}:{self.session_id}:{call_id or uuid.uuid4()}"
        )
        raw = self._bridge.invoke_delegated_tool(
            bridge_tool_name,
            sanitized,
            idempotency_key=idem,
            rpc_id=call_id,
        )

        if (
            raw.get("status") == "approval_required"
            or raw.get("action_directive") == "suspend_and_await_resume"
        ):
            approval = GovernedApprovalSuspended(
                external_tool_name=external_tool_name,
                bridge_tool_name=bridge_tool_name,
                approval_id=raw.get("approval_id"),
                tool_call_id=raw.get("tool_call_id"),
                resume_after_event_seq=raw.get("resume_after_event_seq"),
                reason=raw.get("reason"),
                idempotency_key=raw.get("idempotency_key") or idem,
            )
            if self._on_approval_required is not None:
                self._on_approval_required(approval)
            return GovernedToolOutcome(
                ok=False,
                suspended_for_approval=True,
                external_tool_name=external_tool_name,
                bridge_tool_name=bridge_tool_name,
                status="approval_required",
                output=raw.get("structuredContent", {}),
                raw=raw,
                approval=approval,
            )

        if raw.get("isError") or raw.get("status") in ("denied", "failed"):
            raise MdnBridgePolicyError(
                str(raw.get("error") or f"delegated tool returned status '{raw.get('status')}'"),
                tool_name=external_tool_name,
                status=403 if raw.get("status") == "denied" else 500,
                body=raw.get("structuredContent"),
            )

        return GovernedToolOutcome(
            ok=True,
            suspended_for_approval=False,
            external_tool_name=external_tool_name,
            bridge_tool_name=bridge_tool_name,
            status=str(raw.get("status", "completed")),
            output=raw.get("result", raw.get("structuredContent")),
            raw=raw,
        )

    def emit_bridge_event(
        self, event_type: str, payload: Any, *, cursor: str | None = None
    ) -> None:
        self._event_seq += 1
        effective_cursor = cursor or f"{self.adapter_name}:{self._event_seq}"
        event_item: dict[str, Any] = {
            "event_type": event_type,
            "payload": payload,
            "cursor": effective_cursor,
        }
        if self._external_run_ref:
            event_item["external_run_ref"] = self._external_run_ref
        self._bridge.publish_events(
            [event_item],
            external_run_ref=self._external_run_ref,
            cursor=effective_cursor,
        )

    def submit_context_item(
        self,
        event_name: str,
        input_data: Any,
        *,
        expected_revision: int,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        if self._client is None:
            raise MdnBridgePolicyError("submit_context_item requires a control-plane client")
        return self._client.submit_interaction(
            self.session_id,
            event_name=event_name,
            expected_revision=expected_revision,
            input_data=input_data,
            request_id=request_id,
        )

    def read_governed_context(
        self,
        *,
        max_prompt_tokens: int | None = None,
        max_objects: int | None = None,
        allow_full_content: bool | None = None,
    ) -> dict[str, Any]:
        return self._bridge.read_context(
            max_prompt_tokens=max_prompt_tokens,
            max_objects=max_objects,
            allow_full_content=allow_full_content,
        ).get("structuredContent", {})


class ClaudeAgentSdkAdapter:
    """Fail-closed adapter bridging Claude Agent SDK loops onto MDN Runtime Bridge."""

    adapter_name = "claude_agent_sdk"

    def __init__(
        self,
        *,
        client: MdnAgentClient | None = None,
        session_id: str,
        bridge: MdnRuntimeBridgeClient,
        tool_map: dict[str, str],
        external_run_ref: str | None = None,
        on_approval_required: Callable[[GovernedApprovalSuspended], None] | None = None,
    ) -> None:
        self.session_id = session_id
        self._core = GovernedThirdPartyBridgeCore(
            adapter_name=self.adapter_name,
            client=client,
            session_id=session_id,
            bridge=bridge,
            tool_map=tool_map,
            external_run_ref=external_run_ref,
            on_approval_required=on_approval_required,
        )

    def can_use_tool(self, tool_name: str, tool_input: dict[str, Any]) -> dict[str, Any]:
        try:
            self._core.resolve_bridge_tool(tool_name)
            return {"behavior": "allow", "updatedInput": sanitize_tool_args(tool_input)}
        except MdnBridgePolicyError as exc:
            return {"behavior": "deny", "message": exc.message, "interrupt": False}

    def execute_tool_use_block(
        self, block: dict[str, Any], *, idempotency_key: str | None = None
    ) -> tuple[dict[str, Any], GovernedToolOutcome]:
        tool_use_id = str(block["id"])
        outcome = self._core.invoke_tool(
            str(block["name"]),
            block.get("input", {}),
            idempotency_key=idempotency_key,
            call_id=tool_use_id,
        )
        if outcome.suspended_for_approval and outcome.approval is not None:
            payload = {
                "status": "approval_required",
                "action_directive": outcome.approval.action_directive,
                "approval_id": outcome.approval.approval_id,
                "tool_call_id": outcome.approval.tool_call_id,
                "resume_after_event_seq": outcome.approval.resume_after_event_seq,
                "reason": outcome.approval.reason,
            }
            return (
                {
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": json.dumps(payload),
                    "is_error": False,
                    "mdn_status": "approval_required",
                    "approval_id": outcome.approval.approval_id,
                    "action_directive": "suspend_and_await_resume",
                },
                outcome,
            )
        return (
            {
                "type": "tool_result",
                "tool_use_id": tool_use_id,
                "content": json.dumps(outcome.output),
                "is_error": not outcome.ok,
                "mdn_status": outcome.status,
            },
            outcome,
        )

    def on_stream_event(self, event: dict[str, Any], *, cursor: str | None = None) -> None:
        ev_type = str(event.get("type", ""))
        mapped = {
            "system": "runtime.turn.started",
            "result": "runtime.turn.completed",
        }.get(ev_type, "runtime.item")
        self._core.emit_bridge_event(mapped, event, cursor=cursor)

    def submit_context_item(
        self,
        event_name: str,
        input_data: Any,
        *,
        expected_revision: int,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return self._core.submit_context_item(
            event_name,
            input_data,
            expected_revision=expected_revision,
            request_id=request_id,
        )

    def read_governed_context(self) -> dict[str, Any]:
        return self._core.read_governed_context()


class OpenAiAgentsSdkAdapter:
    """Fail-closed adapter bridging OpenAI Agents SDK loops onto MDN Runtime Bridge."""

    adapter_name = "openai_agents_sdk"

    def __init__(
        self,
        *,
        client: MdnAgentClient | None = None,
        session_id: str,
        bridge: MdnRuntimeBridgeClient,
        tool_map: dict[str, str],
        external_run_ref: str | None = None,
        on_approval_required: Callable[[GovernedApprovalSuspended], None] | None = None,
    ) -> None:
        self.session_id = session_id
        self._core = GovernedThirdPartyBridgeCore(
            adapter_name=self.adapter_name,
            client=client,
            session_id=session_id,
            bridge=bridge,
            tool_map=tool_map,
            external_run_ref=external_run_ref,
            on_approval_required=on_approval_required,
        )

    def handle_tool_call(
        self, tool_call: dict[str, Any], *, idempotency_key: str | None = None
    ) -> tuple[dict[str, Any], GovernedToolOutcome]:
        raw_args = tool_call.get("arguments", {})
        if isinstance(raw_args, str):
            try:
                parsed_args = json.loads(raw_args) if raw_args.strip() else {}
            except json.JSONDecodeError as exc:
                raise MdnValidationError(f"Invalid JSON tool arguments: {exc}") from exc
            if not isinstance(parsed_args, dict):
                raise MdnValidationError("OpenAI tool arguments must decode to an object")
        else:
            parsed_args = raw_args

        call_id = str(tool_call.get("call_id") or uuid.uuid4())
        outcome = self._core.invoke_tool(
            str(tool_call["name"]),
            parsed_args,
            idempotency_key=idempotency_key,
            call_id=call_id,
        )
        if outcome.suspended_for_approval and outcome.approval is not None:
            output_str = json.dumps(
                {
                    "status": "approval_required",
                    "action_directive": outcome.approval.action_directive,
                    "approval_id": outcome.approval.approval_id,
                    "tool_call_id": outcome.approval.tool_call_id,
                    "resume_after_event_seq": outcome.approval.resume_after_event_seq,
                    "reason": outcome.approval.reason,
                }
            )
        else:
            output_str = json.dumps(outcome.output)
        return ({"call_id": call_id, "output": output_str}, outcome)

    def to_function_tools(
        self, descriptors: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        wrapped: list[dict[str, Any]] = []
        for desc in descriptors:
            name = str(desc["name"])
            self._core.resolve_bridge_tool(name)

            def _make_invoker(tool_name: str) -> Callable[..., str]:
                def _invoke(
                    raw_input: str | dict[str, Any],
                    *,
                    call_id: str | None = None,
                    idempotency_key: str | None = None,
                ) -> str:
                    res, _ = self.handle_tool_call(
                        {
                            "call_id": call_id or str(uuid.uuid4()),
                            "name": tool_name,
                            "arguments": raw_input,
                        },
                        idempotency_key=idempotency_key,
                    )
                    return str(res["output"])

                return _invoke

            wrapped.append(
                {
                    "type": "function",
                    "name": name,
                    "description": str(desc.get("description", "")),
                    "parameters": desc.get("parameters", {"type": "object"}),
                    "strict": True,
                    "invoke": _make_invoker(name),
                }
            )
        return wrapped

    def on_agent_start(self, agent_name: str, *, turn: int | None = None) -> None:
        self._core.emit_bridge_event(
            "runtime.turn.started",
            {"agent_name": agent_name, **({"turn": turn} if turn is not None else {})},
        )

    def on_agent_end(self, agent_name: str, output: Any) -> None:
        self._core.emit_bridge_event(
            "runtime.turn.completed",
            {"agent_name": agent_name, "output": output},
        )

    def submit_context_item(
        self,
        event_name: str,
        input_data: Any,
        *,
        expected_revision: int,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return self._core.submit_context_item(
            event_name,
            input_data,
            expected_revision=expected_revision,
            request_id=request_id,
        )


class GoogleAdkAdapter:
    """Fail-closed adapter bridging Google ADK loops onto MDN Runtime Bridge."""

    adapter_name = "google_adk"

    def __init__(
        self,
        *,
        client: MdnAgentClient | None = None,
        session_id: str,
        bridge: MdnRuntimeBridgeClient,
        tool_map: dict[str, str],
        external_run_ref: str | None = None,
        on_approval_required: Callable[[GovernedApprovalSuspended], None] | None = None,
    ) -> None:
        self.session_id = session_id
        self._core = GovernedThirdPartyBridgeCore(
            adapter_name=self.adapter_name,
            client=client,
            session_id=session_id,
            bridge=bridge,
            tool_map=tool_map,
            external_run_ref=external_run_ref,
            on_approval_required=on_approval_required,
        )

    def before_tool_callback(
        self, tool_name: str, args: dict[str, Any]
    ) -> dict[str, Any] | None:
        try:
            self._core.resolve_bridge_tool(tool_name)
            clean = sanitize_tool_args(args)
            for key in list(args.keys()):
                if key not in clean:
                    del args[key]
                else:
                    args[key] = clean[key]
            return None
        except MdnBridgePolicyError as exc:
            return {"status": "denied", "error": exc.message}

    def invoke_adk_tool(
        self,
        tool_name: str,
        args: dict[str, Any],
        *,
        invocation_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> tuple[dict[str, Any], GovernedToolOutcome]:
        outcome = self._core.invoke_tool(
            tool_name,
            args,
            idempotency_key=idempotency_key,
            call_id=invocation_id,
        )
        if outcome.suspended_for_approval and outcome.approval is not None:
            return (
                {
                    "status": "approval_required",
                    "action_directive": outcome.approval.action_directive,
                    "approval_id": outcome.approval.approval_id,
                    "tool_call_id": outcome.approval.tool_call_id,
                    "resume_after_event_seq": outcome.approval.resume_after_event_seq,
                    "reason": outcome.approval.reason,
                },
                outcome,
            )
        return ({"status": outcome.status, "result": outcome.output}, outcome)

    def before_model_callback(
        self, agent_name: str, *, invocation_id: str | None = None
    ) -> None:
        self._core.emit_bridge_event(
            "runtime.turn.started",
            {
                "agent_name": agent_name,
                **({"invocation_id": invocation_id} if invocation_id else {}),
            },
        )

    def after_agent_callback(
        self, agent_name: str, final_output: Any, *, invocation_id: str | None = None
    ) -> None:
        self._core.emit_bridge_event(
            "runtime.turn.completed",
            {
                "agent_name": agent_name,
                "final_output": final_output,
                **({"invocation_id": invocation_id} if invocation_id else {}),
            },
        )

    def sync_state_delta_as_context_item(
        self,
        event_name: str,
        state_delta: dict[str, Any],
        *,
        expected_revision: int,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return self._core.submit_context_item(
            event_name,
            state_delta,
            expected_revision=expected_revision,
            request_id=request_id,
        )

    def read_governed_context(self) -> dict[str, Any]:
        return self._core.read_governed_context()
