"""Entry point for a local delegated SDK program."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import sys
from typing import Any, NoReturn

from .client import MdnRuntimeBridgeClient


@dataclass(frozen=True)
class ProgramResume:
    external_run_ref: str | None
    cursor: str | None
    delta_events: list[dict[str, Any]]
    degraded_rehydrate: bool


@dataclass(frozen=True)
class GovernedProgramContext:
    task: str
    step: dict[str, str]
    bridge: MdnRuntimeBridgeClient
    resume: ProgramResume | None
    set_external_run_ref: Callable[[str], None]


def _required(key: str) -> str:
    value = os.environ.get(key)
    if not value:
        raise ValueError(f"Missing {key}")
    return value


def _read_input(key: str) -> str:
    path = os.environ.get(key + "_FILE")
    if path is None:
        return _required(key)
    try:
        return Path(path).read_bytes().decode("utf-8")
    except (OSError, UnicodeError):
        raise ValueError(f"Cannot read {key}_FILE") from None


def _resume_input() -> ProgramResume | None:
    key = "MDN_AGENTS_RESUME_DELTA_EVENTS"
    keys = (key, key + "_FILE", "MDN_AGENTS_RESUME_EXTERNAL_REF", "MDN_AGENTS_RESUME_CURSOR",
            "MDN_AGENTS_RESUME_DEGRADED_REHYDRATE")
    if not any(name in os.environ for name in keys):
        return None
    try:
        events = json.loads(_read_input(key))
    except json.JSONDecodeError:
        raise ValueError(f"Invalid JSON in {key}") from None
    if not isinstance(events, list) or not all(isinstance(event, dict) for event in events):
        raise ValueError(f"Expected an event array in {key}")
    return ProgramResume(
        external_run_ref=os.environ.get("MDN_AGENTS_RESUME_EXTERNAL_REF"),
        cursor=os.environ.get("MDN_AGENTS_RESUME_CURSOR"),
        delta_events=events,
        degraded_rehydrate=os.environ.get("MDN_AGENTS_RESUME_DEGRADED_REHYDRATE") == "1",
    )


def _finish(code: int) -> NoReturn:
    # SystemExit only stops the calling thread. Never wait for vendor SDK threads.
    try:
        sys.stdout.flush()
        sys.stderr.flush()
    finally:
        os._exit(code)


class _ProgramBridge(MdnRuntimeBridgeClient):
    def invoke_delegated_tool(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        result = super().invoke_delegated_tool(*args, **kwargs)
        if (result["status"] == "approval_required"
                or result["action_directive"] == "suspend_and_await_resume"):
            if result["idempotent_replay"]:
                raise RuntimeError("This call was already decided. Read the result from the resume events.")
            _finish(0)
        return result


def run_governed_program(handler: Callable[[GovernedProgramContext], str]) -> NoReturn:
    """Run one attempt. A parked attempt exits before the tool returns."""
    token = os.environ.get("MDN_AGENTS_BRIDGE_TOKEN", "").strip()

    def redact(value: str) -> str:
        if token:
            value = value.replace(token, "[REDACTED]")
        return re.sub(r"mf_rtb_[A-Za-z0-9_.-]+", "[REDACTED]", value)

    def emit(**event: str) -> None:
        print(json.dumps(event), flush=True)

    has_ref = False

    def set_external_run_ref(ref: str) -> None:
        nonlocal has_ref
        if has_ref or not ref.strip():
            raise ValueError("Set a non-empty external run reference once")
        emit(type="session.started", session_id=redact(ref))
        has_ref = True

    try:
        bridge_token = _required("MDN_AGENTS_BRIDGE_TOKEN")
        url = _required("MDN_AGENTS_BRIDGE_URL").rstrip("/")
        suffix = "/api/runtime-bridge"
        if not url.endswith(suffix):
            raise ValueError("Invalid MDN_AGENTS_BRIDGE_URL")
        bridge = _ProgramBridge(base_url=url.removesuffix(suffix), bridge_token=bridge_token)
        task = _read_input("MDN_AGENTS_AGENT_TASK")
        resume = _resume_input()
        step = bridge.initialize().get("bridgeContext")
        if not step or not all(step.get(k) for k in ("session_id", "workflow_step_run_id", "attempt_id")):
            raise ValueError("Bridge initialize did not return a step identity")
        attempt = os.environ.get("MDN_AGENTS_BRIDGE_ATTEMPT_ID")
        if attempt and step["attempt_id"] != attempt:
            raise ValueError("Bridge attempt does not match MDN_AGENTS_BRIDGE_ATTEMPT_ID")
        emit(type="turn.started")
        answer = handler(GovernedProgramContext(task, step, bridge, resume, set_external_run_ref))
        if not isinstance(answer, str) or not answer.strip():
            raise ValueError("Expected a non-empty final answer")
        emit(type="turn.completed", final_message=redact(answer))
    except (Exception, SystemExit) as error:
        if isinstance(error, SystemExit):
            if error.code is None:
                _finish(0)
            if isinstance(error.code, int):
                _finish(error.code)
        print(redact(str(error)), file=sys.stderr)
        _finish(1)
    _finish(0)
