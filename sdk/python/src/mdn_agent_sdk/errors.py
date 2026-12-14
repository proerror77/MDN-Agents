from __future__ import annotations

from typing import Any


class MdnAgentError(Exception):
    """Structured error raised when MDN Agents rejects or fails a request."""

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        code: str = "MDN_AGENT_ERROR",
        body: Any = None,
        request_id: str | None = None,
        retryable: bool | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.body = body
        self.request_id = request_id
        self.retryable = (
            retryable if retryable is not None else (status is not None and status >= 500)
        )


class MdnBridgePolicyError(MdnAgentError):
    """Raised fail-closed when a Runtime Bridge or third-party adapter call violates policy."""

    def __init__(
        self,
        reason: str,
        *,
        tool_name: str | None = None,
        status: int = 403,
        body: Any = None,
    ) -> None:
        msg = (
            f"Bridge policy denied tool '{tool_name}': {reason}"
            if tool_name
            else f"Bridge policy denied: {reason}"
        )
        super().__init__(
            msg,
            status=status,
            code="BRIDGE_POLICY_DENIED",
            body=body,
            retryable=False,
        )
        self.tool_name = tool_name
        self.reason = reason


class MdnValidationError(MdnAgentError):
    """Raised when SDK inputs fail client-side schema or contract validation."""

    def __init__(self, message: str, issues: list[str] | None = None) -> None:
        self.issues = list(issues or [])
        super().__init__(
            message,
            status=400,
            code="SDK_VALIDATION_ERROR",
            body={"issues": self.issues},
            retryable=False,
        )
