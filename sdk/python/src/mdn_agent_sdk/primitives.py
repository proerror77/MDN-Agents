from __future__ import annotations

import math
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any

from .errors import MdnValidationError

# Declarations that MDN Agents does not run, and the feature that covers each one.
_UNSUPPORTED_OPTIONS = {
    "inputs_schema": "Declare the typed input as an event in `session_interaction`.",
    "context_items": "Declare typed context in `session_interaction.context_types`.",
    "context_variables": "Read the value from Foundry through `mcp.call`.",
    "effects": "Put the side effect in a Foundry Action and call it through `mcp.call`.",
}


def _refuse_unsupported(settings: dict[str, Any]) -> None:
    # Earlier versions of the SDK wrote these declarations to `runtime_config`.
    for option, advice in _UNSUPPORTED_OPTIONS.items():
        if option in settings:
            raise MdnValidationError(f"MDN Agents does not run `{option}`. {advice}")


def validate_json_schema(
    schema: dict[str, Any] | None,
    value: Any,
    path: str = "$",
) -> list[str]:
    """Zero-dependency JSON Schema subset validator matching MDN Agents contracts."""
    if not schema:
        return []

    issues: list[str] = []

    if "enum" in schema:
        if not any(
            value == option and type(value) is type(option)
            for option in schema["enum"]
        ):
            issues.append(f"{path}: value {value!r} must be one of {schema['enum']!r}")
            return issues

    expected_type = schema.get("type")
    if expected_type is not None and not _matches_type(expected_type, value):
        issues.append(f"{path}: expected type '{expected_type}', got '{type(value).__name__}'")
        return issues

    if isinstance(value, str):
        if "minLength" in schema and len(value) < int(schema["minLength"]):
            issues.append(f"{path}: length {len(value)} < minLength {schema['minLength']}")
        if "maxLength" in schema and len(value) > int(schema["maxLength"]):
            issues.append(f"{path}: length {len(value)} > maxLength {schema['maxLength']}")

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            issues.append(f"{path}: {value} < minimum {schema['minimum']}")
        if "exclusiveMinimum" in schema and value <= schema["exclusiveMinimum"]:
            issues.append(f"{path}: {value} must be > {schema['exclusiveMinimum']}")
        if "maximum" in schema and value > schema["maximum"]:
            issues.append(f"{path}: {value} > maximum {schema['maximum']}")

    if isinstance(value, list) and isinstance(schema.get("items"), dict):
        for idx, elem in enumerate(value):
            issues.extend(validate_json_schema(schema["items"], elem, f"{path}[{idx}]"))

    if isinstance(value, dict):
        for req_key in schema.get("required", []):
            if req_key not in value or value[req_key] is None:
                issues.append(f"{path}.{req_key}: required property is missing")
        props = schema.get("properties") or {}
        for prop_key, prop_schema in props.items():
            if prop_key in value and value[prop_key] is not None:
                issues.extend(
                    validate_json_schema(prop_schema, value[prop_key], f"{path}.{prop_key}")
                )
        addl = schema.get("additionalProperties")
        if addl is False:
            for key in value:
                if key not in props:
                    issues.append(f"{path}.{key}: additional property is not allowed")
        elif isinstance(addl, dict):
            for key, prop_val in value.items():
                if key not in props:
                    issues.extend(validate_json_schema(addl, prop_val, f"{path}.{key}"))

    return issues


def _matches_type(expected: str, value: Any) -> bool:
    if expected == "null":
        return value is None
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(float(value))
        )
    if expected == "array":
        return isinstance(value, list)
    if expected == "object":
        return isinstance(value, dict)
    return False


@dataclass(frozen=True)
class SessionInteractionSpec:
    states: list[str]
    initial_state: str
    context_types: dict[str, dict[str, Any]]
    events: dict[str, dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "states": list(self.states),
            "initial_state": self.initial_state,
            "context_types": dict(self.context_types),
            "events": dict(self.events),
        }


@dataclass
class AgentSpec:
    """
    Declares an agent. A definition contains only what the server runs: tool names, bound MCP
    servers, tool rules and the typed interaction contract. Custom logic belongs in a Foundry
    Function or Action that the agent calls through `mcp.call`.

    `approval_policy` uses the keys of the server: `approval_required`, `blocked_tools` and
    `allowed_tools`. A rule names a tool, or an MCP tool that the agent calls through `mcp.call`.
    The server refuses a key that it does not use.
    """

    name: str
    model: str
    system_prompt: str
    role: str = "specialist"
    kind: str = "managed"
    provider: str = "openai"
    runtime_profile_id: str | None = None
    team_id: str | None = None
    project_id: str | None = None
    tools: list[str] = field(default_factory=list)
    mcp_server_ids: list[str] = field(default_factory=list)
    skill_ids: list[str] = field(default_factory=list)
    workflow_pack_ids: list[str] = field(default_factory=list)
    semantic_scopes: dict[str, Any] = field(default_factory=dict)
    approval_policy: dict[str, Any] = field(default_factory=dict)
    session_interaction: SessionInteractionSpec | dict[str, Any] | None = None
    runtime_config: dict[str, Any] = field(default_factory=dict)
    remote_computer_profile: dict[str, Any] = field(default_factory=dict)
    release_state: str = "draft"
    fde_profile: str | None = None

    def __new__(cls, *args: Any, **options: Any) -> AgentSpec:
        _refuse_unsupported(options)
        return super().__new__(cls)

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise MdnValidationError("AgentSpec requires a non-empty name")
        if not self.model.strip():
            raise MdnValidationError(f"AgentSpec '{self.name}' requires a non-empty model")
        if not self.system_prompt.strip():
            raise MdnValidationError(f"AgentSpec '{self.name}' requires a non-empty system_prompt")
        _refuse_unsupported(self.runtime_config)
        for tool in self.tools:
            if not isinstance(tool, str):
                label = getattr(tool, "name", None) or getattr(tool, "__name__", "tool")
                raise MdnValidationError(
                    f"AgentSpec '{self.name}': MDN Agents does not run the local handler of "
                    f"'{label}'. Put the logic in a Foundry Function and call it through "
                    "`mcp.call`. Pass local stand-ins to `AgentTestHarness`."
                )

    def interaction_contract(self) -> dict[str, Any] | None:
        if isinstance(self.session_interaction, SessionInteractionSpec):
            return self.session_interaction.to_dict()
        if self.session_interaction is not None:
            return self.session_interaction
        return self.runtime_config.get("session_interaction")

    def published_policy(self) -> dict[str, Any]:
        return {"approval_required": [], "blocked_tools": [], **self.approval_policy}

    def to_create_agent_payload(self) -> dict[str, Any]:
        _refuse_unsupported(self.runtime_config)
        return deepcopy({
            **self._shared_payload(),
            "name": self.name,
            "kind": self.kind,
            "team_id": self.team_id,
            "project_id": self.project_id,
            "agent_role": self.role,
            "tool_policy": self.published_policy(),
            "release_state": self.release_state,
            "fde_profile": self.fde_profile,
        })

    def to_create_version_payload(
        self, overrides: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        version = {
            **self._shared_payload(),
            "approval_policy": self.published_policy(),
            **(overrides or {}),
        }
        _refuse_unsupported(version["runtime_config"] or {})
        return deepcopy(version)

    def _shared_payload(self) -> dict[str, Any]:
        runtime_config = dict(self.runtime_config)
        contract = self.interaction_contract()
        if contract is not None:
            runtime_config["session_interaction"] = contract
        return {
            "provider": self.provider,
            "model": self.model,
            "runtime_profile_id": self.runtime_profile_id,
            "system_prompt": self.system_prompt,
            "tools": list(dict.fromkeys(self.tools)),
            "runtime_config": runtime_config,
            "mcp_server_ids": list(self.mcp_server_ids),
            "skill_ids": list(self.skill_ids),
            "workflow_pack_ids": list(self.workflow_pack_ids),
            "remote_computer_profile": dict(self.remote_computer_profile),
            "semantic_scopes": dict(self.semantic_scopes),
        }
