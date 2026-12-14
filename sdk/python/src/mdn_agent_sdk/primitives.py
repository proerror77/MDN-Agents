from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Any, Callable, Literal

from .errors import MdnValidationError

RiskLevel = Literal["low", "medium", "high", "critical"]
EffectTargetKind = Literal[
    "ontology_action",
    "mcp_tool",
    "native_connector",
    "workspace_write",
    "artifact",
    "custom",
]
ContextItemSource = Literal[
    "session_interaction",
    "ontology_object_set",
    "semantic_context_packet",
    "user_input",
    "computed",
]

SAFE_TOOL_NAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$")
CONTEXT_ITEM_NAME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$")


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
class ToolSpec:
    name: str
    description: str
    input_schema: dict[str, Any]
    risk_level: RiskLevel = "low"
    requires_approval: bool = False
    idempotent: bool = True
    bridge_tool_name: str | None = None
    handler: Callable[..., Any] | None = None

    def __post_init__(self) -> None:
        if not SAFE_TOOL_NAME_RE.match(self.name.strip()):
            raise MdnValidationError(f"Invalid tool name '{self.name}'")
        if not self.description.strip():
            raise MdnValidationError(f"Tool '{self.name}' requires a non-empty description")

    def validate_input(self, payload: dict[str, Any]) -> dict[str, Any]:
        issues = validate_json_schema(self.input_schema, payload, f"tool({self.name}).input")
        if issues:
            raise MdnValidationError(f"Invalid input for tool '{self.name}'", issues)
        return payload

    def execute(self, payload: dict[str, Any]) -> Any:
        self.validate_input(payload)
        if self.handler is None:
            raise MdnValidationError(f"Tool '{self.name}' has no local handler")
        return self.handler(**payload)

    def to_descriptor(self) -> dict[str, Any]:
        desc: dict[str, Any] = {
            "name": self.name,
            "description": self.description,
            "input_schema": self.input_schema,
            "risk_level": self.risk_level,
            "requires_approval": self.requires_approval,
            "idempotent": self.idempotent,
        }
        if self.bridge_tool_name:
            desc["bridge_tool_name"] = self.bridge_tool_name
        return desc


def tool(
    *,
    name: str | None = None,
    description: str,
    input_schema: dict[str, Any],
    risk_level: RiskLevel = "low",
    requires_approval: bool | None = None,
    idempotent: bool | None = None,
    bridge_tool_name: str | None = None,
) -> Callable[[Callable[..., Any]], ToolSpec]:
    """Decorator defining a typed Pro-Code MDN Agent tool."""

    def decorator(fn: Callable[..., Any]) -> ToolSpec:
        resolved_name = (name or fn.__name__).strip()
        resolved_approval = (
            requires_approval
            if requires_approval is not None
            else risk_level in ("high", "critical")
        )
        resolved_idempotent = idempotent if idempotent is not None else (risk_level == "low")
        return ToolSpec(
            name=resolved_name,
            description=description.strip(),
            input_schema=input_schema,
            risk_level=risk_level,
            requires_approval=resolved_approval,
            idempotent=resolved_idempotent,
            bridge_tool_name=bridge_tool_name,
            handler=fn,
        )

    return decorator


@dataclass(frozen=True)
class EffectSpec:
    name: str
    description: str
    target_kind: EffectTargetKind
    risk_level: RiskLevel
    input_schema: dict[str, Any]
    requires_approval: bool = True
    idempotency_key_field: str = "request_id"
    compensable: bool = False
    handler: Callable[..., Any] | None = None

    def __post_init__(self) -> None:
        if not SAFE_TOOL_NAME_RE.match(self.name.strip()):
            raise MdnValidationError(f"Invalid effect name '{self.name}'")
        if not self.description.strip():
            raise MdnValidationError(f"Effect '{self.name}' requires a non-empty description")

    def validate_input(self, payload: dict[str, Any]) -> dict[str, Any]:
        issues = validate_json_schema(self.input_schema, payload, f"effect({self.name}).input")
        if issues:
            raise MdnValidationError(f"Invalid input for effect '{self.name}'", issues)
        return payload

    def to_descriptor(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "target_kind": self.target_kind,
            "risk_level": self.risk_level,
            "requires_approval": self.requires_approval,
            "idempotency_key_field": self.idempotency_key_field,
            "compensable": self.compensable,
            "input_schema": self.input_schema,
        }


def effect(
    *,
    name: str | None = None,
    description: str,
    target_kind: EffectTargetKind = "ontology_action",
    risk_level: RiskLevel = "high",
    input_schema: dict[str, Any],
    requires_approval: bool = True,
    idempotency_key_field: str = "request_id",
    compensable: bool = False,
) -> Callable[[Callable[..., Any]], EffectSpec]:
    """Decorator defining a governed side-effecting Operation (Palantir Effect)."""

    def decorator(fn: Callable[..., Any]) -> EffectSpec:
        return EffectSpec(
            name=(name or fn.__name__).strip(),
            description=description.strip(),
            target_kind=target_kind,
            risk_level=risk_level,
            input_schema=input_schema,
            requires_approval=requires_approval,
            idempotency_key_field=idempotency_key_field,
            compensable=compensable,
            handler=fn,
        )

    return decorator


@dataclass(frozen=True)
class ContextItemSpec:
    name: str
    schema: dict[str, Any]
    description: str = ""
    source: ContextItemSource = "session_interaction"
    semantic_scope: dict[str, Any] | None = None
    freshness_seconds: int | None = None
    required: bool = False
    default_value: Any = None

    def __post_init__(self) -> None:
        if not CONTEXT_ITEM_NAME_RE.match(self.name.strip()):
            raise MdnValidationError(f"Invalid context item name '{self.name}'")

    def validate_value(self, value: Any) -> Any:
        issues = validate_json_schema(self.schema, value, f"contextItem({self.name})")
        if issues:
            raise MdnValidationError(f"Invalid value for context item '{self.name}'", issues)
        return value

    def to_descriptor(self) -> dict[str, Any]:
        desc: dict[str, Any] = {
            "name": self.name,
            "description": self.description,
            "schema": self.schema,
            "source": self.source,
            "required": self.required,
        }
        if self.semantic_scope is not None:
            desc["semantic_scope"] = self.semantic_scope
        if self.freshness_seconds is not None:
            desc["freshness_seconds"] = self.freshness_seconds
        if self.default_value is not None:
            desc["default_value"] = self.default_value
        return desc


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
    """Pro-Code declarative Agent specification aligned with MDN Agents + Palantir Agent SDK."""

    name: str
    model: str
    system_prompt: str
    role: str = "specialist"
    kind: str = "managed"
    provider: str = "openai"
    runtime_profile_id: str | None = None
    team_id: str | None = None
    project_id: str | None = None
    inputs_schema: dict[str, Any] | None = None
    context_variables: dict[str, ContextItemSpec | dict[str, Any]] = field(default_factory=dict)
    context_items: list[ContextItemSpec] = field(default_factory=list)
    tools: list[ToolSpec | str] = field(default_factory=list)
    effects: list[EffectSpec] = field(default_factory=list)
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

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise MdnValidationError("AgentSpec requires a non-empty name")
        if not self.model.strip():
            raise MdnValidationError(f"AgentSpec '{self.name}' requires a non-empty model")
        if not self.system_prompt.strip():
            raise MdnValidationError(f"AgentSpec '{self.name}' requires a non-empty system_prompt")

    def tool_specs(self) -> dict[str, ToolSpec]:
        return {t.name: t for t in self.tools if isinstance(t, ToolSpec)}

    def tool_names(self) -> list[str]:
        seen: list[str] = []
        for item in self.tools:
            tname = item if isinstance(item, str) else item.name
            if tname and tname not in seen:
                seen.append(tname)
        return seen

    def effect_specs(self) -> dict[str, EffectSpec]:
        return {eff.name: eff for eff in self.effects}

    def all_context_items(self) -> dict[str, ContextItemSpec]:
        items = {item.name: item for item in self.context_items}
        for key, val in self.context_variables.items():
            if isinstance(val, ContextItemSpec):
                items[val.name] = val
            elif isinstance(val, dict) and key not in items and CONTEXT_ITEM_NAME_RE.match(key):
                items[key] = ContextItemSpec(name=key, schema=val, source="computed")
        return items

    def normalized_approval_policy(self) -> dict[str, Any]:
        # Server-side `evaluate_agent_version_policy` reads `approval_required`,
        # `blocked_tools`, and `allowed_tools` (crates/mdn-agents-api/src/policy.rs).
        req_tools = set(self.approval_policy.get("approval_required", []))
        req_tools.update(self.approval_policy.get("require_approval_for", []))
        for spec in self.tool_specs().values():
            if spec.requires_approval:
                req_tools.add(spec.name)
        for eff in self.effects:
            if eff.requires_approval:
                req_tools.add(eff.name)
        merged = {
            k: v
            for k, v in self.approval_policy.items()
            if k != "require_approval_for"
        }
        merged["approval_required"] = sorted(req_tools)
        merged["blocked_tools"] = sorted(set(self.approval_policy.get("blocked_tools", [])))
        merged.setdefault("require_four_eyes", True)
        return merged

    def assembled_runtime_config(self) -> dict[str, Any]:
        cfg = dict(self.runtime_config)
        if self.inputs_schema is not None:
            cfg["inputs_schema"] = self.inputs_schema
        ctx_items = self.all_context_items()
        if ctx_items:
            cfg["context_items"] = [item.to_descriptor() for item in ctx_items.values()]
        if self.effects:
            cfg["effects"] = [eff.to_descriptor() for eff in self.effects]
        if self.session_interaction is not None:
            cfg["session_interaction"] = (
                self.session_interaction.to_dict()
                if isinstance(self.session_interaction, SessionInteractionSpec)
                else dict(self.session_interaction)
            )
        return cfg

    def validate_inputs(self, inputs: dict[str, Any]) -> None:
        if self.inputs_schema is None:
            return
        issues = validate_json_schema(self.inputs_schema, inputs, f"agent({self.name}).inputs")
        if issues:
            raise MdnValidationError(f"Invalid inputs for agent '{self.name}'", issues)

    def to_create_agent_payload(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "provider": self.provider,
            "model": self.model,
            "team_id": self.team_id,
            "project_id": self.project_id,
            "runtime_profile_id": self.runtime_profile_id,
            "agent_role": self.role,
            "system_prompt": self.system_prompt,
            "runtime_config": self.assembled_runtime_config(),
            "tools": self.tool_names(),
            "tool_policy": self.normalized_approval_policy(),
            "mcp_server_ids": list(self.mcp_server_ids),
            "skill_ids": list(self.skill_ids),
            "workflow_pack_ids": list(self.workflow_pack_ids),
            "remote_computer_profile": dict(self.remote_computer_profile),
            "semantic_scopes": dict(self.semantic_scopes),
            "release_state": self.release_state,
            "fde_profile": self.fde_profile,
        }

    def to_create_version_payload(
        self, overrides: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        ov = overrides or {}
        return {
            "provider": ov.get("provider", self.provider),
            "model": ov.get("model", self.model),
            "runtime_profile_id": ov.get("runtime_profile_id", self.runtime_profile_id),
            "system_prompt": ov.get("system_prompt", self.system_prompt),
            "tools": ov.get("tools", self.tool_names()),
            "runtime_config": ov.get("runtime_config", self.assembled_runtime_config()),
            "approval_policy": ov.get("approval_policy", self.normalized_approval_policy()),
            "mcp_server_ids": ov.get("mcp_server_ids", list(self.mcp_server_ids)),
            "skill_ids": ov.get("skill_ids", list(self.skill_ids)),
            "workflow_pack_ids": ov.get("workflow_pack_ids", list(self.workflow_pack_ids)),
            "remote_computer_profile": ov.get(
                "remote_computer_profile", dict(self.remote_computer_profile)
            ),
            "semantic_scopes": ov.get("semantic_scopes", dict(self.semantic_scopes)),
        }
