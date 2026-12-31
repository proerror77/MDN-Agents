from __future__ import annotations

import json
import unittest
from pathlib import Path
from typing import Any

from mdn_agent_sdk import (
    AgentSpec,
    AgentTestHarness,
    LocalTool,
    MdnBridgePolicyError,
    MdnValidationError,
    SessionInteractionSpec,
    validate_json_schema,
)
from mdn_agent_sdk.testing import BUILT_IN_TOOLS

MCP_SERVER_ID = "44444444-4444-4444-8444-444444444444"


def deal_desk(**overrides: Any) -> AgentSpec:
    options: dict[str, Any] = {
        "name": "sales-deal-desk",
        "provider": "deepseek",
        "model": "deepseek-flash",
        "system_prompt": "You assist with governed deal desk reviews.",
        "tools": ["mcp.call", "semantic_object.fetch"],
        "mcp_server_ids": [MCP_SERVER_ID],
        "approval_policy": {
            "approval_required": ["apply_ontology_action"],
            "blocked_tools": ["shell.exec"],
        },
        "session_interaction": SessionInteractionSpec(
            states=["waiting", "review"],
            initial_state="waiting",
            context_types={
                "adjustment": {
                    "type": "object",
                    "required": ["amount", "reason"],
                    "properties": {
                        "amount": {"type": "number", "exclusiveMinimum": 0},
                        "reason": {"type": "string", "minLength": 1},
                    },
                    "additionalProperties": False,
                }
            },
            events={
                "quote.adjust": {
                    "from": ["waiting"],
                    "to": "review",
                    "context_type": "adjustment",
                }
            },
        ),
    }
    return AgentSpec(**{**options, **overrides})


FOUNDRY = LocalTool(
    name="mcp.call",
    input_schema={
        "type": "object",
        "required": ["server", "tool"],
        "properties": {
            "server": {"type": "string"},
            "tool": {"type": "string"},
            "args": {"type": "object"},
        },
    },
    handler=lambda call: {"tool": call["tool"], "args": call.get("args")},
)


class AgentSpecTestCase(unittest.TestCase):
    def test_publishes_only_settings_that_the_server_uses(self) -> None:
        spec = deal_desk()
        created = spec.to_create_agent_payload()
        self.assertEqual(created["tools"], ["mcp.call", "semantic_object.fetch"])
        self.assertEqual(created["mcp_server_ids"], [MCP_SERVER_ID])
        self.assertEqual(list(created["runtime_config"]), ["session_interaction"])
        self.assertEqual(
            created["tool_policy"],
            {"approval_required": ["apply_ontology_action"], "blocked_tools": ["shell.exec"]},
        )

        version = spec.to_create_version_payload({"model": "deepseek-chat"})
        self.assertEqual(version["model"], "deepseek-chat")
        self.assertEqual(version["runtime_config"], created["runtime_config"])
        self.assertEqual(version["approval_policy"], created["tool_policy"])

    def test_refuses_a_local_handler_and_says_where_the_logic_belongs(self) -> None:
        with self.assertRaises(MdnValidationError) as raised:
            deal_desk(tools=[FOUNDRY])
        self.assertIn("mcp.call", str(raised.exception))
        self.assertIn("Foundry Function", str(raised.exception))

    def test_refuses_declarations_that_the_server_does_not_run(self) -> None:
        for option in ("inputs_schema", "context_variables", "context_items", "effects"):
            with self.subTest(option), self.assertRaisesRegex(MdnValidationError, option):
                deal_desk(**{option: {}})

    def test_refuses_the_runtime_keys_that_earlier_versions_of_the_sdk_wrote(self) -> None:
        for key in ("inputs_schema", "context_items", "effects"):
            runtime_config = {key: {"type": "object"}}
            with self.subTest(key), self.assertRaisesRegex(MdnValidationError, key):
                deal_desk(runtime_config=runtime_config)
            with self.subTest(key), self.assertRaisesRegex(MdnValidationError, key):
                deal_desk().to_create_version_payload({"runtime_config": runtime_config})
        # The server checks any other key.
        created = deal_desk(runtime_config={"execution_lane": "read"}).to_create_agent_payload()
        self.assertEqual(created["runtime_config"]["execution_lane"], "read")

    def test_keeps_an_explicit_empty_allowlist_and_unknown_policy_keys(self) -> None:
        def policy(approval_policy: dict[str, Any]) -> dict[str, Any]:
            return deal_desk(approval_policy=approval_policy).to_create_agent_payload()["tool_policy"]

        rule = {"tool": "file.write", "risk": "high"}
        self.assertEqual(
            policy({"approval_required": [rule]}),
            {"approval_required": [rule], "blocked_tools": []},
        )
        # An empty allowlist denies every tool. It must not disappear.
        self.assertEqual(policy({"allowed_tools": []})["allowed_tools"], [])
        # The server refuses a key that it does not use, so the SDK must not hide one.
        self.assertIs(policy({"require_four_eyes": True})["require_four_eyes"], True)


class AgentTestHarnessTestCase(unittest.TestCase):
    def test_runs_stand_ins_under_the_approval_policy_of_the_agent(self) -> None:
        harness = AgentTestHarness(deal_desk(), [FOUNDRY])

        read = harness.invoke_tool("mcp.call", {"server": "crm", "tool": "query_ontology"})
        self.assertEqual(read["status"], "completed")
        self.assertEqual(read["output"], {"tool": "query_ontology", "args": None})

        write = {"server": "crm", "tool": "apply_ontology_action", "args": {"percent": 15}}
        self.assertEqual(harness.invoke_tool("mcp.call", write)["status"], "approval_required")
        harness.grant_approval_for("apply_ontology_action")
        self.assertEqual(harness.invoke_tool("mcp.call", write)["status"], "completed")

        with self.assertRaises(MdnValidationError):
            harness.invoke_tool("mcp.call", {"server": "crm"})
        with self.assertRaises(MdnBridgePolicyError):
            harness.invoke_tool("shell.exec", {})
        self.assertEqual(
            [call["status"] for call in harness.invocations],
            ["completed", "approval_required", "completed", "denied"],
        )

    def test_refuses_unlisted_tools_and_calls_without_a_stand_in(self) -> None:
        harness = AgentTestHarness(deal_desk(), [FOUNDRY])
        with self.assertRaises(MdnBridgePolicyError):
            harness.invoke_tool("file.write", {})
        with self.assertRaises(MdnValidationError):
            harness.invoke_tool("semantic_object.fetch", {})
        with self.assertRaises(MdnValidationError):
            AgentTestHarness(deal_desk(tools=["file.read"]), [FOUNDRY])

    def test_applies_an_allowlist_to_tools_and_to_mcp_tools(self) -> None:
        def call(allowed_tools: list[str], tool: str) -> dict[str, Any]:
            harness = AgentTestHarness(
                deal_desk(approval_policy={"allowed_tools": allowed_tools}), [FOUNDRY]
            )
            return harness.invoke_tool("mcp.call", {"server": "crm", "tool": tool})

        with self.assertRaises(MdnBridgePolicyError):
            call(["semantic_object.fetch"], "query_ontology")
        # `mcp.call` alone allows every MCP tool. An MCP tool name narrows the list to such names.
        self.assertEqual(call(["mcp.call"], "apply_ontology_action")["status"], "completed")
        # A built-in tool that the agent does not have is still not an MCP tool.
        built_in = ["mcp.call", "sql.query"]
        self.assertEqual(call(built_in, "apply_ontology_action")["status"], "completed")
        narrowed = ["mcp.call", "query_ontology"]
        self.assertEqual(call(narrowed, "query_ontology")["status"], "completed")
        with self.assertRaises(MdnBridgePolicyError):
            call(narrowed, "apply_ontology_action")

    def test_knows_the_built_in_tools_of_the_server(self) -> None:
        contract = Path(__file__).parents[3] / "contracts/agent-tools/mdn-built-in-tools-v1.json"
        tools = json.loads(contract.read_text(encoding="utf-8"))["tools"]
        self.assertEqual(sorted(BUILT_IN_TOOLS), tools)

    def test_checks_the_typed_input_of_a_declared_event(self) -> None:
        harness = AgentTestHarness(deal_desk())
        harness.validate_interaction("quote.adjust", {"amount": 750, "reason": "Approved tier"})
        with self.assertRaises(MdnValidationError):
            harness.validate_interaction("quote.adjust", {"amount": -5, "reason": "bad"})
        with self.assertRaises(MdnValidationError):
            harness.validate_interaction("quote.close", {})


class ValidateJsonSchemaTestCase(unittest.TestCase):
    def test_refuses_bool_as_int_unknown_types_and_undeclared_properties(self) -> None:
        self.assertTrue(validate_json_schema({"enum": [1, 2]}, True))
        self.assertTrue(validate_json_schema({"type": "nonexistent_type"}, "x"))
        self.assertTrue(
            validate_json_schema({"type": "object", "additionalProperties": False}, {"x": 1})
        )


if __name__ == "__main__":
    unittest.main()
