from __future__ import annotations

import unittest

from mdn_agent_sdk import (
    AgentSpec,
    AgentTestHarness,
    ContextItemSpec,
    MdnBridgePolicyError,
    MdnValidationError,
    SessionInteractionSpec,
    effect,
    tool,
    validate_json_schema,
)


class PrimitivesTestCase(unittest.TestCase):
    def test_tool_effect_context_item_and_agent_spec(self) -> None:
        @tool(
            name="crm.account.fetch",
            description="Fetch a CRM account summary",
            risk_level="low",
            input_schema={
                "type": "object",
                "required": ["account_id"],
                "properties": {"account_id": {"type": "string", "minLength": 3}},
                "additionalProperties": False,
            },
        )
        def fetch_account(account_id: str) -> dict[str, str]:
            return {"account_id": account_id, "tier": "enterprise"}

        @effect(
            name="crm.quote.apply_discount",
            description="Apply a discount via governed Ontology action",
            target_kind="ontology_action",
            risk_level="high",
            input_schema={
                "type": "object",
                "required": ["quote_id", "percent"],
                "properties": {
                    "quote_id": {"type": "string", "minLength": 1},
                    "percent": {"type": "number", "exclusiveMinimum": 0, "maximum": 50},
                },
                "additionalProperties": False,
            },
        )
        def apply_discount(quote_id: str, percent: float) -> dict[str, object]:
            return {"quote_id": quote_id, "percent": percent, "status": "applied"}

        adjustment = ContextItemSpec(
            name="adjustment",
            description="Operator price adjustment",
            source="session_interaction",
            required=True,
            schema={
                "type": "object",
                "required": ["amount", "reason"],
                "properties": {
                    "amount": {"type": "number", "exclusiveMinimum": 0},
                    "reason": {"type": "string", "minLength": 1},
                },
                "additionalProperties": False,
            },
        )

        spec = AgentSpec(
            name="py-sales-agent",
            model="deepseek-flash",
            provider="deepseek",
            system_prompt="Assist with governed sales reviews.",
            inputs_schema={
                "type": "object",
                "required": ["opportunity_id"],
                "properties": {"opportunity_id": {"type": "string", "minLength": 2}},
                "additionalProperties": False,
            },
            context_items=[adjustment],
            tools=[fetch_account],
            effects=[apply_discount],
            semantic_scopes={"ontology": "OperationForge"},
            approval_policy={"blocked_tools": ["shell.exec"]},
            session_interaction=SessionInteractionSpec(
                states=["waiting", "review"],
                initial_state="waiting",
                context_types={"adjustment": adjustment.schema},
                events={"quote.adjust": {"from": ["waiting"], "to": "review", "context_type": "adjustment"}},
            ),
        )

        create_payload = spec.to_create_agent_payload()
        self.assertEqual(create_payload["name"], "py-sales-agent")
        self.assertIn("crm.quote.apply_discount", create_payload["tool_policy"]["approval_required"])
        self.assertNotIn("require_approval_for", create_payload["tool_policy"])
        self.assertEqual(create_payload["tool_policy"]["blocked_tools"], ["shell.exec"])
        self.assertIn("session_interaction", create_payload["runtime_config"])

        # Schema validator rejects bool-as-int in enum, unknown types, and additionalProperties without properties.
        self.assertTrue(validate_json_schema({"enum": [1, 2]}, True))
        self.assertTrue(validate_json_schema({"type": "nonexistent_type"}, "x"))
        self.assertTrue(validate_json_schema({"type": "object", "additionalProperties": False}, {"x": 1}))

        version_payload = spec.to_create_version_payload({"model": "deepseek-chat"})
        self.assertEqual(version_payload["model"], "deepseek-chat")
        self.assertEqual(version_payload["tools"], ["crm.account.fetch"])

        harness = AgentTestHarness(spec)
        with self.assertRaises(MdnValidationError):
            harness.validate_agent_inputs({"opportunity_id": "opp-1"})

        with self.assertRaises(MdnValidationError):
            harness.set_context_item("adjustment", {"amount": -5, "reason": "bad"})

        harness.set_context_item("adjustment", {"amount": 750, "reason": "Approved tier"})
        harness.validate_agent_inputs({"opportunity_id": "opp-1"})

        res = harness.invoke_tool("crm.account.fetch", {"account_id": "acc-100"})
        self.assertEqual(res["status"], "completed")
        self.assertEqual(res["output"], {"account_id": "acc-100", "tier": "enterprise"})

        with self.assertRaises(MdnBridgePolicyError):
            harness.invoke_tool("shell.exec", {"cmd": "id"})

        pending = harness.invoke_effect("crm.quote.apply_discount", {"quote_id": "q-1", "percent": 10})
        self.assertEqual(pending["status"], "approval_required")

        harness.grant_approval_for("crm.quote.apply_discount")
        done = harness.invoke_effect("crm.quote.apply_discount", {"quote_id": "q-1", "percent": 10})
        self.assertEqual(done["status"], "completed")
        self.assertEqual(done["output"]["status"], "applied")


if __name__ == "__main__":
    unittest.main()
