from __future__ import annotations

import json
import unittest

from mdn_agent_sdk import (
    ClaudeAgentSdkAdapter,
    GoogleAdkAdapter,
    GovernedApprovalSuspended,
    LocalMockMdnServer,
    MdnAgentClient,
    MdnBridgePolicyError,
    OpenAiAgentsSdkAdapter,
)


class ThirdPartyAdaptersTestCase(unittest.TestCase):
    def test_claude_openai_and_adk_adapters_fail_closed_and_route_via_bridge(self) -> None:
        with LocalMockMdnServer(approval_required_bridge_tools={"forge_tool_file_write"}) as server:
            client = MdnAgentClient(
                base_url=server.base_url,
                bridge_token=server.bridge_token,
                subject="adapter-runner",
                roles=["admin"],
            )
            agent = client.register_agent({"name": "ext-agent", "model": "claude-sonnet-4-5"})
            session = client.create_session(agent_id=agent["id"], title="External SDK Session")
            bridge = client.for_runtime_bridge(server.bridge_token)
            suspended: list[GovernedApprovalSuspended] = []

            tool_map = {
                "fetch_customer": "forge_semantic_fetch",
                "write_report": "forge_tool_file_write",
            }

            with self.assertRaises(MdnBridgePolicyError):
                ClaudeAgentSdkAdapter(
                    client=client,
                    session_id=session["id"],
                    bridge=bridge,
                    tool_map={"nested": "agent_cli.exec"},
                )

            # 1. Claude Agent SDK Adapter
            claude = ClaudeAgentSdkAdapter(
                client=client,
                session_id=session["id"],
                bridge=bridge,
                tool_map=tool_map,
                external_run_ref="py-ext-1",
                on_approval_required=suspended.append,
            )
            perm = claude.can_use_tool(
                "fetch_customer", {"object_id": "cust-1", "session_id": "spoofed"}
            )
            self.assertEqual(perm["behavior"], "allow")
            self.assertNotIn("session_id", perm["updatedInput"])
            self.assertEqual(claude.can_use_tool("shell.exec", {})["behavior"], "deny")

            blk, outcome = claude.execute_tool_use_block(
                {
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "fetch_customer",
                    "input": {"object_id": "cust-1", "tenant_id": "spoof"},
                }
            )
            self.assertTrue(outcome.ok)
            self.assertNotIn("tenant_id", outcome.output["echoed_args"])
            self.assertFalse(blk["is_error"])

            blk_app, out_app = claude.execute_tool_use_block(
                {
                    "type": "tool_use",
                    "id": "toolu_2",
                    "name": "write_report",
                    "input": {"path": "r.md", "content": "hi"},
                }
            )
            self.assertTrue(out_app.suspended_for_approval)
            self.assertEqual(blk_app["action_directive"], "suspend_and_await_resume")
            claude.on_stream_event({"type": "system", "session_id": "cs-1"})
            claude.submit_context_item("quote.adjust", {"amount": 300, "reason": "Py"}, expected_revision=0)

            # 2. OpenAI Agents SDK Adapter
            openai = OpenAiAgentsSdkAdapter(
                client=client,
                session_id=session["id"],
                bridge=bridge,
                tool_map=tool_map,
                on_approval_required=suspended.append,
            )
            fn_tools = openai.to_function_tools(
                [
                    {"name": "fetch_customer", "description": "Fetch", "parameters": {"type": "object"}},
                    {"name": "write_report", "description": "Write", "parameters": {"type": "object"}},
                ]
            )
            fn_out = fn_tools[0]["invoke"](json.dumps({"object_id": "cust-2", "task_grant_id": "spoof"}))
            self.assertIn("cust-2", fn_out)
            self.assertNotIn("spoof", fn_out)
            write_out = fn_tools[1]["invoke"]({"path": "o.md", "content": "draft"})
            self.assertIn("suspend_and_await_resume", write_out)
            openai.on_agent_start("triage", turn=1)
            openai.on_agent_end("triage", "done")

            # 3. Google ADK Adapter
            adk = GoogleAdkAdapter(
                client=client,
                session_id=session["id"],
                bridge=bridge,
                tool_map=tool_map,
                on_approval_required=suspended.append,
            )
            denied_cb = adk.before_tool_callback("unmapped_tool", {})
            self.assertEqual(denied_cb["status"], "denied")

            mutable_args = {
                "object_id": "cust-3",
                "workflow_run_id": "spoof",
                "args": {"query": "active_deals", "session_id": "nested-spoof"},
            }
            self.assertIsNone(adk.before_tool_callback("fetch_customer", mutable_args))
            self.assertNotIn("workflow_run_id", mutable_args)
            self.assertNotIn("session_id", mutable_args["args"])
            self.assertEqual(mutable_args["args"]["query"], "active_deals")

            adk_resp, adk_out = adk.invoke_adk_tool("write_report", {"path": "a.md", "content": "x"})
            self.assertTrue(adk_out.suspended_for_approval)
            self.assertEqual(adk_resp["action_directive"], "suspend_and_await_resume")
            adk.before_model_callback("adk-agent", invocation_id="inv-1")
            adk.after_agent_callback("adk-agent", "done", invocation_id="inv-1")
            self.assertIn("rendered_context", adk.read_governed_context())

            self.assertEqual(len(suspended), 3)
            events = client.list_events(session["id"])
            event_types = {e["event_type"] for e in events}
            self.assertIn("runtime.turn.started", event_types)
            self.assertIn("runtime.turn.completed", event_types)
            self.assertIn("session.interaction.accepted", event_types)


if __name__ == "__main__":
    unittest.main()
