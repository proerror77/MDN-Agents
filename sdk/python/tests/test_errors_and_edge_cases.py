from __future__ import annotations

import unittest

from mdn_agent_sdk import (
    AgentTestHarness,
    LocalMockMdnServer,
    MdnAgentClient,
    MdnAgentError,
    MdnBridgePolicyError,
    MdnValidationError,
)


class ErrorsAndEdgeCasesTestCase(unittest.TestCase):
    def test_error_paths_denied_bridge_drift_cancel_and_stale_base(self) -> None:
        with LocalMockMdnServer(denied_bridge_tools={"forge_tool_shell_exec"}) as server:
            client = AgentTestHarness.client_for_server(server)

            with self.assertRaises(MdnValidationError):
                MdnAgentClient(base_url="not-a-valid-url")

            with self.assertRaises(MdnAgentError) as not_found_ctx:
                client.get_session("00000000-0000-4000-8000-000000000999")
            self.assertEqual(not_found_ctx.exception.status, 404)
            self.assertFalse(not_found_ctx.exception.retryable)

            denied = client.invoke_delegated_tool("forge_tool_shell_exec", {"cmd": "ls"})
            self.assertTrue(denied["isError"])
            self.assertEqual(denied["status"], "denied")

            bad_bridge = client.for_runtime_bridge("mf_rtb_wrong_secret")
            with self.assertRaises(MdnBridgePolicyError) as unauth_ctx:
                bad_bridge.list_tools()
            self.assertEqual(unauth_ctx.exception.status, 401)

            agent = client.register_agent({"name": "drift-agent", "model": "deepseek-flash"})
            ds = client.create_dataset(name="drift-ds")
            run = client.run_eval(ds["id"], {"agent_id": agent["id"]})
            drift = client.get_run_drift(run["id"])
            self.assertEqual(drift["status"], "stable")

            evolve_run = client.create_evolve_run(
                {
                    "target": {
                        "mcp_server_id": "55555555-5555-4555-8555-555555555555",
                        "workflow_id": "66666666-6666-4666-8666-666666666666",
                        "base_revision": "1",
                    },
                    "goal": {"kind": "reduce_cost", "text": "Cut spend"},
                    "validation": {"kind": "representative_cases", "count": 5},
                    "limits": {
                        "allowed_models": [{"provider": "deepseek", "name": "deepseek-flash"}],
                        "max_iterations": 2,
                        "max_cases": 5,
                        "max_spend_usd": 2.0,
                    },
                }
            )
            cancelled = client.cancel_evolve_run(evolve_run["id"], reason="Superseded")
            self.assertEqual(cancelled["status"], "cancelled")

            prop1 = server.seed_fde_proposal(created_by="alice")
            rejected = client.reject_fde_proposal(prop1["id"], reason="Needs holdout validation")
            self.assertEqual(rejected["status"], "rejected")

            prop2 = server.seed_fde_proposal(created_by="alice", status="approved")
            stale = client.record_fde_proposal_apply_receipt(
                prop2["id"],
                {
                    "outcome": "execution_failed",
                    "failure_reason": "stale_base",
                    "base_revision": "1",
                },
            )
            self.assertEqual(stale["status"], "execution_failed")


if __name__ == "__main__":
    unittest.main()
