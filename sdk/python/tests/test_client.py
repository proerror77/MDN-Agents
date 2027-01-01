from __future__ import annotations

import unittest

from mdn_agent_sdk import (
    AgentSpec,
    LocalMockMdnServer,
    MdnAgentClient,
    MdnAgentError,
    MdnBridgePolicyError,
    MdnValidationError,
    SessionInteractionSpec,
)


class ClientEndToEndTestCase(unittest.TestCase):
    def test_fresh_request_ids_run_different_and_identical_bridge_calls(self) -> None:
        with LocalMockMdnServer(approval_required_bridge_tools=set()) as server:
            client = MdnAgentClient(base_url=server.base_url, bridge_token=server.bridge_token)
            read, write = "forge_tool_file_read", "forge_tool_file_write"
            calls = [
                client.invoke_delegated_tool(read, {"path": "a"}),
                client.invoke_delegated_tool(write, {"path": "a", "content": "x"}),
                client.invoke_delegated_tool(read, {"path": "a"}),
                client.invoke_delegated_tool(read, {"path": "a"}),
            ]
            self.assertEqual([c["tool"] for c in calls], [read, write, read, read])
            self.assertTrue(all(c["tool_call_id"] and not c["idempotent_replay"] for c in calls))
            self.assertEqual(len({c["tool_call_id"] for c in calls}), len(calls))
            ids = [req["body"]["id"] for req in server.requests]
            self.assertTrue(all(isinstance(i, str) for i in ids))
            self.assertEqual(len(set(ids)), len(calls))

    def test_rpc_id_is_scoped_to_token_tool_and_canonical_arguments(self) -> None:
        with LocalMockMdnServer() as server:
            client = MdnAgentClient(base_url=server.base_url, bridge_token=server.bridge_token)
            call = client.invoke_delegated_tool
            read, write = "forge_tool_file_read", "forge_tool_file_write"
            args = {"path": "a", "options": {"z": 1, "a": "é"}}
            first = call(read, args, rpc_id=0)
            replay = call(read, {"options": {"a": "é", "z": 1}, "path": "a"}, rpc_id=0)
            self.assertTrue(replay["idempotent_replay"])
            self.assertEqual(replay["tool_call_id"], first["tool_call_id"])
            other = call(read, {"path": "b"}, rpc_id=0)
            self.assertNotEqual(other["tool_call_id"], first["tool_call_id"])
            string_id = call(read, args, rpc_id="0")
            self.assertNotEqual(string_id["tool_call_id"], first["tool_call_id"])
            child = client.request_subgrant({"objective": "Read"})["bridge_token"]
            child_read = call(read, args, rpc_id=0, bridge_token=child["token"])
            self.assertNotEqual(child_read["tool_call_id"], first["tool_call_id"])
            self.assertIn(child["id"], child_read["idempotency_key"])
            self.assertIn(child["attempt_id"], child_read["idempotency_key"])
            self.assertNotIn("mf_rtb_", child_read["idempotency_key"])
            self.assertTrue(child_read["idempotency_key"].endswith(
                "fd0265dccd437db82e50d2b758482173c05adc6323c6bb2cfc755024a44ba3d0"
            ))
            pending = call(write, args, rpc_id=0)
            self.assertEqual(pending["status"], "approval_required")
            retry = call(write, args, rpc_id=0)
            self.assertTrue(retry["idempotent_replay"])
            self.assertEqual(retry["approval_id"], pending["approval_id"])
            self.assertEqual(len(server.approvals), 1)
            explicit = call(read, {"idempotency_key": "my-key"})
            self.assertEqual(explicit["idempotency_key"], "my-key")

    def test_full_control_plane_sse_bridge_evals_and_evolve(self) -> None:
        with LocalMockMdnServer(sse_drop_after_first_event_count=1) as server:
            requester = MdnAgentClient(
                base_url=server.base_url,
                bridge_token=server.bridge_token,
                tenant_id="11111111-1111-4111-8111-111111111111",
                subject="alice-requester",
                roles=["admin"],
            )
            reviewer = MdnAgentClient(
                base_url=server.base_url,
                tenant_id="11111111-1111-4111-8111-111111111111",
                subject="bob-approver",
                roles=["approver", "admin"],
            )

            # 1. Agent Registry & Versioning
            spec = AgentSpec(
                name="py-consultation-agent",
                provider="deepseek",
                model="deepseek-flash",
                system_prompt="Governed consultation assistant.",
                tools=["semantic_object.fetch"],
                session_interaction=SessionInteractionSpec(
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
            )

            agent = requester.register_agent(spec)
            self.assertEqual(agent["name"], "py-consultation-agent")

            v2 = requester.publish_version(
                agent["id"], spec.to_create_version_payload({"model": "deepseek-chat"})
            )
            self.assertEqual(v2["version"], 2)
            self.assertEqual(len(requester.list_versions(agent["id"])), 2)
            self.assertEqual(requester.get_version(agent["id"], 1)["version"], 1)

            # 2. Governed Sessions + origin / agent_version_id / limit filtering
            session = requester.create_session(
                agent_id=agent["id"], title="Deal Review", message="Initial intake"
            )
            listed = requester.list_sessions(
                origin="api", agent_version_id=v2["id"], limit=5
            )
            self.assertEqual(len(listed), 1)
            self.assertEqual(listed[0]["id"], session["id"])

            # The creator is the subject of the request. The filter finds the sessions of one person.
            self.assertEqual(session["created_by"], "alice-requester")
            own = requester.list_sessions(created_by="alice-requester")
            self.assertEqual([row["id"] for row in own], [session["id"]])
            self.assertEqual(requester.list_sessions(created_by="bob-approver"), [])

            ev2 = requester.send_event(
                session["id"], event_type="user.message", payload={"message": "Check margin"}
            )
            self.assertEqual(ev2["seq"], 2)

            ev3 = requester.submit_interaction(
                session["id"],
                event_name="quote.adjust",
                expected_revision=0,
                input_data={"amount": 900, "reason": "Quantity tier"},
            )
            self.assertEqual(ev3["seq"], 3)

            # Optimistic concurrency conflict -> HTTP 409
            with self.assertRaises(MdnAgentError) as ctx:
                requester.submit_interaction(
                    session["id"],
                    event_name="quote.adjust",
                    expected_revision=0,
                    input_data={"amount": 800, "reason": "Stale"},
                )
            self.assertEqual(ctx.exception.status, 409)

            # Point-in-time replay at_seq
            snap_before = requester.replay_at_seq(session["id"], 2)
            self.assertEqual(snap_before["revision"], 0)
            self.assertEqual(snap_before["state"], "waiting")

            snap_after = requester.replay_at_seq(session["id"], 3)
            self.assertEqual(snap_after["revision"], 1)
            self.assertEqual(snap_after["state"], "review")

            # 3. SSE streaming with mid-stream drop + automatic Last-Event-ID / after_seq reconnect
            seqs = [
                ev["seq"]
                for ev in requester.stream_session(
                    session["id"],
                    after_seq=0,
                    reconnect=True,
                    reconnect_delay_sec=0.01,
                    stop_when=lambda ev: ev["seq"] == 3,
                )
            ]
            self.assertEqual(seqs, [1, 2, 3])
            stream_reqs = [
                r
                for r in server.requests
                if r["method"] == "GET" and r["path"] == f"/api/sessions/{session['id']}/stream"
            ]
            self.assertEqual(len(stream_reqs), 2)
            self.assertEqual(stream_reqs[1]["query"]["after_seq"], "1")
            self.assertEqual(stream_reqs[1]["headers"]["last-event-id"], "1")

            self.assertEqual(len(requester.list_context_packets(session["id"])), 1)
            self.assertGreaterEqual(len(requester.list_audit_logs(session["id"])), 1)

            # 4. Runtime Bridge & Approvals
            init_res = requester.initialize_bridge()
            self.assertEqual(init_res["serverInfo"]["name"], "mdn-agents-runtime-bridge")

            read_res = requester.invoke_delegated_tool(
                "forge_semantic_fetch",
                {"object_id": "opp-7"},
                idempotency_key="py-idem-1",
            )
            self.assertEqual(read_res["status"], "completed")
            self.assertFalse(read_res["idempotent_replay"])

            replay_res = requester.invoke_delegated_tool(
                "forge_semantic_fetch",
                {"object_id": "opp-7"},
                idempotency_key="py-idem-1",
            )
            self.assertTrue(replay_res["idempotent_replay"])
            self.assertEqual(len(requester.list_tool_calls(session["id"])), 1)

            write_res = requester.invoke_delegated_tool(
                "forge_tool_file_write",
                {"path": "out.md", "content": "draft"},
                idempotency_key="py-idem-write",
            )
            self.assertEqual(write_res["status"], "approval_required")
            self.assertEqual(write_res["action_directive"], "suspend_and_await_resume")
            approval_id = write_res["approval_id"]
            self.assertIsNotNone(approval_id)

            approved = reviewer.decide_approval(approval_id, "approve")
            self.assertEqual(approved["status"], "approved")

            subgrant = requester.request_subgrant({"objective": "Read-only lookup", "max_tool_calls": 2})
            self.assertEqual(subgrant["status"], "issued")
            self.assertTrue(subgrant["bridge_token"]["token"].startswith("mf_rtb_"))

            with self.assertRaises(MdnBridgePolicyError):
                reviewer.for_runtime_bridge("invalid-prefix")

            # 5. AIP Evals
            ds = requester.create_dataset(name="py-eval-suite", description="Foundry trials")
            case = requester.add_case(
                ds["id"],
                input_data={"prompt": "Escalate deal"},
                expected={"status": "ok"},
                grading_policy={"kind": "ontology_edits"},
            )
            self.assertEqual(case["dataset_id"], ds["id"])

            gen = requester.generate_cases(
                ds["id"],
                {
                    "source_kind": "recent_sessions",
                    "session_ids": [session["id"]],
                    "rubric": "Verify escalation cites policy thresholds without leaking PII.",
                    "persist": True,
                },
            )
            self.assertTrue(gen["persisted"])
            self.assertEqual(len(gen["created_cases"]), 1)

            with self.assertRaises(MdnValidationError):
                requester.generate_cases(
                    ds["id"],
                    {"source_kind": "recent_sessions", "rubric": {"not": "a-string"}},
                )

            with self.assertRaises(MdnValidationError):
                requester.run_eval(ds["id"], {"agent_id": agent["id"], "trials_per_case": 99})

            run = requester.run_eval(
                ds["id"],
                {
                    "agent_id": agent["id"],
                    "agent_version_id": v2["id"],
                    "execution_mode": "foundry_trial",
                    "target_kind": "foundry_workflow_revision",
                    "trials_per_case": 3,
                    "max_cost_usd": 2.0,
                },
            )
            self.assertEqual(run["status"], "completed")
            self.assertEqual(run["trials_per_case"], 3)

            traces = requester.get_run_traces(run["id"])
            self.assertEqual(traces["eval_run_id"], run["id"])

            exported_json = requester.export_run(run["id"], export_format="json")
            self.assertIn("exported_at", exported_json)
            exported_csv = requester.export_run(run["id"], export_format="csv")
            self.assertTrue(str(exported_csv).startswith("eval_run_id,status,score\n"))

            hist = requester.get_metrics_history(ds["id"], limit=10)
            self.assertEqual(hist["total_runs"], 1)

            matrix = requester.compare_candidates(
                ds["id"],
                {
                    "min_score": 0.85,
                    "candidates": [
                        {"agent_id": agent["id"], "label": "baseline"},
                        {"agent_id": agent["id"], "agent_version_id": v2["id"], "label": "candidate"},
                    ],
                },
            )
            self.assertEqual(len(matrix["entries"]), 2)

            gate = requester.evaluate_gate(run["id"], min_score=0.9)
            self.assertEqual(gate["status"], "passed")

            # 6. AIP Evolve Fleet, Jobs & Four-Eyes FDE Proposal
            evolve_req = {
                "title": "Reduce consultation latency",
                "target": {
                    "mcp_server_id": "55555555-5555-4555-8555-555555555555",
                    "workflow_id": "66666666-6666-4666-8666-666666666666",
                    "base_revision": "2",
                },
                "goal": {"kind": "reduce_latency", "text": "Cut p95 latency"},
                "validation": {"kind": "suite", "dataset_id": ds["id"]},
                "limits": {
                    "allowed_models": [{"provider": "deepseek", "name": "deepseek-flash"}],
                    "allowed_prompt_fields": ["systemPrompt", "goal"],
                    "max_iterations": 5,
                    "max_cases": 10,
                    "max_spend_usd": 5.0,
                },
            }
            preview = requester.preview_evolve_brief(evolve_req)
            self.assertEqual(len(preview["specialists"]), 6)

            evolve_run = requester.create_evolve_run(evolve_req)
            self.assertEqual(evolve_run["limits"]["max_iterations"], 5)
            self.assertEqual(evolve_run["limits"]["max_spend_usd"], 5.0)
            self.assertIsNone(evolve_run["fde_proposal_id"])

            with self.assertRaises(MdnValidationError):
                requester.execute_evolve_run(evolve_run["id"], {"candidate_overrides": {"bad": True}})

            detail = requester.execute_evolve_run(
                evolve_run["id"],
                {
                    "max_iterations_this_call": 1,
                    "candidate_overrides": [
                        {
                            "name": "flash-v1",
                            "model": {"provider": "deepseek", "name": "deepseek-flash"},
                            "system_prompt": "Concise consultation prompt.",
                            "rationale": "Reduce spend while maintaining pass rate.",
                        }
                    ],
                },
            )
            self.assertEqual(detail["run"]["status"], "proposal_ready")
            prop_id = detail["proposal"]["id"]
            self.assertEqual(detail["run"]["fde_proposal_id"], prop_id)
            self.assertIsNotNone(detail["run"]["evidence_summary"])
            self.assertEqual(detail["insights"][0]["category"], "cost_reduction")
            self.assertEqual(detail["insights"][0]["severity"], "info")
            self.assertTrue(detail["insights"][0]["title"])
            self.assertTrue(detail["insights"][0]["detail"])
            self.assertTrue(detail["insights"][0]["node_id"])

            # Path traversal and numeric/bool validation regressions:
            with self.assertRaises(MdnValidationError):
                requester.get_session("..")
            with self.assertRaises(MdnValidationError):
                requester.get_session(".")
            with self.assertRaises(MdnValidationError):
                list(requester.stream_session(".."))
            with self.assertRaises(MdnValidationError):
                requester.decide_approval("..", "approve")
            with self.assertRaises(MdnValidationError):
                requester.get_version(agent["id"], "..")  # type: ignore[arg-type]
            with self.assertRaises(MdnValidationError):
                requester.get_version(agent["id"], True)  # type: ignore[arg-type]
            with self.assertRaises(MdnValidationError):
                list(requester.stream_session(session["id"], after_seq=True))  # type: ignore[arg-type]
            with self.assertRaises(MdnValidationError):
                requester.get_interaction(session["id"], limit=True)  # type: ignore[arg-type]
            with self.assertRaises(MdnValidationError):
                requester.get_metrics_history(ds["id"], limit=True)  # type: ignore[arg-type]
            with self.assertRaises(MdnValidationError):
                requester.run_eval(ds["id"], {"trials_per_case": True})
            with self.assertRaises(MdnValidationError):
                requester.run_eval(ds["id"], {"max_cost_usd": float("nan")})
            with self.assertRaises(MdnValidationError):
                requester.run_eval(ds["id"], {"max_cost_usd": "not-a-number"})

            # Verify HTTP 3xx redirects are blocked fail-closed (no Authorization leakage).
            import http.server
            import threading

            redirect_hits: list[str] = []

            class _RedirectHandler(http.server.BaseHTTPRequestHandler):
                def do_GET(self) -> None:  # noqa: N802
                    redirect_hits.append(self.path)
                    self.send_response(302)
                    self.send_header("Location", "http://127.0.0.1:9/leaked")
                    self.end_headers()

                def log_message(self, format: str, *args: object) -> None:
                    return

            httpd = http.server.HTTPServer(("127.0.0.1", 0), _RedirectHandler)
            port = httpd.server_address[1]
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            try:
                redir_client = MdnAgentClient(
                    base_url=f"http://127.0.0.1:{port}",
                    api_token="secret-bearer-token",
                )
                with self.assertRaises(MdnAgentError) as ctx:
                    redir_client.list_agents()
                self.assertEqual(ctx.exception.status, 302)
                with self.assertRaises(MdnAgentError) as sse_ctx:
                    list(redir_client.stream_session("sess-1", reconnect=True))
                self.assertEqual(sse_ctx.exception.status, 302)
                self.assertFalse(sse_ctx.exception.retryable)
                self.assertEqual(redirect_hits, ["/api/agents", "/api/sessions/sess-1/stream"])
            finally:
                httpd.shutdown()
                httpd.server_close()
            self.assertEqual(detail["artifacts"][0]["artifact_kind"], "workflow_revision")
            self.assertTrue(detail["artifacts"][0]["node_id"])

            graph = requester.get_agent_graph(evolve_run["id"])
            self.assertEqual(len(graph["nodes"]), 7)
            self.assertEqual(graph["proposal_id"], prop_id)
            self.assertEqual(graph["edges"][0]["from_node_id"], f"{evolve_run['id']}:orchestrator")
            self.assertEqual(graph["edges"][0]["to_node_id"], f"{evolve_run['id']}:analysis")
            self.assertEqual(graph["edges"][0]["kind"], "handoff")
            self.assertEqual(graph["edges"][0]["intent"], "analyze_workflow_revisions")
            self.assertEqual(graph["insights"][0]["category"], "latency_profile")
            self.assertEqual(graph["artifacts"][0]["artifact_kind"], "workflow_revision")

            resumed = requester.resume_evolve_run(
                evolve_run["id"],
                instructions="Keep strict escalation rules",
                rebase_base_revision="3",
            )
            self.assertEqual(resumed["run"]["current_iteration"], 2)

            server.seed_evolve_job(objective="minimize_cost")
            self.assertEqual(len(requester.list_evolve_jobs()), 1)

            # Four-eyes: creator cannot self-approve
            with self.assertRaises(MdnAgentError) as self_ctx:
                requester.approve_fde_proposal(prop_id, comment="Self")
            self.assertEqual(self_ctx.exception.status, 403)

            approved_prop = reviewer.approve_fde_proposal(prop_id, comment="Reviewed OK")
            self.assertEqual(approved_prop["status"], "approved")

            applied_prop = requester.record_fde_proposal_apply_receipt(
                prop_id, {"outcome": "applied", "published_revision": "4"}
            )
            self.assertEqual(applied_prop["status"], "applied")


if __name__ == "__main__":
    unittest.main()
