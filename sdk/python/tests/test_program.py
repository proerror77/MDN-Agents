from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest

from mdn_agent_sdk import ClaudeAgentSdkAdapter, LocalMockMdnServer, MdnRuntimeBridgeClient


class ProgramTests(unittest.TestCase):
    def setUp(self):
        self.server = LocalMockMdnServer()
        self.server.__enter__()
        self.addCleanup(self.server.__exit__, None, None, None)

    def program(self, handler, code=0, *, timeout=8, **inputs):
        source = (
            "import os\nfrom mdn_agent_sdk import run_governed_program, ClaudeAgentSdkAdapter\n"
            "def handler(ctx):\n"
            "    assert ctx.step['session_id'] and ctx.step['workflow_step_run_id']\n"
            + textwrap.indent(textwrap.dedent(handler), "    ")
            + "\nrun_governed_program(handler)"
        )
        result = subprocess.run(
            [sys.executable, "-c", source],
            env={
                "PYTHONDONTWRITEBYTECODE": "1",
                "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
                "MDN_AGENTS_BRIDGE_TOKEN": self.server.bridge_token,
                "MDN_AGENTS_BRIDGE_URL": self.server.base_url + "/api/runtime-bridge",
                **inputs,
            },
            timeout=timeout, text=True, capture_output=True,
        )
        self.assertFalse("mf_rtb_" in result.stdout + result.stderr, "bridge token printed")
        self.assertEqual(result.returncode, code, result.stderr)
        return [json.loads(line) for line in result.stdout.splitlines()], result.stderr

    def test_large_file_and_resume(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "task"
            path.write_text("x" * 200_000 + "done", encoding="utf8")
            events, _ = self.program("""
                assert len(ctx.task) == 200004 and ctx.task.endswith("done")
                assert ctx.resume is None
                ctx.set_external_run_ref("report-17")
                response = ctx.bridge.read_context()
                assert ctx.step["context_packet_id"] == response["structuredContent"]["context_packet_id"]
                return response["status"]
            """, MDN_AGENTS_AGENT_TASK_FILE=str(path))
            self.assertEqual(events, [
                {"type": "turn.started"},
                {"type": "session.started", "session_id": "report-17"},
                {"type": "turn.completed", "final_message": "completed"},
            ])
            delta = Path(directory) / "delta"
            delta.write_text('[{"kind":"approval_decision","decision":"rejected"}]', encoding="utf8")
            events, _ = self.program("""
                r = ctx.resume
                return " ".join([ctx.task, r.external_run_ref, r.cursor, r.delta_events[0]["decision"]])
            """, MDN_AGENTS_AGENT_TASK="review", MDN_AGENTS_RESUME_EXTERNAL_REF="report-17",
                MDN_AGENTS_RESUME_CURSOR="event:2", MDN_AGENTS_RESUME_DELTA_EVENTS_FILE=str(delta))
            self.assertEqual(events[-1]["final_message"], "review report-17 event:2 rejected")

    def test_approval_stops_adapter_without_control_plane_client(self):
        adapter = ClaudeAgentSdkAdapter(
            session_id="test", tool_map={},
            bridge=MdnRuntimeBridgeClient(base_url=self.server.base_url, bridge_token=self.server.bridge_token),
        )
        adapter.read_governed_context()
        with self.assertRaisesRegex(Exception, "control-plane client"):
            adapter.submit_context_item("review", {}, expected_revision=0)
        events, _ = self.program("""
            adapter = ClaudeAgentSdkAdapter(
                bridge=ctx.bridge, session_id=ctx.step["session_id"],
                tool_map={"write":"forge_tool_file_write"},
            )
            adapter.execute_tool_use_block({"id":"write","name":"write","input":{}})
            raise AssertionError("continued past approval")
        """, MDN_AGENTS_AGENT_TASK="write")
        self.assertEqual(events, [{"type": "turn.started"}])

    def test_open_thread_does_not_delay_completion_failure_or_explicit_exit(self):
        for statement, code, error in (
            ('return "done"', 0, ""),
            ('raise ValueError("failed")', 1, "failed"),
            ("sys.exit(17)", 17, ""),
            ("sys.exit()", 0, ""),
            ('sys.exit(os.environ["MDN_AGENTS_BRIDGE_TOKEN"])', 1, "[REDACTED]"),
        ):
            with self.subTest(statement=statement):
                events, stderr = self.program(f"""
                    import sys
                    from threading import Event, Thread
                    Thread(target=Event().wait, daemon=False).start()
                    {statement}
                """, code, timeout=3, MDN_AGENTS_AGENT_TASK="finish")
                expected = [{"type": "turn.started"}]
                if statement.startswith("return"):
                    expected.append({"type": "turn.completed", "final_message": "done"})
                self.assertEqual(events, expected)
                self.assertEqual(stderr.strip(), error)

    def test_approval_in_a_thread_stops_the_handler(self):
        events, _ = self.program("""
            from threading import Thread
            ctx.set_external_run_ref("pending")
            thread = Thread(target=ctx.bridge.invoke_delegated_tool, args=("forge_tool_file_write",))
            thread.start()
            thread.join()
            return "continued past approval"
        """, timeout=3, MDN_AGENTS_AGENT_TASK="write")
        self.assertEqual(events, [
            {"type": "turn.started"},
            {"type": "session.started", "session_id": "pending"},
        ])

    def test_approval_in_a_pool_does_not_wait_for_other_workers(self):
        events, _ = self.program("""
            from concurrent.futures import ThreadPoolExecutor
            from threading import Event
            pool = ThreadPoolExecutor(max_workers=2)
            pool.submit(Event().wait)
            pool.submit(ctx.bridge.invoke_delegated_tool, "forge_tool_file_write").result()
            return "continued past approval"
        """, timeout=3, MDN_AGENTS_AGENT_TASK="write")
        self.assertEqual(events, [{"type": "turn.started"}])

    def test_handler_can_catch_a_replayed_approval_and_read_the_decision(self):
        handler = """
            try:
                ctx.bridge.invoke_delegated_tool("forge_tool_file_write", {}, idempotency_key="write-once")
            except RuntimeError as error:
                assert "resume events" in str(error)
                return ctx.resume.delta_events[0]["decision"]
            raise AssertionError("expected approval")
        """
        self.program(handler, MDN_AGENTS_AGENT_TASK="write")
        events, _ = self.program(
            handler, MDN_AGENTS_AGENT_TASK="write",
            MDN_AGENTS_RESUME_DELTA_EVENTS='[{"kind":"approval_decision","decision":"rejected"}]',
        )
        self.assertEqual(events[-1].get("final_message"), "rejected")

    def test_subgrant_tokens_are_masked_in_the_reference_answer_and_error(self):
        grant = """
            import json
            child = ctx.bridge.request_subgrant({"objective": "read"})
            ctx.set_external_run_ref(child["bridge_token"]["token"])
            text = json.dumps(child) + " mf_rtb_test-id.f00d"
        """
        events, _ = self.program(grant + "    return text", MDN_AGENTS_AGENT_TASK="read")
        self.assertEqual(events[1]["session_id"], "[REDACTED]")
        self.assertRegex(events[2]["final_message"], r'"token": "\[REDACTED\]".* \[REDACTED\]$')
        _, error = self.program(grant + "    raise ValueError(text)", 1, MDN_AGENTS_AGENT_TASK="read")
        self.assertRegex(error.strip(), r'"token": "\[REDACTED\]".* \[REDACTED\]$')

    def test_missing_variables_files_and_token_redaction(self):
        _, error = self.program("return ctx.task", 1, MDN_AGENTS_BRIDGE_TOKEN="")
        self.assertIn("MDN_AGENTS_BRIDGE_TOKEN", error)
        _, error = self.program("return ctx.task", 1)
        self.assertIn("MDN_AGENTS_AGENT_TASK", error)
        _, error = self.program("return ctx.task", 1, MDN_AGENTS_AGENT_TASK_FILE="/missing-sdk-task")
        self.assertIn("MDN_AGENTS_AGENT_TASK_FILE", error)
        self.program('raise ValueError(os.environ["MDN_AGENTS_BRIDGE_TOKEN"])', 1, MDN_AGENTS_AGENT_TASK="check")
        events, _ = self.program('return os.environ["MDN_AGENTS_BRIDGE_TOKEN"]', MDN_AGENTS_AGENT_TASK="check")
        self.assertEqual(events[-1]["final_message"], "[REDACTED]")
