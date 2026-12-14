# `mdn-agent-sdk` — Python Pro-Code Agent SDK

Typed Python 3.10+ Pro-Code SDK for **MDN Agents** using only the Python standard library (`urllib`, `http.client`, `json`, `dataclasses`, `unittest`) with zero required external dependencies.

## Capabilities & Route Availability

> **Status & Truthfulness (`customer_grade: false`)**: Local SDK tests run against loopback mocks (`LocalMockMdnServer` / `AgentTestHarness`), not a customer-grade production cluster. See [docs/palantir-agent-stack-alignment.md](../../docs/palantir-agent-stack-alignment.md) for the exact `origin/main` vs. branch-gated route matrix and production cutover gates.

- **Authoring Primitives**: `@tool`, `@effect`, `ContextItemSpec`, `SessionInteractionSpec`, `AgentSpec` with built-in JSON Schema validation and MDN `CreateAgent` / `CreateAgentVersion` serialization (emitting server-enforced `approval_required` / `blocked_tools` policy keys).
- **Control Plane Client (`MdnAgentClient`)**:
  - Agent Registry & Versioning (`origin/main`): `register_agent`, `publish_version`, `list_versions`, `get_version`, `request_release`
  - Governed Sessions (`origin/main`, plus branch-gated extensions): `create_session`, `list_sessions` (filters `origin`/`agent_version_id`/`origin_ref`/`limit` require PR #130), `send_event`, `stream_session` SSE with `after_seq`/`Last-Event-ID` reconnect, `submit_interaction`, `replay_at_seq`, `list_context_packets`, `list_tool_calls`, `list_audit_logs`, `list_runtime_turns` (requires PR #137 `feat/agent-stack-core-gaps`)
  - Human-in-the-Loop Approvals (`origin/main`): `list_approvals`, `decide_approval`
  - Scoped Runtime Bridge (`origin/main`): `MdnRuntimeBridgeClient` requiring `mf_rtb_` tokens (`initialize`, `list_tools`, `read_context`, `invoke_delegated_tool`, `request_subgrant`, `publish_events`; automatic redirects are blocked fail-closed)
  - AIP Evals (`origin/main` + PR #140 `feat/aip-eval-platform`): `create_dataset`, `add_case`, `capture_case_from_workflow_run`, `run_eval` (`trials_per_case` and optional `agent_id` require PR #140), `compare_candidates`, `evaluate_gate`, `get_run_drift`, `create_judge_profile` (optional `endpoint` requires PR #140); branch-gated PR #140 routes: `generate_cases`, `get_eval_run`, `get_run_traces`, `export_run` (JSON/CSV), `get_metrics_history`
  - AIP Evolve & AI FDE Proposals (`origin/main` + PR #141 `feat/aip-evolve-fleet`): `list_evolve_jobs`, `get_evolve_job`, `list_fde_proposals`, `get_fde_proposal`, `approve_fde_proposal`, `reject_fde_proposal`, `continue_fde_proposal`, `record_fde_proposal_apply_receipt` (`origin/main`); branch-gated PR #141 routes: `preview_evolve_brief`, `create_evolve_run`, `list_evolve_runs`, `get_evolve_run`, `execute_evolve_run`, `get_agent_graph`, `resume_evolve_run`, `cancel_evolve_run`
- **Third-Party SDK Adapters (Fail-Closed, Zero Bypass)**:
  - `ClaudeAgentSdkAdapter`
  - `OpenAiAgentsSdkAdapter`
  - `GoogleAdkAdapter`
- **Local Testing (`customer_grade: false`)**: `LocalMockMdnServer` & `AgentTestHarness`.

## Running Tests

```bash
cd sdk/python
PYTHONPATH=src python3 -m unittest discover -s tests -v
```
