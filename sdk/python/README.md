# `mdn-agent-sdk` — Python Pro-Code Agent SDK

Typed Python 3.10+ Pro-Code SDK for **MDN Agents** using only the Python standard library (`urllib`, `http.client`, `json`, `dataclasses`, `unittest`) with zero required external dependencies.

## Capabilities

- **Authoring Primitives**: `@tool`, `@effect`, `ContextItemSpec`, `SessionInteractionSpec`, `AgentSpec` with built-in JSON Schema validation and MDN `CreateAgent` / `CreateAgentVersion` serialization.
- **Control Plane Client (`MdnAgentClient`)**:
  - Agent Registry & Versioning (`register_agent`, `publish_version`, `list_versions`, `get_version`, `request_release`)
  - Governed Sessions (`create_session`, `list_sessions` with `origin`/`agent_version_id`/`limit`, `send_event`, `stream_session` SSE with `after_seq`/`Last-Event-ID` reconnect, `submit_interaction`, `replay_at_seq`, `list_context_packets`, `list_tool_calls`, `list_audit_logs`)
  - Human-in-the-Loop Approvals (`list_approvals`, `decide_approval`)
  - Scoped Runtime Bridge (`MdnRuntimeBridgeClient` requiring `mf_rtb_` tokens: `initialize`, `list_tools`, `read_context`, `invoke_delegated_tool`, `request_subgrant`, `publish_events`)
  - AIP Evals (`create_dataset`, `add_case`, `generate_cases`, `run_eval`, `get_eval_run`, `compare_candidates`, `get_run_traces`, `export_run` JSON/CSV, `get_metrics_history`, `evaluate_gate`, `get_run_drift`)
  - AIP Evolve Fleet & Jobs (`preview_evolve_brief`, `create_evolve_run`, `execute_evolve_run`, `get_agent_graph`, `resume_evolve_run`, `cancel_evolve_run`, `list_evolve_jobs`, `approve_fde_proposal`, `reject_fde_proposal`, `record_fde_proposal_apply_receipt`)
- **Third-Party SDK Adapters (Fail-Closed, Zero Bypass)**:
  - `ClaudeAgentSdkAdapter`
  - `OpenAiAgentsSdkAdapter`
  - `GoogleAdkAdapter`
- **Local Testing**: `LocalMockMdnServer` & `AgentTestHarness`.

## Running Tests

```bash
cd sdk/python
PYTHONPATH=src python3 -m unittest discover -s tests -v
```
