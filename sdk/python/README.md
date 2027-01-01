# `mdn-agent-sdk` — Python Pro-Code Agent SDK

Typed Python 3.10+ Pro-Code SDK for **MDN Agents** using only the Python standard library (`urllib`, `http.client`, `json`, `dataclasses`, `unittest`) with zero required external dependencies.

## Capabilities & Route Availability

> **Status & Truthfulness (`customer_grade: false`)**: SDK unit tests use loopback mocks (`LocalMockMdnServer` / `AgentTestHarness`), not a customer-grade production cluster. See [docs/palantir-agent-stack-alignment.md](../../docs/palantir-agent-stack-alignment.md) for the exact `origin/main` vs. branch-gated route matrix and production cutover gates.

- **Agent definitions**: `AgentSpec` declares tool names, bound MCP servers, tool rules and the typed interaction contract (`SessionInteractionSpec`). It serializes them for `CreateAgent` and `CreateAgentVersion`.
- **Control Plane Client (`MdnAgentClient`)**:
  - Agent Registry & Versioning (`origin/main`): `register_agent`, `publish_version`, `list_versions`, `get_version`, `request_release`
  - Governed Sessions (`origin/main`, plus branch-gated extensions): `create_session`, `list_sessions` (filters `origin`/`agent_version_id`/`origin_ref`/`limit` require PR #130), `send_event`, `stream_session` SSE with `after_seq`/`Last-Event-ID` reconnect, `submit_interaction`, `replay_at_seq`, `list_context_packets`, `list_tool_calls`, `list_audit_logs`, `list_runtime_turns` (requires PR #137 `feat/agent-stack-core-gaps`)
  - Human-in-the-Loop Approvals (`origin/main`): `list_approvals`, `decide_approval`
  - Scoped Runtime Bridge (`origin/main`): `MdnRuntimeBridgeClient` requiring `mf_rtb_` tokens (`initialize`, `list_tools`, `read_context`, `invoke_delegated_tool`, `request_subgrant`, `publish_events`; automatic redirects are blocked fail-closed)
  - AIP Evals (`origin/main` + PR #140 `feat/aip-eval-platform`): `create_dataset`, `add_case`, `capture_workflow_run_case`, `run_eval` (`trials_per_case` and optional `agent_id` require PR #140), `compare_candidates`, `evaluate_gate`, `get_run_drift`, `create_judge_profile` (optional `endpoint` requires PR #140); branch-gated PR #140 routes: `generate_cases`, `get_eval_run`, `get_run_traces`, `export_run` (JSON/CSV), `get_metrics_history`
  - AIP Evolve & AI FDE Proposals (`origin/main` + PR #141 `feat/aip-evolve-fleet`): `list_evolve_jobs`, `get_evolve_job`, `list_fde_proposals`, `get_fde_proposal`, `approve_fde_proposal`, `reject_fde_proposal`, `continue_fde_proposal`, `record_fde_proposal_apply_receipt` (`origin/main`); branch-gated PR #141 routes: `preview_evolve_brief`, `create_evolve_run`, `list_evolve_runs`, `get_evolve_run`, `execute_evolve_run`, `get_agent_graph`, `resume_evolve_run`, `cancel_evolve_run`
- **Third-Party SDK Adapters**:
  - `ClaudeAgentSdkAdapter`
  - `OpenAiAgentsSdkAdapter`
  - `GoogleAdkAdapter`
- **Local Testing (`customer_grade: false`)**: `LocalMockMdnServer` & `AgentTestHarness`.

## Define an agent

```python
from mdn_agent_sdk import AgentSpec

agent = AgentSpec(
    name="sales-deal-desk",
    provider="deepseek",
    model="deepseek-flash",
    system_prompt="Review a quote before you propose a discount.",
    tools=["mcp.call"],
    mcp_server_ids=[foundry_server_id],
    approval_policy={"approval_required": ["apply_ontology_action"]},
)
client.register_agent(agent)
```

Agent definitions contain configuration only. `AgentSpec` refuses local handlers, `inputs_schema`,
`context_items`, `context_variables` and `effects`.

| You need | Use |
| --- | --- |
| Custom logic | A Foundry Function that the agent calls through `mcp.call` |
| A side effect | A Foundry Action that the agent calls through `mcp.call`. Add an `approval_required` rule if a person must approve it. |
| Typed input from a user or an application | An event in `session_interaction` ([contract](../../docs/agent-session-interactions.md)) |
| Business data | A Foundry query through `mcp.call` |

A tool rule names a built-in tool or an MCP tool. The server refuses a definition with a tool or a
key that it does not use.

## Run a local program in a delegated workflow

Install this SDK in the Python 3.10+ environment at `/opt/mdn`.
Save this executable on the worker as `/opt/mdn/bin/packet.py`.

```python
#!/opt/mdn/bin/python3
import json
from mdn_agent_sdk import run_governed_program

def read_packet(ctx):
    if ctx.resume:
        return json.dumps(ctx.resume.delta_events)
    ctx.set_external_run_ref(ctx.step["workflow_step_run_id"])
    packet = ctx.bridge.read_context()
    return packet["structuredContent"]["context_packet_id"]

run_governed_program(read_packet)
```

Set the operator list on the API and each worker.

```sh
export MDN_AGENTS_SDK_PROGRAMS=/opt/mdn/bin/packet.py
```

Use a colon between absolute paths. An empty list disables all programs.
List the program itself. **Never list a shell or an interpreter.** Profile authors
can choose arguments. Only list trusted programs that handle those arguments safely.
Keep the files and their parent directories under operator control. To supply a key
or setting, list a dedicated launcher that loads it and starts the fixed program.

Create the profile with `POST /api/agent-runtime-profiles`.

```json
{
  "name": "packet-reader",
  "runtime_type": "sdk_program",
  "command": "/opt/mdn/bin/packet.py",
  "env": {},
  "status": "enabled"
}
```

Bind its ID as `runtime_profile_id` on the agent version. The session uses the
environment binding first, then the handoff binding, then the agent version.
Use that agent’s ID in `POST /api/workflow-definitions`.

```json
{
  "name": "Read a packet",
  "entrypoint": "read-packet",
  "default_agent_id": "<agent-id>",
  "execution_strategy": "delegated_runtime",
  "runtime_adapter": "sdk_program",
  "release_state": "released"
}
```

Pass the returned definition `id` as `workflow_definition_id` in `POST /api/workflow-runs`.
The worker checks the exact command and empty profile environment at each start.
Each attempt lasts at most 900 seconds. The handler receives `ctx.task`, `ctx.step`, `ctx.bridge` and optional `ctx.resume`.
Use a regular synchronous function as the handler. For an async SDK, call `asyncio.run` inside it.
Return a non-empty string. Reserve stdout for SDK events. Keep credentials out of logs.
If you write JSONL yourself, end with a `turn.completed` event whose `final_message` is a nonblank string.
The program exits immediately, so finish cleanup before returning the answer or calling a tool that may need approval.

Call `ctx.set_external_run_ref` before a tool call if you need a resume reference.
On `approval_required` the program exits successfully and the step waits.
After approval or rejection the worker starts the program again.
Read the decision and result from the resume events. Do not repeat the call on resume.
By default, the bridge counts two identical tool calls separately.
For safe retries, use a stable `idempotency_key` from the first call onward.
With the same bridge token, you can instead supply and reuse your own `rpc_id`.
Pass the bridge and session ID to an SDK adapter. Only `submit_context_item` needs a
separate control-plane client. The worker supplies no such client.

Bridge tool calls follow the grant, approval policy and audit trail. The program
runs as the worker user. Its own code can access files and services outside the
bridge. MDN-Agents cannot verify which model it uses.

## Test an agent locally

`AgentTestHarness` runs tool calls against local stand-ins, under the tool list and the tool rules
that the definition publishes. The server also applies tenant policy, TaskGrants and MCP allowlists.

```python
from mdn_agent_sdk import AgentTestHarness, LocalTool

harness = AgentTestHarness(agent, [
    LocalTool(
        name="mcp.call",
        input_schema={"type": "object", "required": ["server", "tool"]},
        handler=lambda call: {"tool": call["tool"]},
    )
])
call = harness.invoke_tool("mcp.call", {"server": "crm", "tool": "apply_ontology_action"})
# call["status"] == "approval_required"
```

## Running Tests

```bash
cd sdk/python
PYTHONPATH=src python3 -m unittest discover -s tests -v
```
