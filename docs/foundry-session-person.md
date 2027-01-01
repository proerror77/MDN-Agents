# Foundry calls for a session's initiator

This option is off by default. A configured Foundry server checks the grants of both the person and the service.
Session visibility still follows `created_by`. **Everyone who can open a session can see what it read for the person.**

## Setup

1. Apply `0114_session_person.sql` and upgrade all API processes and workers before enabling the option. Existing sessions have no person.
2. Configure trusted ingress with `MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT` and `MDN_AGENTS_TRUSTED_INGRESS_TOKEN`.
   Strip incoming identity headers. Set `x-mdn-agents-subject` to the authenticated user's `sub` (1–200 characters).
   Use the service token's identity provider and tenant. Otherwise Foundry can see an unknown person without grants.
   Give the trusted `worker` role only to machines. Reserve `MDN_AGENTS_INSECURE_DEV_AUTH` for isolated tests.
3. Use a dedicated Foundry API client and an Ed25519 key pair. Register the SPKI PEM public key with Foundry using
   `manage-installation on-behalf-of add "$CLIENT" "$SERVICE_OWNER" agents-1 public.pem`.
   Grant only the access this service needs. Anyone with its signing key, and each Agents administrator,
   can act for anyone within that limit.
4. Store the service bearer and the PKCS#8 PEM private key in Vault. Register both references for the server's team.
   Only `streamable_http` supports `on_behalf_of`. It requires `auth_secret_ref`. Both secrets must be readable for every use, including service calls.

```json
{
  "auth_secret_ref": "vault:agents/foundry#token",
  "on_behalf_of": {
    "signing_key_ref": "vault:agents/foundry#signing",
    "key_id": "agents-1",
    "without_person": "refuse"
  }
}
```

The `mcp.identity.selected` event and audit entry show what MDN-Agents selected.
Only Foundry's `on_behalf_of_audit` shows acceptance. Check the client, person and key ID there.
The [wire contract](../contracts/on-behalf-of/mdn-on-behalf-of-v1.json) binds each assertion to the bearer for 60 seconds.

## One person per unit of work

A direct session is the root of its own work. A workflow run uses its primary session as the root.
Only the root stores `acts_for`. Steps and handoffs link to it through `acts_for_session_id` only if the unit has or had a person.
Session JSON includes each field when set.
A call reads the root at execution time, including after an approval. A missing root gives no person.
Within one attempt, the call keeps its person across retries and pages. Its arguments predate the new instruction.
Each new attempt from the queue selects the identity again.
Schedules, webhooks, events, Evolve, evals and the [run starter](run-starter-membership.md) have no person.

An instruction from another subject or an unnamed caller clears the person for the whole unit before the write.
The root event and audit row `session.acts_for_cleared` identify the writer, route and instructed session.
A later failure to store the instruction cannot restore the person. A caller with only the `worker` role runs prepared work and keeps the person.

| Route under `/api` | Decision |
| --- | --- |
| POST `sessions` or `workflow-runs` | A named caller sets the root person. A `run_starter` sets none. |
| POST `sessions/{id}/messages` or `/run` | Check the writer, including the compatibility run message. |
| POST `sessions/{id}/events` | Check messages, interactions, custom tool results and goals. Interrupts and configured wakes keep the person. |
| POST `tools/{name}/execute` or `approvals/{id}/modify` | Check the writer of the arguments. |
| POST `approvals/{id}/approve`, `/reject`, `/expire` or `/escalate` | Keep the person. The approver never becomes the caller. |
| POST `sessions/{id}/manager-plans` or `/agent-handoffs` | Check the source. |
| POST `manager-plans/{id}/review` | Keep the person. |
| POST `agent-handoffs/{id}/assignment` | Check run membership first. Reusing a session across two legacy units clears both people, even for the same starter. |
| POST `agent-handoffs/{id}/complete` | Check the writer of the result. |
| POST `agent-handoffs/{id}/accept`, `/reject`, `/fail` or `/escalate` | Keep the person. |
| POST `workflow-runs/{id}/steps` or `/task-grants` | Check new steps and explicitly supplied grant objectives. |
| PATCH `workflow-step-runs/{id}` | Reject direct steps. For defined workflows, check the writer when the patch supplies `output_payload`. Other patches keep the person. |
| POST `workflow-step-runs/{id}/claim` or `/run`, `workflow-runs/{id}/scheduled-steps/run-due` or `/cancel` | Keep the person for prepared work and cancellation. |
| POST `foundry/pre-action-check` | Use the service even with a session ID. No identity event. |
| POST `foundry/bridge/ingest` | Use the service. System events keep the person. |
| POST `evolve/runs/{id}/recommendations/handoff-ontology` | Check the writer before adding the message to the FDE session. |
| POST `evolve/runs/{id}/recommendations/prepare-ontology` | Keep the person. No message goes to the agent. |
| PATCH `workflow-definitions/{id}` | Keep the person. Later steps may use the updated definition. |
| Reads, context rendering, memory projections, job control, runtime attachment, grant revocation and internal worker writes | Keep the person. |

Release enforcement disallows specialist reuse. Otherwise, the source and the named specialist must belong
to the same run or both have no run. A mismatch returns HTTP 409 with `specialist_session_in_other_run`
before either unit changes.
Reuse within one unit keeps the person after the writer check.
Administrators control definitions, agents, prompts, skills and policies. Changes can affect later steps of active runs without clearing the person.

If another person completes a human step with output, all later steps lose the starter's identity.
Have the starter complete that step or explicitly choose `without_person: service` to use the service's grants alone.

The default `refuse` stops a call with `on_behalf_of_person_required`. Start a new session.
Choose `service` explicitly only where work without a person should get the service's own access.
Foundry's `invalid_on_behalf_of` and `on_behalf_of_not_allowed` stop the call. MDN-Agents does not retry these calls as the service.

## Direct conversations

`POST /api/sessions` stores the session and a native run without a workflow definition in one transaction.
It issues the root TaskGrant before appending the first message. If the process dies between these writes,
the session refuses model turns and tool calls without a grant. Create a new session.
The session remains the root for identity and access.
The owner can read the run by ID. Direct runs stay out of workflow lists, the task board and agent inboxes.

With release enforcement, the session pins an independently promoted agent version for the configured release
environment. A workflow pack promotion alone does not qualify. If the request omits `environment_id`, exactly
one enabled, active environment must match. With several matches, choose one explicitly. With no match, or no
promoted version, the API returns 403 before creating the session. By default, a worker must serve the
matching environment's pool or ID. With `MDN_AGENTS_REQUIRE_WORKER_ENVIRONMENT_SCOPE=0`, a worker without
a scope can also claim the job.
Withdrawing the release blocks the next model turn and new tool calls. A call already running finishes.
The model can still report its result with `complete_task`.
Builder preview uses the released version under enforcement. Test drafts where enforcement is off.

The pinned version determines which tools and Foundry servers the session may use. The grant disallows
declared external effects and connector commits. It cannot tell what an MCP tool does in another system.
The server binding, the version's tool rules and the approval rules govern those calls.

Once a packet is bound, an API tool call may name only that packet. Before binding, the high-risk check
examines freshness and trust of objects in the agent's scope. It does not verify that a named object belongs
to that set. Arguments changed by an approver receive no second packet check. These limits also affect
existing workflows where the same checks apply. See [issue #238](https://github.com/proerror77/MDN-Agents/issues/238).

A handoff session belongs to its source's run immediately. Until its step and grant exist, the specialist
cannot call tools or run the model. This also applies to defined workflows. If the specialist is still idle,
correct the cause of the refusal and retry the same assignment. A message sent before the grant exists ends
the specialist when the worker refuses the turn. Retrying then returns 409. The handoff can be escalated or
marked failed. If the specialist waits for a Remote Computer, an early message does not end it.
It keeps waiting, and the same assignment can be retried. The default `max_delegation_depth` limits a
direct chain to three handoffs.

Direct specialists use the native session queue. Their steps record the outcome and cannot be claimed, run
or patched through the workflow API. Each specialist uses its own version's tools and the semantic scopes
shared by that version and the handoff. It inherits the remaining budget. Incomplete provider pricing uses
conservative rates under the default budget. Usage charges both the specialist and its parent.

A direct session holds one task. A plain reply leaves the session and grant open for another message.
The model gets the context packet and the latest user message, truncated to at most 32 KiB.
Earlier chat turns are omitted. The model can still see recent tool results.
Policy budgets cover the whole conversation.
Runtime starts at session creation, including time between turns. Raise `max_runtime_seconds` above the default
600 seconds for longer conversations. A root `complete_task` with status `completed` ends the session
and completes the run and root grant. A later `POST /api/sessions/{id}/messages` stores the message
but returns 400 without starting a turn.
Failure marks the run failed and cancels active grants. Interruption cancels both. Cancelling the run ends
the session. Ending any direct session also ends its descendants and closes their pending work.
An unfinished specialist's grant is cancelled with its step. A delivered result keeps its completed status.

Existing sessions without runs keep their previous behavior while release enforcement is off.
With enforcement on, their model turns are still refused. API tool calls now also require a bound
environment and a promoted release for the pinned agent version.
Upgrade the API and workers together.

### Roll back direct runs

Older binaries read all runs of a tenant during session lookup. One run with a null definition can break
every session for that tenant. End all direct sessions, then stop the API and workers. Use a connection
that sees every tenant. Run this statement before starting the older binaries. It creates one archived
placeholder per affected tenant, uses an agent from that tenant and retains every run and grant.
These runs will appear as historical workflow runs. Repeating the statement leaves assigned runs alone.

```sql
WITH roots AS (
    SELECT DISTINCT ON (r.tenant_id) r.tenant_id, s.agent_id
    FROM workflow_runs r
    JOIN sessions s ON s.tenant_id = r.tenant_id AND s.id = r.primary_session_id
    WHERE r.workflow_definition_id IS NULL
    ORDER BY r.tenant_id, r.id
), placeholders AS (
    INSERT INTO workflow_definitions
        (id, tenant_id, name, entrypoint, default_agent_id, release_state, archived_at)
    SELECT gen_random_uuid(), tenant_id, 'Historical direct sessions',
           'direct-session-history', agent_id, 'archived', now()
    FROM roots
    RETURNING tenant_id, id
)
UPDATE workflow_runs r
SET workflow_definition_id = p.id
FROM placeholders p
WHERE r.tenant_id = p.tenant_id AND r.workflow_definition_id IS NULL;
```

Verify that `SELECT count(*) FROM workflow_runs WHERE workflow_definition_id IS NULL` returns zero
before restarting. Keep the nullable column and the migration ledger intact.

## Limits and rollback

Text from memory, documents or Foundry can still influence the agent.
Foundry checks the person's permissions and the service's permissions. Approval requirements further limit what the agent can do.

Session tool calls and their live revision checks use the session identity. Discovery, health, model clearance,
semantic sync, event ingestion, trials, Evolve, impact analysis, bundles, FDE, traces, compute, ML and apply readback use the service.
Use a separate server and client for approvals, publication and evaluations.
A registered client remains restricted even without a header. Use the separate server for scheduled work or choose `without_person: service`.

Rotate by registering a second public key. Switch the signing reference and key ID together, verify a new audit row,
then retire the old key. To disable delegation, remove `on_behalf_of` in Agents and verify service access.
Then remove the key in Foundry with `manage-installation on-behalf-of remove "$CLIENT" agents-1`.

Older processes reject records with the option and do not track other writers. Remove the option before starting any older process.
If an older process ran after people were stored, stop all older processes and pause writes before re-enabling delegation.
Run this once with access to all affected tenants. Keep the links and audit history.

```sql
UPDATE sessions SET acts_for = NULL WHERE acts_for IS NOT NULL;
```
