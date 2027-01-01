# Foundry calls for a session's initiator

This option is off by default. A configured Foundry server checks the grants of both the person and the service.
Session visibility still follows `created_by`. **Everyone who can open a session can see what it read for the person.**

## Setup

1. Apply `0114_session_person.sql` and upgrade the API and workers together. Existing sessions and runs have no person.
2. Configure trusted ingress with `MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT` and `MDN_AGENTS_TRUSTED_INGRESS_TOKEN`.
   Strip incoming identity headers. Set `x-mdn-agents-subject` to the authenticated user's `sub` (1–200 characters).
   Use the service token's identity provider and tenant. Otherwise Foundry can see an unknown person without grants.
   Only isolated tests should use `MDN_AGENTS_INSECURE_DEV_AUTH`.
3. Use a dedicated Foundry API client and an Ed25519 key pair. Register the public key with Foundry using
   `manage-installation on-behalf-of add "$CLIENT" "$SERVICE_OWNER" agents-1 public.pem`.
   Grant only the access this service needs. Anyone with its signing key, and each Agents administrator,
   can act for anyone within that limit.
4. Store the service bearer and the PKCS#8 PEM private key in Vault. Register both references for the server's team.
   Add these fields to the `streamable_http` server configuration.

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

Confirm that the `mcp.identity.selected` event and audit entry identify the caller.
Check the client, person and key ID in Foundry's `on_behalf_of_audit`.
The [wire contract](../contracts/on-behalf-of/mdn-on-behalf-of-v1.json) binds each assertion to the bearer for 60 seconds.

## One person per unit of work

A direct session is the root of its own work. A workflow run uses its primary session as the root.
Only the root stores `acts_for`. Step sessions and nested handoffs use `acts_for_session_id` to refer to that root.
A call reads the root at execution time, including after an approval. A missing root gives no person.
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
| POST `agent-handoffs/{id}/assignment` | Check the source and any reused specialist. Clear both units if their people differ. |
| POST `agent-handoffs/{id}/complete` | Check the writer. Both this route and worker completion recheck the specialist before returning the result. |
| POST `agent-handoffs/{id}/accept`, `/reject`, `/fail` or `/escalate` | Keep the person. |
| POST `workflow-runs/{id}/steps` or `/task-grants` | Check new steps and explicitly supplied grant objectives. |
| PATCH `workflow-step-runs/{id}` | Check the writer when the patch supplies `output_payload`. Other patches keep the person. |
| POST `workflow-step-runs/{id}/claim` or `/run`, `workflow-runs/{id}/scheduled-steps/run-due` or `/cancel` | Keep the person for prepared work and cancellation. |
| Reads, context rendering, memory projections, job control, runtime attachment, grant revocation and internal worker writes | Keep the person. |

Outside release enforcement, an assignment can reuse a specialist from another unit.
If that specialist loses the shared identity, the source also loses it before receiving the result or artifacts.
The source records the original instruction and the handoff ID.

If another person completes a human step with output, all later steps lose the starter's identity.
Have the starter complete that step or explicitly choose `without_person: service` to use the service's grants alone.

The default `refuse` stops a call with `on_behalf_of_person_required`. Start a new session.
Choose `service` explicitly only where work without a person should get the service's own access.
Foundry's `invalid_on_behalf_of` and `on_behalf_of_not_allowed` stop the call. MDN-Agents does not retry these calls as the service.

## Limits and rollback

Text from memory, documents or Foundry can still influence the agent.
Foundry checks the person's permissions and the service's permissions. Approval requirements further limit what the agent can do.

Session tool calls and their live revision checks use the session identity. Discovery, health, model clearance,
semantic sync, event ingestion, trials, Evolve, impact analysis, bundles, FDE, traces, compute, ML and apply readback use the service.
Use a separate server and client for approvals, publication and evaluations.
A registered client remains restricted even without a header. Use the separate server for scheduled work or choose `without_person: service`.

Rotate by registering a second public key. Switch the signing reference and key ID together, verify a new audit row,
then retire the old key. To roll back, remove `on_behalf_of` in Agents first and verify service access.
Then remove the key in Foundry with `manage-installation on-behalf-of remove "$CLIENT" agents-1`.
Retain the nullable columns and the audit history. Older workers send only the service identity.
