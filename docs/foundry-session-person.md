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

## Which person applies

A named direct session acts for its creator. A named workflow start records `started_by` for its primary and later step sessions.
A handoff takes the source session's current `acts_for`. Resuming an approval uses the session's current person.
Schedules, webhooks, events, Evolve, evals and the [run starter](run-starter-membership.md) have no person.

Another subject or an unnamed caller permanently clears `acts_for` before giving an instruction.
The `session.acts_for_cleared` event and audit row record the subject and route.
A later failure to save the instruction does not restore delegation.

| Operation | Effect on the person |
| --- | --- |
| Session messages and run, user messages, interactions, custom tool results and goals | Check the writer |
| Manual tool execution and approval argument changes | Check the writer |
| Manager plan creation, handoff creation and assignment | Check the source and any reused specialist |
| Adding a workflow step or supplying a new task grant objective | Check the target session |
| Read, approve, reject, expire, escalate, review, interrupt, cancel or revoke | Keep |
| Start, claim or resume prepared work, record a step output or attach a runtime | Keep |
| Worker and runtime writes, configured wakes, context and memory projections | Keep |

The default `refuse` stops a call with `on_behalf_of_person_required`. Start a new session.
Choose `service` explicitly only where work without a person should get the service's own access.
Foundry's `invalid_on_behalf_of` and `on_behalf_of_not_allowed` stop the call. Agents never retries these as the service.

## Limits and rollback

Session tool calls and their live revision checks use the session identity. Discovery, health, model clearance,
semantic sync, event ingestion, trials, Evolve, impact analysis, bundles, FDE, traces, compute, ML and apply readback use the service.
Use a separate server and client for approvals, publication and evaluations.
A registered client remains restricted even without a header. Use the separate server for scheduled work or choose `without_person: service`.

Rotate by registering a second public key. Switch the signing reference and key ID together, verify a new audit row,
then retire the old key. To roll back, remove `on_behalf_of` in Agents first and verify service access.
Then remove the key in Foundry with `manage-installation on-behalf-of remove "$CLIENT" agents-1`.
Retain the nullable columns and the audit history. Older workers send only the service identity.
