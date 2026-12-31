# Start a workflow from a rule

Use a separate service subject for workflow starts. A [read-only wake
membership](readonly-wake-membership.md) is for delivery to an existing session.

1. Apply migration `0112_workflow_run_idempotency.sql` and upgrade all API replicas before enabling retries.
2. Enable trusted subject headers with `MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT` and set a distinct `MDN_AGENTS_TRUSTED_INGRESS_TOKEN`. Disable development authentication. The ingress authenticates the caller, strips client identity headers and supplies the subject and tenant.
3. As an administrator, post a membership to `/api/organizations/{id}/memberships`. Set `user_id` to the dedicated subject and `role` to `run_starter`. Restrict the team and project to the intended agent. Save the membership ID for rollback. Give this subject no other role. Service memberships cannot use invitations.
4. Release the workflow definition with `trigger_type` set to `api`. The service may only call `POST /api/workflow-runs` for a definition whose default agent is in scope. It supplies `workflow_definition_id` and optionally `title` and `input_payload`. No person acts through this membership.

For example, grant the service access to one project in one team. Replace both IDs with the actual membership scope.

```json
{
  "user_id": "workflow-rule",
  "role": "run_starter",
  "team_id": "00000000-0000-4000-8000-000000000001",
  "project_id": "00000000-0000-4000-8000-000000000002"
}
```

## Retries

Send one `Idempotency-Key` of 1–200 visible ASCII characters (no spaces). Use a different key for each intended run. Ordinary callers may omit the header.

The tenant and subject own the key. The API checks permission to start and access to the current default agent before looking up the key. It then checks the original session agent before comparing the request. A matching retry returns the run in its current state with HTTP 200, even after withdrawal. Input defaults and JSON field order do not change the digest. Reusing a key for a different request returns HTTP 409 with code `idempotency_key_reused`. A refusal before the save reserves no key.

Concurrent inserts create one run. A losing request closes its provisional session. A failed start retains its key. A retry ends an initialization older than five minutes as failed and closes its grants and session. A retry of a cancelled run leaves its session and any worker lease alone. Use the cancellation route to finish cancellation. Check the audit before starting again with a fresh key. Keys persist with the run in PostgreSQL. The memory store lasts only for the life of the process.

## Rollback

Stop the sender and reconcile pending requests by run ID before rollback. Remove each dedicated membership by ID via `DELETE /api/memberships/{id}`.
Before starting an older binary, check that `GET /api/organizations/{id}/memberships` lists no `run_starter` membership in any affected organization. Older versions do not recognize this role and ignore the key header. Keep the nullable columns and index. Existing runs have no key.
