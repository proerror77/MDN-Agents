# Dedicated membership for read-only Foundry delivery

An administrator creates a membership with the existing organization membership
API and role string `readonly_wake` for each dedicated service subject. Choose
the agent's team and project where applicable. Do not use a human account or
invitation. Use separate subjects for each binding. Record the membership IDs
for removal. These subjects must have no other roles.

The service authenticates the trusted ingress bearer and loads the native
membership in the selected tenant. Header-only authentication and development
roles cannot grant this permission. Resource scoping, the Foundry subject
allowlist, a production agent version, a live workflow grant and an exact
`MDN_AGENTS_READONLY_WAKE_BINDINGS` record are all required. A null session ID
is for workflow creation and cannot receive events. Only the bound session's
event endpoint accepts these subjects. Only validated ontology change batches
are permitted. Neither a delivery receipt nor a retry proves model consumption.
Check the independent `foundry.wake.consumed` record and the usage ledger.

Before rollback, stop new deliveries, drain and reconcile pending windows,
preserve the original audit and cursors, disable the dedicated gateway
credentials and remove the subject bindings from both roles. Remove the
dedicated memberships by their exact IDs and confirm removal before launching
a binary without this role. Older binaries reject the unknown membership
value when loading roles. Never replace it with an operator or administrator.

For new workflow runs, use a separate [run starter membership](run-starter-membership.md).
