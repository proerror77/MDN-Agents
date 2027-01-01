# Session origin

The server records the creation source independently of the session's operating mode.

| `origin` | Meaning | `origin_ref` |
| --- | --- | --- |
| `api` | Created through `POST /api/sessions` | Omitted |
| `workflow` | Created for a workflow run or graph step | Workflow definition UUID |
| `handoff` | Created as a handoff specialist session | Source session UUID |
| `unknown` | Creation source has not been recorded or reliably inferred | Omitted |

`POST /api/sessions` ignores client-supplied `origin` and `origin_ref` fields. The response adds these fields to the existing Session representation, with `origin_ref` omitted when absent. Legacy Session JSON without either field reads as `unknown`. The create and read authorization rules still apply to every route. An origin reference identifies a resource and conveys no permission to read it.

AI FDE and Evolve use the creation path to determine origin. An AI FDE request to `POST /api/sessions` has origin `api` and can independently set any mode that the existing API accepts. The response uses `mode` for that setting, which persists as `fde_mode`. Evolve jobs and eval activity do not relabel a session that they observe or reuse. A future Evolve workflow or handoff that creates a new session uses that path's origin. Updating a mode or changing session status does not change the origin.

`GET /api/sessions` applies its filters to sessions visible to the principal. `agent_version_id`, `origin`, `origin_ref` and the existing filters intersect. `origin_ref` matches the exact stored UUID text. Results sort by creation time and then session UUID, both descending. The optional `limit` is 1 through 500 and is applied to those sorted matches. Existing clients can omit the new parameters.

## Creator

`created_by` is the subject of the request that created the session through `POST /api/sessions`. The server ignores a value from the client. A handoff specialist session gets the creator of its source session. Workflow sessions, Evolve sessions and sessions from before migration 0111 have no creator. A request with a shared development token and no `x-mdn-agents-subject` header names no person, so its session has no creator either. The response omits an absent creator.

A session with a creator is private to that operator. This rule also applies to the events, tool calls, approvals, jobs, context packets and audit rows of the session. The roles in this table count within the scope of the session's agent. An `admin` role applies across the tenant.

| Principal | Session of another person |
| --- | --- |
| `operator` only | No access |
| `viewer`, `approver` or `worker` | The access of that role, for every session of the team |
| `operator` and `viewer` | Can read it. Cannot continue it or run a tool in it |
| `admin` | Full access |

Artifact sync and discovery require permission to run the session and to use the Remote Computer. The session binding still applies. Running due steps requires permission to run the primary session. It activates only steps whose own session the caller can run.

Session ownership follows semantic sources, objects and both ends of a link. On an object, a session ID takes precedence over team and project keys. A shared source can contain a session-specific object. The agent can use a session-owned source only in that session.

A Foundry change wake is not limited to the creator, because a service sends it. The wake allow-list decides which subjects can send one, and the sender gets no other access to the session.

A session without a creator is visible to every operator of its team. `GET /api/sessions?created_by=<subject>` filters the visible sessions. To create a session directly, a person must have access to the team and project of the agent. A handoff can reach an agent outside that scope if the pinned version of the source agent allows that target.

## Creation paths

Workflow creation records the definition UUID on both the primary session and any new graph step session. This includes a primary session created for delegated execution. A step that uses an existing session keeps its original origin. A new handoff specialist records the source session UUID in the same transaction as its assignment. Reusing a specialist or retrying assignment initialization keeps the existing session and its origin.

Migration 0102 backfills existing workflow and handoff sessions from tenant-matched evidence. Workflow-backed handoff steps (`step.handoff_id IS NOT NULL` or `step.step_type = 'handoff'`, or sessions referenced as handoff specialists) are excluded from the workflow-step backfill branch so newly created workflow-backed handoff specialists backfill as `handoff` and reused legacy API sessions stay `unknown`. Sessions with an explicit `fde_mode` or multiple handoff assignments also stay `unknown`. Ambiguous or unlinked rows stay `unknown`. New workflow sessions keep their recorded origin even if initialization fails before the workflow link is written. The migration ledger applies 0102 once, so legacy binaries writing new sessions after 0102 can leave those rows `unknown`.

Apply the four sequential migrations in order from 0098: Wave 1 budgets and loop brakes add 0099, unified budget ledger adds 0100, handoff completion and assignment digest add 0101, and Agent Manager session origin adds 0102. A fresh installation uses this same order. The ledger checks checksums by filename and can verify missing files at startup, but it does not establish that a missing lower-numbered migration is safe to apply after a higher-numbered one.

## Replay

Selecting a sequence in Agent Manager shows recorded events through that sequence and projects interaction state with `GET /api/sessions/{id}/interaction?at_seq=...`. Event ordering uses the durable session sequence. Current context packets, tool calls, audit rows, thread records, session status and mode are available in Current view. The live row endpoints cannot reconstruct a historical row version, so the console omits those records from replay.
