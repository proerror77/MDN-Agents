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

The #121 foundation records API creation and backfills legacy workflow and handoff rows with tenant-matched evidence. Ambiguous or unlinked rows stay `unknown`. Assigning origins at new workflow and handoff creation sites is deferred until the Wave 1 workflow work and the #44 handoff port settle. Sessions created through those paths after this migration keep the default until their creation paths are wired and any interim rows are backfilled.

## Replay

Selecting a sequence in Agent Manager shows recorded events through that sequence and projects interaction state with `GET /api/sessions/{id}/interaction?at_seq=...`. Event ordering uses the durable session sequence. Current context packets, tool calls, audit rows, thread records, session status and mode are available in Current view. The live row endpoints cannot reconstruct a historical row version, so the console omits those records from replay.
