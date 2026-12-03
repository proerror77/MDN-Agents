# Versioned session interactions

An Agent version declares the business events it accepts, their payload types,
and the state transitions that follow. The session uses the version it started
with. An authorized application or operator sends an event to that session and
reads back the resulting context item, state and revision.

For example, a sales Agent can wait for a price adjustment. A reviewer submits
the amount and reason. The session records the authenticated subject, moves to
review, and makes the typed data available to the next Agent turn. Submitting
the event does not approve a tool call or change the underlying CRM object.
Those operations retain their existing TaskGrant, policy and approval checks.

The public reference is the [Palantir Agent SDK state machine](https://www.palantir.com/docs/foundry/agent-sdk/advanced-customization/#state-machine).
MDN uses declarative handlers stored in AgentVersion and a durable session event
log. The endpoints below are MDN APIs.

## Declare an interaction

Set `runtime_config.session_interaction` on an Agent version or
`session_interaction` in a workflow pack Agent file.

```json
{
  "states": ["waiting", "review"],
  "initial_state": "waiting",
  "context_types": {
    "adjustment": {
      "type": "object",
      "required": ["amount", "reason"],
      "properties": {
        "amount": {"type": "number", "exclusiveMinimum": 0},
        "reason": {"type": "string", "minLength": 1}
      },
      "additionalProperties": false
    }
  },
  "events": {
    "quote.adjust": {"from": ["waiting"], "to": "review", "context_type": "adjustment"}
  }
}
```

## Send and inspect an event

Read `GET /api/sessions/{id}/interaction` to discover the current revision and
the events available to the caller. Submit a `user.interaction` to
`POST /api/sessions/{id}/events`.

```json
{
  "events": [{
    "type": "user.interaction",
    "payload": {
      "request_id": "9cdf16a8-11aa-47ce-a2cc-a05747144875",
      "expected_revision": 0,
      "event_name": "quote.adjust",
      "input": {"amount": 900, "reason": "Updated quantity"}
    }
  }]
}
```

Retain the request ID and payload when retrying a lost response. Read the
session again after a revision conflict. Use the accepted event sequence with
`?at_seq=` to inspect the interaction as of that point.

A delegated session sends accepted business data to its existing adapter. The
initial turn receives every accepted input. While the adapter runs, the API returns
409 for new inputs and the console offers no events. A waiting approval can collect
context. On an authorized resume the adapter receives prior context, inputs from
the previous dispatch window and subsequent events in sequence. A business event does not
resolve a pending approval or create a native worker turn. Codex CLI, Claude Code CLI, Codex App Server and Pi advertise native resume.
Adapters without that capability can rehydrate the task and context under the
existing TaskGrant only when the workflow permits it. The dual-backend conformance test exercises
Claude Code's CLI transport and Pi's RPC transport with local fixture executables.

## Delivery to the active runner

A managed model turn receives every accepted interaction in its pending event
window and recent earlier context. If a new revision arrives during that turn,
the worker defers completion so the next turn can process the new input.

A delegated run owns its session throughout its lifecycle. A queued delegated
step can consume its initial inputs. A step waiting for approval can accumulate
business input for an authorized resume. An adapter already running cannot safely
accept new interactive input through this interface. The discovery response
then has no allowed events, and a new submission returns HTTP 409. An exact
retry of a previously accepted request returns its original receipt.
