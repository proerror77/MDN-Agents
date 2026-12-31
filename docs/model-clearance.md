# Model clearance in sessions

Foundry decides which model may see which data. MDN-Agents asks Foundry for that decision and applies it to sessions.

Everything in a session can reach the model of its agent. So MDN-Agents checks a Foundry result before it enters the session. This covers direct calls of `mcp.call`, approved calls and calls through the runtime bridge.

## Modes

Set `oag_policy.model_clearance` in the policy. The default is `off`.

| Value | Before a call of a Foundry tool | A result or an error text that the model may not see |
| --- | --- | --- |
| `"off"` | No check. | Enters the session. |
| `audit` | Asks Foundry for the clearance of the model. | Enters the session. An `oag.policy_violation` record with `enforced: false` says what `strict` would do. |
| `strict` | Asks Foundry for the clearance of the model. The call does not run without a clearance. | Is withheld. The session keeps the label and the reason. |

```yaml
oag_policy:
  mode: strict
  model_clearance: audit
```

A clearance covers a result if the sensitivity of the result is not higher and the clearance has all compartments of the result. No clearance covers a result without a valid label.

A tool result has these fields in each mode:

- `classification`: the label from Foundry, or `null` if the classification is unknown.
- `result`: the data, or `null` if it is withheld.
- `withheld`: the reason. This field exists only if the data is withheld.

A withheld error keeps its status, code and retry information. Errors during the clearance check never copy server text to the session or audit. A refusal ends an approved call. If the clearance request fails before dispatch, the worker can retry it within the job's attempt limit. The internal check does not affect the circuit breaker for business calls. A withheld read does not count as the read that must come before an action.

## Before you use `strict`

1. Use a Foundry release that returns labels. The [shared contract](../contracts/classification/mdn-classification-v1.json) is a copy of the file in MDN-Foundry.
2. Add `ontology_check_model_clearance` to the `tool_allowlist` of each Foundry MCP server.
3. Give the provider and model of each agent an active clearance in Foundry. It must cover the classification of the ontology, which is at least `INTERNAL`. The provider name is `config.clearance_provider` of the provider in MDN-Agents, or its name if this field is empty.
4. Use `audit` first. Read the `oag.policy_violation` records with the codes `oag_model_clearance_missing`, `oag_result_label_missing` and `oag_result_above_model_clearance`.

`audit` and `strict` send one more request to Foundry for each call.

An older MDN-Agents refuses a policy with `model_clearance`. Before a rollback, activate a policy without this field.

## Later turns

In `strict` mode, each model request and workflow resume rechecks stored MCP results against the current policy and model clearance.
The check asks each Foundry server once per request. It also applies to calls that ran before strict mode or after approval.
When a check withholds a successful result, the model receives its label (if known), a reason, the call status and the approval.
A withheld failure keeps its identifiers, status and reason. Earlier failed attempts keep their events but their error text is withheld.
Recovery and replay use the same final attempt’s `tool.error` event for the error and its label.
Without a tool outcome, the check uses the binding recorded with the terminal error on the memory event or the PostgreSQL job.
The tool row may describe an earlier attempt, so its label cannot authorize a failure.
A result or error must match the ontology and organization recorded when the tool ran.
An explicit null means the server had no pin. Missing binding information on an old MCP failure withholds its text.
A rejected or expired approval keeps its local decision and reason. No tool ran.
The session keeps the original event. A later turn can use the result again if clearance returns.
A result withheld when it first arrived has no stored data to recover.
Neither `off` nor `audit` changes the stored results sent to the model.

## Limits

- Foundry does not label the results of actions, tasks and workflow history. In `strict` mode the agent learns only that such a call ran.
- A transport error has no label, so `strict` withholds its text.
- Foundry change events (`foundry.ontology_changes`, `foundry.machinery_replanned` and `foundry.bridge.event`) reach the model without a classification label.
- Only an MCP server with `config.pinned_ontology` counts as Foundry. A result without a label from another server enters the session. `mode: strict` with `require_foundry_pinned_mcp: true` allows only pinned servers.
- The check uses the provider and model of the agent version. MDN-Agents does not know which model an external runtime, such as a coding CLI, really uses.
- Foundry objects that the semantic source sync stores have no label.
- Agent Evals check the clearance of the judge model, but not of the model under test.
- Text that a model writes has no label, for example a handoff to an agent with another model.
