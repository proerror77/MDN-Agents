# Model clearance in sessions

Foundry decides which model may see which data. MDN-Agents asks Foundry for that decision and applies it to sessions.

Everything in a session can reach the model of its agent. So MDN-Agents checks a Foundry result before it enters the session. This covers direct calls of `mcp.call`, approved calls and calls through the runtime bridge.

## Agent Evals

A live replay that identifies Foundry data checks the model under test before it sends the case.
This applies to single-turn, stateful and multi-turn sandbox cases, even with no judge.
If a judge runs, it needs a separate decision for its own provider and model.
A linked judge uses the backing provider's clearance alias or name, ignoring the alias on the judge profile.
Agents runs these models, so it requires `cleared: true`. Foundry driver support is informational.
The model under test uses the case input, grading policy and run target. It never receives the expected answer.
Judges also receive `case.expected`. Its server, classification and types count for the judge.
Proposal diagnostics and specialist turns can quote the expected answer, so their checks include it too.
Each check uses the highest sensitivity and the union of all compartments from its sources.
Every distinct type in `target_type`, `targetType`, `object.type` or `targetObject.type` counts.
Null and blank types are absent. Other non-string types block the model call.
Agents asks Foundry once per type, or once without a type if there are none.
If a case names a type missing from the ontology, Foundry rejects the check and the model gets no clearance.
All decisions must allow the model. The first refusal or failed check stops dispatch.
The evidence lists the types checked in `target_types`.
A malformed label, conflicting server IDs or a missing server also blocks dispatch.

For each `trial_workflow_step` call, Agents combines the run label, if any, with labels from the target and the selected cases' inputs and grading policies.
Expected answers and unselected cases do not contribute to the trial label, and Agents omits `classification` when there is no label.
Fleet checks the baseline and each candidate with that same label for the workflow target type and every distinct selected case type.

For a standalone Function trial, the judge check includes the response label from `evaluate_ontology`.
A workflow trial adds the result item's type and the response labels from `trial_workflow_step` and its verified receipt readback.
If any response lacks a valid label, Agents checks the available labels and records `classification_known: false`, even for a labelled case.

Use `data_classification` for a sensitivity string or an object with `sensitivity` and optional `compartments`.
Case labels accept any compartment order. Foundry response labels still require the full canonical form.
A `classification` object with a `sensitivity` key identifies Foundry data, even without compartments. An invalid value blocks the case.
A string category such as `"CONFIDENTIAL"` stays ordinary unless another field identifies Foundry data.
With a Foundry source, both classification fields accept the same short forms and contribute to the combined label.
Only a sensitivity name or an object with a `sensitivity` key is a label in `expected.classification`, so a category such as `"invoice"` stays an answer.
An older `foundry_trial_fixture` without a server needs a server ID before replay.

Both object-set import tools and Evolve Test Creation store the server, type and response label on each case.
Reimport older cases to record the response label. Earlier imports may have only the item label.
An item label can add restrictions. An older Foundry server can omit the response label.
In that case, generation warns and the evidence records `classification_known: false`.
The check still uses the ontology, all available types and any item label. It cannot account for restrictions absent from those inputs.
If the check fails, the evidence records its status and error code without server text.
These checks apply independently of the session policy.

AIP Evolve checks the proposal model separately before sending case diagnostics.
Within one proposal, cases and rounds share a decision only for the same server, full label and set of types.
The next proposal checks again. Agent-behavior jobs supply no Foundry trial target.
Selecting `foundry_trial` fails at baseline evaluation before any proposal request.
If the model lacks clearance, the check fails or the case is unavailable, only the case kind, pass state and numeric measures remain.
The job continues. Stored diagnostics stay intact.
Proposals and Fleet specialists receive scores, graded facts and fixed failure reasons.
Synthesis, live replay and judge failures include the HTTP status when recorded. Only a recorded judge verdict can supply judge text.
Operators retain the original errors. Resumed jobs rebuild feedback from the same facts, including for older stored rounds.
When feedback is reduced, `eval.evolve_feedback_reduced` records the round and the number of distinct affected cases without case text.

Evolve Fleet tries the suite on the workflow server. A case naming another server stops preparation and identifies the case.
Before each specialist turn, Fleet rereads the dataset and validates each source again.
It combines the run label with the labels of marked Foundry cases. A malformed label on a marked case stops the turn.
An ordinary text category such as `"invoice"` or `"confidential"` adds no restriction.
Each distinct workflow, related and case type needs clearance for the combined label, including object types on ordinary cases.
After verification, the workflow step and receipt readback labels join the source for evaluation and all later specialist turns.
Each result row contributes its types. Fleet saves these restrictions with the specialist decisions and restores them on resume.
Missing response labels, including those absent from older decisions, add no restrictions. The other sources still apply.
Specialist checks use the registered provider's clearance alias. Checks for models run by Foundry use the workflow's provider.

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
- The check uses the provider and model of the agent version. MDN-Agents does not know which model an external runtime uses. This includes coding CLIs and local SDK programs (`sdk_program`).
- Foundry objects that the semantic source sync stores have no label. This also affects direct sessions, which send up to five object summaries from the rendered context packet to the model.
- Text that a model writes has no label, for example a handoff to an agent with another model.
- `DeterministicDiagnosticSynthesizer` can copy required and forbidden terms from a case into a candidate prompt. Other models can receive that prompt without a label.
- Cases generated or captured from sessions or workflow runs can include Foundry data in prompts or summaries without a Foundry marker. Such cases do not trigger a check.
