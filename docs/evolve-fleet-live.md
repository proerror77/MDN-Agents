# Isolated AIP Evolve Fleet acceptance

Use `scripts/verify-evolve-fleet-live.mjs` for one governed Fleet iteration on an existing workflow in a **disposable Foundry installation**. The script starts a fresh API with temporary PostgreSQL 17 and Vault containers and stages the local `aip-evolve` pack. A successful execution reads back the six distinct child sessions, their model events and artifact handoffs, and both EvalRuns with one trial per frozen training case. The workflow may create a candidate in that isolated installation. This script never approves, applies or publishes it.

Use Node 22 or newer and Docker with the `postgres:17` and `hashicorp/vault:1.17` images. Build the API with `cargo build --locked -p mdn-agents-api --bin mdn-agents-api`. Set the following environment variables in a private shell. Keep credentials and the output report outside the repository.

| Variable | Value |
| --- | --- |
| `MDN_AGENTS_API_BIN` | Path to this build of mdn-agents-api |
| `EVOLVE_MCP_URL`, `EVOLVE_MCP_TOKEN` | IPv4 loopback HTTP endpoint and temporary bearer for the isolated Foundry copy |
| `EVOLVE_ONTOLOGY`, `EVOLVE_WORKFLOW_ID`, `EVOLVE_BASE_REVISION`, `EVOLVE_STEP_ID` | Target ontology, workflow, published revision and cognitive step |
| `EVOLVE_PROVIDER`, `EVOLVE_MODEL` | Cleared provider and model names used for specialists and allowed in candidate trials |
| `EVOLVE_MODEL_BASE_URL`, `EVOLVE_MODEL_API_KEY` | IPv4 loopback HTTP base for a metered OpenAI-compatible proxy and short-lived access key |
| `EVOLVE_PROMPT_CENTS_PER_1K`, `EVOLVE_COMPLETION_CENTS_PER_1K` | Positive USD cents per thousand tokens for the registered specialist provider |
| `EVOLVE_MAX_SPEND_USD` | Fleet budget in USD, greater than zero and at most 5. Set an independent cumulative cap at the proxy for all attempts and holdouts |
| `EVOLVE_CASES_FILE` | JSON array of 1–50 training fixtures. Each requires unique `name` and explicit `inputs` object. Optional fields are `object`, `fixtureEdits`, `fixtureActions`, `assertions`, `evalFunctions` and `evidence` |
| `EVOLVE_REPORT_PATH` | New local file in an existing private directory. Contains the exact candidate prompt and should be treated as sensitive |
| `EVOLVE_GOAL`, `EVOLVE_CLASSIFICATION` | Optional cost reduction instructions and data classification. Default classification is confidential |

Check that the proxy forwards to a real approved model, captures model version, provider usage and cost, and refuses requests above the aggregate budget. Independently verify the Foundry endpoint serves only the isolated copy. Use reviewed business fixtures with no unauthorized personal data. Keep trials small enough to respect the MCP tool deadline of 60 seconds.

```sh
node --test scripts/verify-evolve-fleet-live.test.mjs
EVOLVE_BOOTSTRAP_ONLY=1 node scripts/verify-evolve-fleet-live.mjs
```

Bootstrap creates local records and stops before executing Fleet. For an authorized paid run, choose another output path, unset `EVOLVE_BOOTSTRAP_ONLY`, and run the following command.

```sh
EVOLVE_ALLOW_LIVE=1 EVOLVE_ISOLATED_FOUNDRY=1 node scripts/verify-evolve-fleet-live.mjs
```

A completed comparison may report either `proposal_ready` or `completed_no_improvement`. The latter means the candidate did not satisfy the improvement rules. The report distinguishes model collaboration cost from per-variant cost. Prices based on token rates are estimates. Reconcile with proxy evidence and provider billing before claiming savings. Failure leaves an incomplete report. Check spend before retrying.

## Independent holdout

Before training, freeze a separate JSON array of 1–8 reviewed fixtures in the same format. Record its raw SHA-256 in `EVOLVE_HOLDOUT_SHA256` and keep the file at `EVOLVE_HOLDOUT_FILE` unseen by specialists. Review business identities for overlaps. The verifier rejects repeated names, identical inputs with the same fixture setup and repeated explicit object IDs within a type. It cannot identify every equivalent business case.

Retain the training report, training fixture path and isolated Foundry connection settings above. Set `EVOLVE_HOLDOUT_REPORT_PATH` to a fresh private file path and `EVOLVE_MAX_SPEND_USD` to the remaining authorized budget. Keep the cumulative metering proxy active. For human scoring, provide a private `EVOLVE_LABELS_FILE` JSON object mapping case names to adjudicated string values. The verifier compares them locally to `validation.output.recommendedDisposition`, or another field named by `EVOLVE_OUTCOME_FIELD`. Missing labels contribute to validity and usage only. Without labels, business accuracy remains unknown.

```sh
node --test scripts/verify-evolve-holdout.test.mjs
EVOLVE_ALLOW_LIVE=1 EVOLVE_ISOLATED_FOUNDRY=1 node scripts/verify-evolve-holdout.mjs
```

The live path submits consecutive batches of two cases (the last can contain one) to `trial_workflow_step` using the training candidate and Foundry's automatic baseline. For readback only, set `EVOLVE_RECEIPT_FILES` to a JSON array of paths to the original inline receipt files in batch order. Use the recorded trial budget and run with `EVOLVE_ISOLATED_FOUNDRY=1` only. Both modes independently call `get_trial_workflow_receipt`, compare the complete receipt and recompute its identity, input and result digests. They require the training configurations and an unchanged held-out cohort across variants.

Inspect per-variant counts, cost, latency, tokens and per-case rows even if the candidate loses. Invalid and blocked cases remain in the denominator and cause a nonzero exit after reporting. A receipt mismatch leaves an incomplete report. Training spend includes the specialist cost. Keep that one-time expense separate from ongoing per-case costs. A measured comparison does not authorize deployment.

## Governed follow-up decisions

An evaluation of a cognitive step can justify a model or prompt change. It cannot establish that a proposed change to workflow steps or to the Ontology is correct. Retain the original run and verified trial evidence when investigating these separate recommendations, even if the cognitive candidate did not improve.

- Route an ordered Action plan and its cognitive tools to Foundry for a preview against the published base. Require separate Scenario evidence for changed Action steps. Keep the original workflow unchanged while reviewing a fork.
- Route a suggested property, object, link, Action or Function to an authorized AI FDE session for investigation. Check downstream dependencies, validate the branch and seek independent review before applying any changes. A queued message establishes only that the handoff was accepted.
- After approved publication, query the actual publication and runtime observations. An applied proposal alone does not demonstrate consumption. Treat missing measurements as unknown. If there is a regression, review the previous version and current publication generation before a human decides to roll back.

For example, a triage workflow may benefit from reading an existing account before classification. If that requires a new property, review its Ontology branch first. Refresh the workflow base and preview the new Action bindings against the resulting definition. Compare subsequent executions with the previous publication and separately evaluate adjudicated decisions.
