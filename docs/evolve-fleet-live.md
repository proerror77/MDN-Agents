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

Freeze a separate labeled holdout before this run. After training, use the report's exact `candidate` object alongside `{"name":"baseline"}` in a new Foundry trial of the same published revision, ontology and step. Keep the test set unseen by specialists. Verify the receipt by ID and digest, identical case membership, independent expected business outcomes, failures and blocked results. Compare per-case quality, latency, tokens and cost, including the one-time collaboration cost separately. The training report alone cannot establish generalization or production readiness.
