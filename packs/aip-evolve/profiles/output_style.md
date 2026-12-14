# AIP Evolve Proposal Output Style

Every emitted `workflow_revision` proposal MUST present:
- Model and prompt diff against `baseRevision` (`llm.model`, `llm.systemPrompt`, `goal`)
- Baseline vs candidate evidence table (validation pass rate, median quality, cost, latency, deltas)
- Per-case side-by-side summary excerpts with Foundry trial receipt IDs and `mdn-jcs-v1` digests
- Explicit confidence assessment and limitations (including every egress, clearance, or budget blocked case)
