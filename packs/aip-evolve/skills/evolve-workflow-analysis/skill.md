# Evolve Workflow Analysis

Inspect the target Foundry workflow revisions, active published cognitive step configuration (`llm.model`, `llm.systemPrompt`, `goal`), recent execution traces, cognitive evidence, and failure patterns. Immediately detect if the live `publishedRevision` has drifted from the requested `baseRevision` (`stale_base`) and fail closed before running trials.
