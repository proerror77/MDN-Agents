# Evolve Trial Scoring

Invoke Foundry `ontology_trial_workflow_step` with the baseline revision plus candidate variants on the fixture suite inside isolated trial Scenarios (zero reviewer routing, zero merge action, real `ModelEgress`). Score receipts using the MDN Agents Rust scoring tool (`evaluate_evolve_constraints`, medians, objective deltas) and explicitly count every egress, clearance, or budget block without silently dropping cases.
