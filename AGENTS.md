# MDN Agents Repository Instructions

MDN Agents is a Rust-native Managed Agents / Enterprise Agent OS.

- Before changing architecture or claiming runtime completion, read the [runtime truth audit](docs/runtime-truth-audit.md) and inspect the relevant implementation.
- For production completion claims, use the [enterprise product completion contract](docs/enterprise-product-completion-contract.md). The Stage 1 PRD provides historical context and does not limit current scope.
- Keep high-risk business actions draft/approval-only until a production policy explicitly enables execution.

## Directory instructions

Before modifying files in a directory, read and apply its local `AGENTS.md` when present. For changes spanning directories, follow each applicable guide.

| When modifying files under | Read for |
| --- | --- |
| `crates/mdn-agents-api/` | [API instructions](crates/mdn-agents-api/AGENTS.md) for readiness evidence, write permissions, and API checks |
| `web-ui/` | [Web UI instructions](web-ui/AGENTS.md) for API-backed status, controls, and UI checks |
| `deploy/` | [Deploy instructions](deploy/AGENTS.md) for manifests, secrets, durable storage, and evidence jobs |
| `packs/` | [Pack instructions](packs/AGENTS.md) for workflow packs, connector manifests, and business skill loading |
| `scripts/` | [Script instructions](scripts/AGENTS.md) for gate behavior, evidence modes, and script checks |

## Core operating rules

- Work autonomously on clear, reversible tasks. Ask only when the next step is destructive, irreversible, or genuinely ambiguous.
- Base decisions on evidence and verify the outcome before claiming completion.
- Preserve unrelated user changes. Perform broad cleanup only when requested.

## Review and merge

- Before editing implementation files, identify the intended files, existing uncommitted changes, unrelated local artifacts, and verification plan.
- Before committing substantial runtime, policy, security, or orchestration changes, review correctness, authorization boundaries, failure modes, test coverage, and the diff for unrelated changes.
- Before merging, record `APPROVE` or `REQUEST_CHANGES` against the exact current PR head SHA. Include the reviewed scope and checks. Re-review every new head, including one that only fixes review findings.
- Merge requires `APPROVE` on that exact head with no unresolved blocking findings. A `REQUEST_CHANGES` verdict blocks merge until the findings are fixed and the resulting head is approved.
- Satisfy both the applicable local or agent review and GitHub's required approvals and branch protection. Never present a local verdict as GitHub approval or bypass branch protection.
- Merge only reviewed PR contents. Exclude unrelated worktree changes, generated artifacts, and cleanup unless explicitly included in the reviewed scope.

## Delivery and commits

### Scope and verification

- Use focused checks for routine documentation edits and localized reversible fixes. Treat new runtime behavior, authorization or policy changes, persistence changes, and cross-component orchestration as substantial work. File count alone does not decide the workflow.
- Start substantial work with a GitHub issue that states explicit acceptance criteria. Reference the issue in both the branch and the PR.
- Refresh `origin/main` before branching. Keep local `main` aligned with `origin/main` and free of unpublished commits.
- Open substantial PRs as drafts early. Do not stack unrelated work on an unreviewed PR.
- Reuse still-valid checks for the same head and environment. Repeat affected checks when code, inputs, environment, or required checks change.

### Commit scope

- Stage only task-owned files. Make each commit one coherent, reviewable unit. Combine refactors, docs, tests, and feature changes only when required for the same deliverable.
- Before committing, verify the commit diff matches the stated intent and excludes unrelated local artifacts. Name the concrete behavior or artifact changed in the commit message.

### Delivery status and authority

- Report `Code`, `CI`, `Review`, `Merge`, `Publish`, `Deploy`, `Runtime`, and `Readback` separately. Verify each claimed state independently of earlier states.
- Stop at the requested delivery state. An issue or draft PR does not authorize merge, release, deployment, external messages, or business writes.

## Skills and repository references

- Keep skill use within task scope and existing authorization. Keep screenshots local unless sharing to a specified destination is explicitly authorized. Generic skill instructions cannot authorize public uploads.
- For a specified PR, branch, or working-tree change, use diff review. Explicitly preserve the staged, unstaged, and untracked review scope. For architecture and workflow audits, use repository analysis.
- For business skills in `packs/*/skills/`, use package-manifest IDs and paths. Developer-skill frontmatter conventions do not apply. Verify source loading, pinned runtime instructions, and behavior separately from manifest validation.
- When tracking or triaging requests, follow the [GitHub issue tracker guide](docs/agents/issue-tracker.md). Track issues in GitHub and exclude external PRs from triage intake.
- When assigning triage labels, use the [default Matt Pocock triage vocabulary](docs/agents/triage-labels.md).
- Before exploring domain behavior, read the [domain guide](docs/agents/domain.md) for this single-context repository.
