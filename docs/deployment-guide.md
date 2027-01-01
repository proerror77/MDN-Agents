# Stage 1 Deployment And Demo Guide

This guide verifies the Stage 1 runtime loop:

```text
create session -> run harness -> policy approval -> approve -> execute tool -> artifact -> replay/audit
```

## Local Runtime

Start the API:

```bash
MDN_AGENTS_INSECURE_DEV_AUTH=1 \
MDN_AGENTS_ALLOW_IN_MEMORY_STORE=1 \
MDN_AGENTS_ALLOW_HOST_SHELL_EXEC=1 \
cargo run -p mdn-agents-api
```

In another shell, run the full demo:

```bash
BASE_URL=http://127.0.0.1:8787 ./scripts/stage1-demo.sh
```

Expected evidence:

- `event_types` includes `approval.requested`, `approval.approved`, `policy.requires_approval`, `tool.result`, and `artifact.created`.
- `tool_calls` includes completed `shell.exec` and completed `file.write`.
- `artifacts` includes `diagnostics.md`.
- `workspace_file` points to `.mdn-agents/workspaces/<session_id>/diagnostics.md`.

To refresh generic demo facts in Postgres:

```bash
DATABASE_URL=postgres://mdn-agents:mdn-agents@127.0.0.1:5432/mdn-agents \
  COUNT=96 \
  ./scripts/seed-platform-events.sh
```

To verify the API is using Postgres for `sql.query`:

```bash
DATABASE_URL=postgres://mdn-agents:mdn-agents@127.0.0.1:5432/mdn-agents \
BASE_URL=http://127.0.0.1:8787 \
./scripts/verify-postgres-sql-query.sh
```

This check fails if the API is accidentally running in in-memory fallback mode because the query result must contain rows from `generic_demo.platform_events`.

Open the static UI:

```text
http://127.0.0.1:8787
```

Use **Run Diagnostics Demo** to inspect the timeline, approval queue, artifact detail, and tool-call policy detail.

To use a real OpenAI-compatible provider instead of the deterministic mock:

```bash
MDN_AGENTS_ALLOW_IN_MEMORY_STORE=1 \
MDN_AGENTS_PROVIDER_BASE_URL=https://api.openai.com \
MDN_AGENTS_PROVIDER_API_KEY=... \
MDN_AGENTS_PROVIDER_MODEL=gpt-5.5-mini \
cargo run -p mdn-agents-api
```

In development mode, missing provider env vars fall back to the deterministic mock. In production mode (`MDN_AGENTS_PROVIDER_RUNTIME_ENV=production`), session execution requires a stored active non-mock provider.

To run approved `shell.exec` calls through Docker instead of the host shell:

```bash
MDN_AGENTS_ALLOW_IN_MEMORY_STORE=1 \
MDN_AGENTS_SHELL_RUNNER=docker \
MDN_AGENTS_SHELL_DOCKER_IMAGE=alpine:3.20 \
cargo run -p mdn-agents-api
```

The Docker runner mounts only the session workspace at `/workspace`, disables container networking, and applies basic CPU/memory limits. `shell.exec` remains approval-gated in either runner mode.

After starting the API with Docker shell runner mode, verify it with:

```bash
BASE_URL=http://127.0.0.1:8787 ./scripts/verify-docker-shell-runner.sh
```

## Authenticated identity ingress on a shared host

A local reverse proxy can authenticate users and pass their subjects to the API.
Set `MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT=true` on the API. Configure a separate
random `MDN_AGENTS_TRUSTED_INGRESS_TOKEN` of at least 32 printable bytes on the
proxy and API. Keep development authentication and the development admin token
disabled. The worker uses its own credential.

Strip incoming identity, authorization and forwarding headers at the proxy.
After authenticating the user, send the trusted subject and the ingress bearer
to the private backend. The API resolves roles from tenant membership records.
Store the credential outside release packages and browser assets.
Use loopback locally or a private encrypted link between hosts.

When the API checks an action against a stored or named resource in a team or
project, a membership covering that resource must grant the action.
An organization membership covers its teams and projects, and a
team membership covers its projects. Resources without a team or project use
all the subject's tenant roles. An `admin` membership applies to the entire
tenant even if it names a team or project. The membership and invitation
creation endpoints reject new `admin` grants with either ID (HTTP 400).

## Docker Compose

Start the local stack:

```bash
docker compose up --build
```

Run the demo against the published port:

```bash
BASE_URL=http://127.0.0.1:8787 ./scripts/stage1-demo.sh
```

Docker Compose uses Postgres through `DATABASE_URL`, so the demo validates migrations and durable runtime tables in addition to the API loop.

Database migrations use a global checksum ledger and therefore must see every
tenant. Local single-tenant setups may reuse `DATABASE_URL`. A tenant-routed
deployment must also set `MDN_AGENTS_MIGRATION_DATABASE_URL` to a distinct
Postgres role with `BYPASSRLS`; the runtime role must not be superuser and must
not have `BYPASSRLS`. Startup fails instead of recording a migration that only
updated the configured tenant. The Whiskey Compose deployment accepts that
runtime credential through `MDN_AGENTS_DATABASE_URL` and passes the migration
credential only to the API service.

Run the full live gate after starting the API with Postgres and Docker shell runner mode:

```bash
RUN_LIVE=1 BASE_URL=http://127.0.0.1:8787 ./scripts/stage1-final-gate.sh
```

Or let the gate start Compose Postgres and a host API process for the live checks:

```bash
RUN_LIVE=1 START_LIVE_STACK=1 ./scripts/stage1-final-gate.sh
```

The self-start mode keeps the API on the host so `MDN_AGENTS_SHELL_RUNNER=docker` can call the host Docker CLI.

## Kubernetes Skeleton

The Kubernetes manifests are under `deploy/k8s`.

```bash
kubectl apply -k deploy/k8s
kubectl -n agent-os port-forward svc/mdn-agents-api 8787:8787
BASE_URL=http://127.0.0.1:8787 ./scripts/stage1-demo.sh
```

Before shared-cluster use:

- Do not apply `deploy/k8s/secret.example.yaml` or `deploy/k8s/worker-secret.example.yaml` to production. The default manifests include only `deploy/k8s/secret-delivery-contract.yaml`; create separate `mdn-agents-secrets` and worker-only `mdn-agents-worker-secrets` through a reviewed delivery path. Worker Pods must receive only `DATABASE_URL`, `MDN_AGENTS_WORKER_TOKEN`, and the explicitly allowed optional provider/Vault keys.
- Keep the checked-in fail-closed worker NetworkPolicies. Add reviewed provider, HTTP, or MCP egress through a destination-aware CNI policy or egress proxy; do not replace it with unrestricted public CIDRs.
- Review the workspace PVC, backup policy, and retention policy.
- Split sandbox and Codex execution into separate worker Deployments.

## Agent OS Core Evidence

Agent OS core completion is gated by runtime action evidence. Against a running
API, collect the core evidence with:

```bash
BASE_URL=http://127.0.0.1:8787 ./scripts/agent-os-core-evidence-gate.sh
```

This gate fails unless the demo flow leaves evidence in `session_events`,
`tool_calls`, and `audit_logs`, and a managed `codex_cli` runtime adapter run
leaves `runtime_adapter.event` plus normalized `runtime.turn.*` evidence.

For a self-contained local rehearsal that starts an ephemeral API process first:

```bash
./scripts/stage1-final-gate.sh
```

The final gate uses the in-memory API store by default, starts a temporary API,
runs the Agent OS core evidence gate, verifies WorkItem collaboration intake
assignment routing, review, Activity Feed, Agent Teammate/Squad, and Manager
Plan binding evidence, verifies WorkItem semantic projection into context
packets, and verifies the Codex adapter shim. It is the main local completion
check for the runtime kernel and first Collaboration Layer
intake/routing/review/activity/teamwork plus planning/context slice.
