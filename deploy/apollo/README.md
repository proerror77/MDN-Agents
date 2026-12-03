# MDN-Apollo First-Class Release Packaging

`MDN-Agents` packages two first-class `MDN-Apollo` release artifacts via `scripts/pack-apollo-release.mjs`:

1. `mdn-agents` (`kind: "agent"`) — Control-plane & worker deployment bundle (`deploy/k8s`, `deploy/apollo`, `config`, `db`, `schemas`) with optional signed `ociImage` (`repo@sha256:<64hex>`) digest binding for `apollo-spoke` / `mdn-kubernetes` pull rollouts.
2. `mdn-agents-packs` (`kind: "agent-pack"`) — Zero-downtime hot-reloadable workflow & business skill packs (`packs/`, `schemas/`, `migration.mode: "online"`, `compatibility.agents`).

## Build & Sign Bundle

Apollo Hub accepts `dev`, `rc`, and `release`. The packager defaults to `dev`.

```bash
node scripts/pack-apollo-release.mjs \
  --out-dir dist/apollo \
  --channel release \
  --oci-image ghcr.io/proerror77/mdn-agents/mdn-agents-api@sha256:<64hex> \
  --signing-key /path/to/publisher-ed25519.pem \
  --key-id publisher-prod-2026
```

Outputs in `dist/apollo/`:
- `<agentDigest>.tar.gz` and `mdn-agents-<version>.tar.gz`
- `<packsDigest>.tar.gz` and `mdn-agents-packs-<version>.tar.gz`
- `mdn-agents.attestation.json` and `mdn-agents-packs.attestation.json` (`mdn-apollo-release-signature-v1`)
- `release-catalog.json` (ready for `PUT /api/v1/artifacts/:digest` + `POST /api/v1/releases`)

Run `node --test scripts/pack-apollo-release.test.mjs` to verify the packager. Set `MDN_APOLLO_DIR` to a local Apollo checkout with installed dependencies to also upload and register both signed artifacts on an isolated loopback Hub. The test generates its own signing key and uses a temporary SQLite database.
