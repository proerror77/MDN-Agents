#!/usr/bin/env bash
set -euo pipefail

cargo test -p mdn-agents-api workflow_pack -- --nocapture

test -f schemas/workflow-pack-manifest.schema.json
test -f packs/aip-evolve/package.yaml
test -f packs/swe-review/package.yaml

echo "workflow pack manifest contract ok"
