#!/usr/bin/env bash
set -euo pipefail

scripts/verify-workflow-pack-manifest.sh
cargo test -p mdn-agents-api --locked workflow_pack_install -- --nocapture

echo "stage3 workflow packs lane ok"
