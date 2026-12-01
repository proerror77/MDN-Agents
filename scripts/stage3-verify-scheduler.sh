#!/usr/bin/env bash
set -euo pipefail

cargo test -p mdn-agents-api --locked scheduler -- --nocapture
bash -n scripts/scheduler-evidence-gate.sh

echo "stage3 scheduler lane ok"
