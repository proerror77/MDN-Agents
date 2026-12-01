#!/usr/bin/env bash
set -euo pipefail

template="deploy/stage2-evidence/stage2-production-controllers.env.example"
job_manifest="deploy/stage2-evidence/stage2-evidence-gate-job.yaml"
secret_manifest="deploy/stage2-evidence/stage2-controller-env-secret.example.yaml"
production_job_manifest="deploy/stage2-evidence/stage2-production-evidence-gate-job.example.yaml"
render_secret_script="scripts/render-stage2-controller-secret.sh"
production_preflight_script="scripts/stage2-production-evidence-preflight.sh"
api_source="crates/mdn-agents-api/src/main.rs"

required_template_vars=(
  MDN_AGENTS_DEV_ADMIN_TOKEN
  RUN_STAGE2_PRODUCTION_VALIDATIONS
  VERIFY_STAGE2_VALIDATION_COVERAGE
  RUN_STAGE2_UI_ACTIONBOOK
  RUN_STAGE2_UI_STATIC_ASSETS
  RUN_STAGE2_COMPLETION_AUDIT
  ALLOW_BLOCKED
  MDN_AGENTS_STAGE2_TEAM_ID
  MDN_AGENTS_STAGE2_SUPPORT_OWNER
  MDN_AGENTS_STAGE2_EVIDENCE_ARCHIVE_URI
  MDN_AGENTS_STAGE2_EVIDENCE_ARCHIVE_DIGEST
  MDN_AGENTS_STAGE2_EVIDENCE_RETENTION_POLICY
  MDN_AGENTS_STAGE2_TENANT_DEPLOYMENT_ID
  MDN_AGENTS_STAGE2_TENANT_RLS_TABLES
  MDN_AGENTS_TENANT_ROUTING_CONTROLLER_REQUIRED
  MDN_AGENTS_TENANT_ROUTING_CONTROLLER_URL
  MDN_AGENTS_TENANT_ROUTING_CONTROLLER_TOKEN
  MDN_AGENTS_PROVIDER_DEPLOYMENT_CONTROLLER_REQUIRED
  MDN_AGENTS_PROVIDER_DEPLOYMENT_CONTROLLER_URL
  MDN_AGENTS_PROVIDER_DEPLOYMENT_CONTROLLER_TOKEN
  MDN_AGENTS_PROVIDER_ROLLOUT_CONTROLLER_URL
  MDN_AGENTS_PROVIDER_ROLLOUT_TOKEN
  MDN_AGENTS_PROVIDER_ROLLOUT_ROLLBACK_CONTROLLER_URL
  MDN_AGENTS_PROVIDER_ROLLOUT_ROLLBACK_TOKEN
  RUN_STAGE2_PROVIDER_ROLLOUT
  MDN_AGENTS_STAGE2_POLICY_CONTROLLER_ID
  MDN_AGENTS_STAGE2_POLICY_STORE_ID
  MDN_AGENTS_STAGE2_POLICY_DEPLOYMENT_ID
  MDN_AGENTS_POLICY_ROLLOUT_ORCHESTRATION_CONTROLLER_REQUIRED
  MDN_AGENTS_POLICY_ROLLOUT_ORCHESTRATION_CONTROLLER_URL
  MDN_AGENTS_POLICY_ROLLOUT_ORCHESTRATION_CONTROLLER_TOKEN
  RUN_STAGE2_POLICY_DUE_RUN
  MDN_AGENTS_KMS_PROVIDER
  MDN_AGENTS_STAGE2_KMS_BACKEND_ID
  MDN_AGENTS_KMS_KEY_ID
  MDN_AGENTS_KMS_ROTATION_POLICY
  MDN_AGENTS_KMS_VALIDATION_MODE
  MDN_AGENTS_KMS_TIMEOUT_SECONDS
  MDN_AGENTS_KMS_ENDPOINT
  MDN_AGENTS_KMS_TOKEN
  MDN_AGENTS_KMS_RECOVERY_CONTROLLER_REQUIRED
  MDN_AGENTS_KMS_RECOVERY_CONTROLLER_URL
  MDN_AGENTS_KMS_RECOVERY_CONTROLLER_TOKEN
  RUN_STAGE2_SECRET_LIFECYCLE
  MDN_AGENTS_STAGE2_PRODUCTION_CLUSTER_ID
  MDN_AGENTS_STAGE2_WORKER_POOL
  MDN_AGENTS_STAGE2_REMOTE_STATE_CLAIM
  MDN_AGENTS_STAGE2_REMOTE_STATE_BACKEND
  MDN_AGENTS_WORKER_LOAD_VALIDATION_CONTROLLER_REQUIRED
  MDN_AGENTS_WORKER_LOAD_VALIDATION_CONTROLLER_URL
  MDN_AGENTS_WORKER_LOAD_VALIDATION_CONTROLLER_TOKEN
  MDN_AGENTS_REMOTE_COMPUTER_STATE_SYNC_CONTROLLER_REQUIRED
  MDN_AGENTS_REMOTE_COMPUTER_STATE_SYNC_CONTROLLER_URL
  MDN_AGENTS_REMOTE_COMPUTER_STATE_SYNC_CONTROLLER_TOKEN
  MDN_AGENTS_REMOTE_COMPUTER_SIDECAR_REPLACEMENT_ENABLED
  MDN_AGENTS_REMOTE_COMPUTER_SIDECAR_VALIDATION_REQUIRED
  MDN_AGENTS_REMOTE_COMPUTER_SIDECAR_VALIDATION_URL
  MDN_AGENTS_REMOTE_COMPUTER_SIDECAR_VALIDATION_TOKEN
  RUN_STAGE2_REMOTE_SIDECAR_RECOVERY
  MDN_AGENTS_APPROVAL_NOTIFICATION_DEPLOYMENT_CONTROLLER_REQUIRED
  MDN_AGENTS_APPROVAL_NOTIFICATION_DEPLOYMENT_CONTROLLER_URL
  MDN_AGENTS_APPROVAL_NOTIFICATION_DEPLOYMENT_CONTROLLER_TOKEN
  MDN_AGENTS_APPROVAL_NOTIFICATION_OPS_CONTROLLER_REQUIRED
  MDN_AGENTS_APPROVAL_NOTIFICATION_OPS_CONTROLLER_URL
  MDN_AGENTS_APPROVAL_NOTIFICATION_OPS_CONTROLLER_TOKEN
  RUN_STAGE2_APPROVAL_DELIVERY
  MDN_AGENTS_MCP_DEPLOYMENT_CONTROLLER_REQUIRED
  MDN_AGENTS_MCP_DEPLOYMENT_CONTROLLER_URL
  MDN_AGENTS_MCP_DEPLOYMENT_CONTROLLER_TOKEN
  MDN_AGENTS_MCP_ROLLOUT_CONTROLLER_REQUIRED
  MDN_AGENTS_MCP_ROLLOUT_CONTROLLER_URL
  MDN_AGENTS_MCP_ROLLOUT_CONTROLLER_TOKEN
  MDN_AGENTS_MCP_ROLLOUT_ROLLBACK_CONTROLLER_REQUIRED
  MDN_AGENTS_MCP_ROLLOUT_ROLLBACK_CONTROLLER_URL
  MDN_AGENTS_MCP_ROLLOUT_ROLLBACK_CONTROLLER_TOKEN
  RUN_STAGE2_MCP_DUE_RUN
  RUN_STAGE2_MCP_ROLLBACK
  MDN_AGENTS_CODEX_APP_SERVER_URL
  MDN_AGENTS_CODEX_APP_SERVER_DEPLOYMENT_CONTROLLER_REQUIRED
  MDN_AGENTS_CODEX_APP_SERVER_DEPLOYMENT_CONTROLLER_URL
  MDN_AGENTS_CODEX_APP_SERVER_DEPLOYMENT_CONTROLLER_TOKEN
  MDN_AGENTS_CODEX_APP_SERVER_OPS_CONTROLLER_REQUIRED
  MDN_AGENTS_CODEX_APP_SERVER_OPS_CONTROLLER_URL
  MDN_AGENTS_CODEX_APP_SERVER_OPS_CONTROLLER_TOKEN
  RUN_STAGE2_CODEX_STALE_POLL
  MDN_AGENTS_AGENT_RELEASE_CONTROLLER_REQUIRED
  MDN_AGENTS_AGENT_RELEASE_CONTROLLER_URL
  MDN_AGENTS_AGENT_RELEASE_CONTROLLER_TOKEN
  MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_CONTROLLER_REQUIRED
  MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_CONTROLLER_URL
  MDN_AGENTS_AGENT_RELEASE_DEPLOYMENT_CONTROLLER_TOKEN
  MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_CONTROLLER_REQUIRED
  MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_CONTROLLER_URL
  MDN_AGENTS_AGENT_RELEASE_ORCHESTRATION_CONTROLLER_TOKEN
  MDN_AGENTS_AGENT_RELEASE_ROLLBACK_CONTROLLER_REQUIRED
  MDN_AGENTS_AGENT_RELEASE_ROLLBACK_CONTROLLER_URL
  MDN_AGENTS_AGENT_RELEASE_ROLLBACK_CONTROLLER_TOKEN
  RUN_STAGE2_EVAL_RELEASE_AUTOMATION
  RUN_STAGE2_EVAL_RELEASE_ROLLBACK
  MDN_AGENTS_OBSERVABILITY_COLLECTOR_DEPLOYMENT_CONTROLLER_REQUIRED
  MDN_AGENTS_OBSERVABILITY_COLLECTOR_DEPLOYMENT_CONTROLLER_URL
  MDN_AGENTS_OBSERVABILITY_COLLECTOR_DEPLOYMENT_CONTROLLER_TOKEN
  MDN_AGENTS_OBSERVABILITY_COLLECTOR_CLUSTER_CONTROLLER_REQUIRED
  MDN_AGENTS_OBSERVABILITY_COLLECTOR_CLUSTER_CONTROLLER_URL
  MDN_AGENTS_OBSERVABILITY_COLLECTOR_CLUSTER_CONTROLLER_TOKEN
  MDN_AGENTS_OBSERVABILITY_REMEDIATION_CONTROLLER_REQUIRED
  MDN_AGENTS_OBSERVABILITY_REMEDIATION_CONTROLLER_URL
  MDN_AGENTS_OBSERVABILITY_REMEDIATION_CONTROLLER_TOKEN
  RUN_STAGE2_OBSERVABILITY_REMEDIATION
  MDN_AGENTS_SCHEDULER_DEPLOYMENT_CONTROLLER_REQUIRED
  MDN_AGENTS_SCHEDULER_DEPLOYMENT_CONTROLLER_URL
  MDN_AGENTS_SCHEDULER_DEPLOYMENT_CONTROLLER_TOKEN
  MDN_AGENTS_STAGE2_FINANCE_SYSTEM_ID
  MDN_AGENTS_FINANCE_CLOSE_CONTROLLER_REQUIRED
  MDN_AGENTS_FINANCE_CLOSE_CONTROLLER_URL
  MDN_AGENTS_FINANCE_CLOSE_CONTROLLER_TOKEN
  MDN_AGENTS_FINANCE_RECONCILIATION_CONTROLLER_REQUIRED
  MDN_AGENTS_FINANCE_RECONCILIATION_CONTROLLER_URL
  MDN_AGENTS_FINANCE_RECONCILIATION_CONTROLLER_TOKEN
  FINANCE_EXPORT_DELIVERY_OBSERVER_URL
  FINANCE_EXPORT_DELIVERY_OBSERVER_TOKEN
  RUN_STAGE2_FINANCE_CONTROLLERS
  RUN_STAGE2_FINANCE_EXPORT
)

required_job_flags=(
  RUN_STAGE2_PRODUCTION_VALIDATIONS
  RUN_STAGE2_SECRET_LIFECYCLE
  RUN_STAGE2_PROVIDER_ROLLOUT
  RUN_STAGE2_REMOTE_SIDECAR_RECOVERY
  RUN_STAGE2_APPROVAL_DELIVERY
  RUN_STAGE2_CODEX_STALE_POLL
  RUN_STAGE2_EVAL_RELEASE_AUTOMATION
  RUN_STAGE2_OBSERVABILITY_REMEDIATION
  RUN_STAGE2_FINANCE_CONTROLLERS
  VERIFY_STAGE2_VALIDATION_COVERAGE
)

if [[ ! -f "$template" ]]; then
  echo "missing Stage 2 controller env template: $template" >&2
  exit 1
fi

if [[ ! -f "$secret_manifest" ]]; then
  echo "missing Stage 2 controller Secret example: $secret_manifest" >&2
  exit 1
fi

if [[ ! -f "$production_job_manifest" ]]; then
  echo "missing Stage 2 production evidence Job example: $production_job_manifest" >&2
  exit 1
fi

if [[ ! -x "$render_secret_script" ]]; then
  echo "missing executable Stage 2 controller Secret render script: $render_secret_script" >&2
  exit 1
fi

if [[ ! -x "$production_preflight_script" ]]; then
  echo "missing executable Stage 2 production evidence preflight script: $production_preflight_script" >&2
  exit 1
fi

for var in "${required_template_vars[@]}"; do
  if ! grep -q "^${var}=" "$template"; then
    echo "Stage 2 controller env template is missing $var" >&2
    exit 1
  fi
  if ! grep -q "^  ${var}:" "$secret_manifest"; then
    echo "Stage 2 controller Secret example is missing $var" >&2
    exit 1
  fi
done

while IFS= read -r var; do
  if [[ -z "$var" || "$var" == *_TIMEOUT_SECONDS ]]; then
    continue
  fi
  if ! grep -q "^${var}=" "$template"; then
    echo "Stage 2 controller env template is missing source-referenced env $var" >&2
    exit 1
  fi
done < <(grep -Eho 'MDN_AGENTS_[A-Z0-9_]*(CONTROLLER|KMS)[A-Z0-9_]*' "$api_source" | sort -u)

if grep -E '(_TOKEN|_KEY_ID|MDN_AGENTS_STAGE2_TEAM_ID)=.+' "$template" >/dev/null; then
  echo "Stage 2 controller env template must not contain real token, key, or team id values" >&2
  grep -nE '(_TOKEN|_KEY_ID|MDN_AGENTS_STAGE2_TEAM_ID)=.+' "$template" >&2
  exit 1
fi

if grep -E '(_TOKEN|_KEY_ID|MDN_AGENTS_STAGE2_TEAM_ID): "[^"]+"' "$secret_manifest" >/dev/null; then
  echo "Stage 2 controller Secret example must not contain real token, key, or team id values" >&2
  grep -nE '(_TOKEN|_KEY_ID|MDN_AGENTS_STAGE2_TEAM_ID): "[^"]+"' "$secret_manifest" >&2
  exit 1
fi

if grep -q 'MDN_AGENTS_STAGE2_TEAM_ID' "$render_secret_script"; then
  echo "Stage 2 controller Secret render must not require MDN_AGENTS_STAGE2_TEAM_ID now that evidence gates auto-discover teams" >&2
  exit 1
fi

if ! grep -q "MDN_AGENTS_REMOTE_COMPUTER_SIDECAR_REPLACEMENT_ENABLED" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must require sidecar replacement evidence" >&2
  exit 1
fi

if ! grep -q "MDN_AGENTS_STAGE2_WORKER_POOL" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must require an isolated worker pool target identity" >&2
  exit 1
fi

if ! grep -q "MDN_AGENTS_STAGE2_TENANT_RLS_TABLES" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must require expected tenant RLS table coverage" >&2
  exit 1
fi

if ! grep -q "MDN_AGENTS_STAGE2_REMOTE_STATE_CLAIM" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must require a Remote Computer state claim target identity" >&2
  exit 1
fi

if ! grep -q "MDN_AGENTS_STAGE2_REMOTE_STATE_BACKEND" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must require a Remote Computer state backend target" >&2
  exit 1
fi

if ! grep -q "FINANCE_EXPORT_DELIVERY_OBSERVER_URL" "$production_preflight_script" || ! grep -q "FINANCE_EXPORT_DELIVERY_OBSERVER_TOKEN" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must require authenticated finance ERP observer evidence" >&2
  exit 1
fi

if ! grep -q "MDN_AGENTS_KMS_VALIDATION_MODE external" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must require external KMS validation mode" >&2
  exit 1
fi

if ! grep -q "whiskey" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must reject Whiskey pilot targets" >&2
  exit 1
fi

if ! grep -q "looks_production_identity" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must validate target identity values" >&2
  exit 1
fi

if ! grep -q "check_evidence_archive_metadata" "$production_preflight_script" \
  || ! grep -q "MDN_AGENTS_STAGE2_SUPPORT_OWNER" "$production_preflight_script" \
  || ! grep -q "MDN_AGENTS_STAGE2_EVIDENCE_ARCHIVE_URI" "$production_preflight_script" \
  || ! grep -q "MDN_AGENTS_STAGE2_EVIDENCE_ARCHIVE_DIGEST" "$production_preflight_script" \
  || ! grep -q "MDN_AGENTS_STAGE2_EVIDENCE_RETENTION_POLICY" "$production_preflight_script"; then
  echo "Stage 2 production evidence preflight must require support owner and immutable evidence archive metadata" >&2
  exit 1
fi

if ! grep -q "pilot/mock/local target identity" "$render_secret_script"; then
  echo "Stage 2 controller Secret render must reject pilot/mock/local target identity values" >&2
  exit 1
fi

for flag in "${required_job_flags[@]}"; do
  if ! grep -q "name: ${flag}" "$job_manifest"; then
    echo "Stage 2 evidence Job is missing opt-in flag $flag" >&2
    exit 1
  fi
done

if ! grep -q "name: mdn-agents-stage2-controller-env" "$production_job_manifest"; then
  echo "Stage 2 production evidence Job must consume mdn-agents-stage2-controller-env" >&2
  exit 1
fi

if grep -q "name: RUN_STAGE2_PRODUCTION_VALIDATIONS" "$production_job_manifest"; then
  echo "Stage 2 production evidence Job should read validation flags from the Secret, not hard-coded env" >&2
  exit 1
fi

ALLOW_STAGE2_CONTROLLER_PLACEHOLDERS=1 "$render_secret_script" "$template" >/tmp/mdn-agents-stage2-controller-secret-render.yaml

if ! grep -q "name: mdn-agents-stage2-controller-env" /tmp/mdn-agents-stage2-controller-secret-render.yaml; then
  echo "Stage 2 controller Secret render script produced the wrong Secret name" >&2
  exit 1
fi

if ! grep -q "MDN_AGENTS_TENANT_ROUTING_CONTROLLER_URL" /tmp/mdn-agents-stage2-controller-secret-render.yaml; then
  echo "Stage 2 controller Secret render is missing controller env data" >&2
  exit 1
fi

if ! grep -q "MDN_AGENTS_DEV_ADMIN_TOKEN" /tmp/mdn-agents-stage2-controller-secret-render.yaml; then
  echo "Stage 2 controller Secret render is missing API administrative auth" >&2
  exit 1
fi

echo "stage2 controller env template ok"
