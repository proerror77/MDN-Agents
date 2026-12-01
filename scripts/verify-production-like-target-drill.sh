#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

STATIC_ONLY="${STATIC_ONLY:-0}"
EVIDENCE_DIR="${EVIDENCE_DIR:-$ROOT_DIR/.mdn-agents/production-like-target-drill}"
API_BIN="${MDN_AGENTS_API_BIN:-$ROOT_DIR/target/debug/mdn-agents-api}"
POSTGRES_IMAGE="${POSTGRES_IMAGE:-postgres:17}"
VAULT_IMAGE="${VAULT_IMAGE:-hashicorp/vault:1.17}"
OIDC_PROXY_SCRIPT="$ROOT_DIR/scripts/lib/oidc-ingress-drill-proxy.mjs"

PG_CONTAINER=""
VAULT_CONTAINER=""
API_PID=""
WORKER_PID=""
PROXY_PID=""
WORK_DIR=""

fail() {
  echo "production-like target drill failed: $*" >&2
  exit 1
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    fail "missing required command: $1"
  fi
}

random_hex() {
  local bytes="${1:-24}"
  node -e "process.stdout.write(require('node:crypto').randomBytes(${bytes}).toString('hex'))"
}

random_uuid() {
  node -e "process.stdout.write(require('node:crypto').randomUUID())"
}

free_port() {
  node -e "
    const net = require('node:net');
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const port = srv.address().port;
      srv.close(() => process.stdout.write(String(port)));
    });
  "
}

stop_pid() {
  local pid="${1:-}"
  if [[ -z "$pid" ]] || ! kill -0 "$pid" 2>/dev/null; then
    return 0
  fi
  kill "$pid" 2>/dev/null || true
  for _ in $(seq 1 30); do
    if ! kill -0 "$pid" 2>/dev/null; then
      wait "$pid" 2>/dev/null || true
      return 0
    fi
    sleep 0.2
  done
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

cleanup() {
  stop_pid "$WORKER_PID"
  stop_pid "$PROXY_PID"
  stop_pid "$API_PID"
  if [[ -n "$PG_CONTAINER" ]]; then
    docker rm -f "$PG_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [[ -n "$VAULT_CONTAINER" ]]; then
    docker rm -f "$VAULT_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [[ -n "$WORK_DIR" && -d "$WORK_DIR" ]]; then
    rm -rf "$WORK_DIR" || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$EVIDENCE_DIR"
SUMMARY_FILE="$EVIDENCE_DIR/summary.json"

require_cmd bash
require_cmd jq
require_cmd node

bash -n "$0"
node --check "$OIDC_PROXY_SCRIPT"
[[ -x "$ROOT_DIR/scripts/production-deployment-safety-gate.sh" ]] \
  || fail "missing executable scripts/production-deployment-safety-gate.sh"
[[ -x "$ROOT_DIR/scripts/verify-stage2-evidence-k8s-manifests.sh" ]] \
  || fail "missing executable scripts/verify-stage2-evidence-k8s-manifests.sh"

require_cmd kubectl
require_cmd docker

"$ROOT_DIR/scripts/verify-stage2-evidence-k8s-manifests.sh" >/dev/null
K8S_MANIFEST_VERIFY_STATUS="passed"
STATIC_ONLY=1 EVIDENCE_DIR="$EVIDENCE_DIR/production-deployment-safety-gate" \
  "$ROOT_DIR/scripts/production-deployment-safety-gate.sh" >/dev/null
K8S_SAFETY_GATE_STATUS="passed"

if [[ "$STATIC_ONLY" == "1" ]]; then
  jq -n \
    --arg checked_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --arg k8s_safety_gate "$K8S_SAFETY_GATE_STATUS" \
    --arg k8s_manifest_verify "$K8S_MANIFEST_VERIFY_STATUS" \
    '{
      status: "static_ready",
      evidence_class: "static_wiring_only",
      customer_grade: false,
      checked_at: $checked_at,
      static_checks: {
        bash_syntax: "passed",
        oidc_proxy_node_syntax: "passed",
        production_deployment_safety_static_gate: $k8s_safety_gate,
        stage2_evidence_k8s_manifests: $k8s_manifest_verify
      },
      remaining_customer_grade_prerequisites: [
        "live_production_like_drill_execution",
        "managed_multi_node_kubernetes_cluster",
        "external_kms_hsm_auto_unseal_and_rotation",
        "enterprise_idp_sso_federation",
        "siem_otlp_alert_routing",
        "customer_cluster_disaster_recovery_rpo_rto_drill"
      ]
    }' >"$SUMMARY_FILE"
  echo "production-like target drill static check passed ($SUMMARY_FILE)"
  exit 0
fi

require_cmd curl
docker info >/dev/null 2>&1 || fail "Docker daemon is not running"

if [[ ! -x "$API_BIN" ]]; then
  echo "Building mdn-agents-api binary..." >&2
  cargo build -p mdn-agents-api --bin mdn-agents-api --locked >/dev/null
fi
[[ -x "$API_BIN" ]] || fail "mdn-agents-api binary not found at $API_BIN"

WORK_DIR="$(mktemp -d)"
chmod 700 "$WORK_DIR"
WORKSPACE_ROOT="$WORK_DIR/workspaces"
mkdir -p "$WORKSPACE_ROOT"

RUN_SUFFIX="$(date -u +%Y%m%d%H%M%S)-$$"
PG_CONTAINER="mf-pilot-pg-${RUN_SUFFIX}"
VAULT_CONTAINER="mf-pilot-vault-${RUN_SUFFIX}"

PG_PORT="$(free_port)"
VAULT_PORT="$(free_port)"
API_PORT="$(free_port)"

# Independent random credentials (never derived from RUN_SUFFIX, never passed on process CLI argv).
PG_ADMIN_PASS="pgadm-$(random_hex 16)"
PG_APP_PASS="pgapp-$(random_hex 16)"
VAULT_ROOT_TOKEN="vt-$(random_hex 20)"
WORKER_TOKEN="wt-$(random_hex 20)"
VAULT_SECRET_V1="pilot-v1-$(random_hex 16)"
VAULT_SECRET_V2="pilot-v2-$(random_hex 16)"

TENANT_A_ID="$(random_uuid)"
TENANT_B_ID="$(random_uuid)"

# Helpers for zero-argv-secret curl calls via 0600 curlrc files (subshell-scoped umask).
write_bearer_curlrc() {
  local target="$1"
  local token="$2"
  (
    umask 077
    printf 'header = "Authorization: Bearer %s"\n' "$token" >"$target"
  )
  chmod 600 "$target"
}

write_vault_curlrc() {
  local target="$1"
  local token="$2"
  (
    umask 077
    printf 'header = "X-Vault-Token: %s"\n' "$token" >"$target"
  )
  chmod 600 "$target"
}

http_status_and_body() {
  local out_body="$1"
  local curlrc="$2"
  shift 2
  local -a args=(-sS -o "$out_body" -w "%{http_code}")
  if [[ -n "$curlrc" ]]; then
    args+=(-K "$curlrc")
  fi
  curl "${args[@]}" "$@"
}

pg_exec_admin() {
  local db="$1"
  shift
  PGPASSWORD="$PG_ADMIN_PASS" docker exec -i -e PGPASSWORD "$PG_CONTAINER" \
    psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5432 -U mdn-agents -d "$db" "$@"
}

echo "[1/9] Starting disposable Postgres 17 + strict NOBYPASSRLS runtime role..." >&2
POSTGRES_PASSWORD="$PG_ADMIN_PASS" docker run -d --name "$PG_CONTAINER" \
  -e POSTGRES_USER=mdn-agents \
  -e POSTGRES_PASSWORD \
  -e POSTGRES_DB=mdn-agents \
  -p "127.0.0.1:${PG_PORT}:5432" \
  "$POSTGRES_IMAGE" >/dev/null

PG_READY=0
for _ in $(seq 1 60); do
  if docker exec "$PG_CONTAINER" pg_isready -h 127.0.0.1 -p 5432 -U mdn-agents >/dev/null 2>&1 \
    && pg_exec_admin mdn-agents -c "SELECT 1" >/dev/null 2>&1; then
    PG_READY=1
    break
  fi
  sleep 0.5
done
[[ "$PG_READY" == "1" ]] || fail "Postgres 17 did not become ready"

# Provision non-superuser NOBYPASSRLS runtime role so forced RLS is genuinely enforced by Postgres.
# Pass PG_APP_PASS strictly via env + psql \getenv so it never appears on docker/psql CLI argv.
PGPASSWORD="$PG_ADMIN_PASS" PG_APP_PASS="$PG_APP_PASS" docker exec -i -e PGPASSWORD -e PG_APP_PASS "$PG_CONTAINER" \
  psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5432 -U mdn-agents -d mdn-agents >/dev/null <<'SQL'
\getenv app_pass PG_APP_PASS
CREATE ROLE mdn_agents_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD :'app_pass';
GRANT CONNECT ON DATABASE mdn-agents TO mdn_agents_app;
GRANT USAGE ON SCHEMA public TO mdn_agents_app;
ALTER DEFAULT PRIVILEGES FOR ROLE mdn-agents IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO mdn_agents_app;
ALTER DEFAULT PRIVILEGES FOR ROLE mdn-agents IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO mdn_agents_app;
CREATE SCHEMA IF NOT EXISTS generic_demo AUTHORIZATION mdn-agents;
GRANT USAGE ON SCHEMA generic_demo TO mdn_agents_app;
ALTER DEFAULT PRIVILEGES FOR ROLE mdn-agents IN SCHEMA generic_demo
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO mdn_agents_app;
ALTER DEFAULT PRIVILEGES FOR ROLE mdn-agents IN SCHEMA generic_demo
  GRANT USAGE, SELECT ON SEQUENCES TO mdn_agents_app;
SQL

echo "[2/9] Starting disposable HashiCorp Vault 1.17 (KV v2)..." >&2
VAULT_DEV_ROOT_TOKEN_ID="$VAULT_ROOT_TOKEN" docker run -d --name "$VAULT_CONTAINER" \
  -e VAULT_DEV_ROOT_TOKEN_ID \
  -e VAULT_DEV_LISTEN_ADDRESS=0.0.0.0:8200 \
  -p "127.0.0.1:${VAULT_PORT}:8200" \
  "$VAULT_IMAGE" >/dev/null

VAULT_ADDR="http://127.0.0.1:${VAULT_PORT}"
VAULT_CURLRC="$WORK_DIR/vault.curlrc"
write_vault_curlrc "$VAULT_CURLRC" "$VAULT_ROOT_TOKEN"

VAULT_READY=0
for _ in $(seq 1 60); do
  if curl -fsS "$VAULT_ADDR/v1/sys/health" >/dev/null 2>&1; then
    VAULT_READY=1
    break
  fi
  sleep 0.5
done
[[ "$VAULT_READY" == "1" ]] || fail "HashiCorp Vault did not become ready"

PRIMARY_APP_DB_URL="postgres://mdn_agents_app:${PG_APP_PASS}@127.0.0.1:${PG_PORT}/mdn-agents"
PRIMARY_MIGRATION_DB_URL="postgres://mdn-agents:${PG_ADMIN_PASS}@127.0.0.1:${PG_PORT}/mdn-agents"
API_BASE="http://127.0.0.1:${API_PORT}"

start_api() {
  local app_db_url="$1"
  local mig_db_url="$2"
  local log_file="$3"
  (
    _mf_path="$PATH"
    _mf_home="$HOME"
    _mf_addr="127.0.0.1:${API_PORT}"
    _mf_tenant="$TENANT_A_ID"
    _mf_mig_dir="$ROOT_DIR/db/migrations"
    _mf_ws="$WORKSPACE_ROOT"
    _mf_vaddr="$VAULT_ADDR"
    _mf_vtok="$VAULT_ROOT_TOKEN"
    _mf_adb="$app_db_url"
    _mf_mdb="$mig_db_url"
    _mf_bin="$API_BIN"
    while IFS= read -r _mf_var; do
      case "$_mf_var" in
        PATH|HOME|_mf_*) ;;
        *) unset "$_mf_var" 2>/dev/null || true ;;
      esac
    done < <(compgen -e)
    export PATH="$_mf_path" \
      HOME="$_mf_home" \
      MDN_AGENTS_ADDR="$_mf_addr" \
      MDN_AGENTS_PROCESS_ROLE=api \
      MDN_AGENTS_EXECUTION_WORKER=queue \
      MDN_AGENTS_INSECURE_DEV_AUTH=false \
      MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT=1 \
      MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID=1 \
      MDN_AGENTS_TENANT_ROUTING_MODE=tenant_routed \
      MDN_AGENTS_TENANT_ID="$_mf_tenant" \
      MDN_AGENTS_MIGRATIONS_DIR="$_mf_mig_dir" \
      MDN_AGENTS_WORKSPACE_ROOT="$_mf_ws" \
      MDN_AGENTS_ALLOW_HOST_SHELL_EXEC=0 \
      MDN_AGENTS_SECRET_PROVIDER=vault \
      MDN_AGENTS_VAULT_ADDR="$_mf_vaddr" \
      MDN_AGENTS_VAULT_MOUNT=secret \
      MDN_AGENTS_VAULT_TOKEN="$_mf_vtok" \
      DATABASE_URL="$_mf_adb" \
      MDN_AGENTS_MIGRATION_DATABASE_URL="$_mf_mdb"
    exec "$_mf_bin"
  ) >"$log_file" 2>&1 &
  API_PID="$!"
  local ok=0
  local last_code="000"
  for _ in $(seq 1 120); do
    last_code="$(curl -sS -o /dev/null -w "%{http_code}" -H "x-mdn-agents-tenant-id: $TENANT_A_ID" "$API_BASE/healthz" 2>/dev/null || echo "000")"
    if [[ "$last_code" == "200" ]]; then
      ok=1
      break
    fi
    if ! kill -0 "$API_PID" 2>/dev/null; then
      echo "mdn-agents-api exited early:" >&2
      cat "$log_file" >&2
      fail "mdn-agents-api startup failed"
    fi
    sleep 0.25
  done
  if [[ "$ok" != "1" ]]; then
    echo "mdn-agents-api last /healthz status: $last_code" >&2
    cat "$log_file" >&2
    fail "mdn-agents-api did not pass /healthz"
  fi
  local unrouted_code
  unrouted_code="$(curl -sS -o /dev/null -w "%{http_code}" "$API_BASE/healthz")"
  [[ "$unrouted_code" == "403" ]] || fail "expected fail-closed 403 on unrouted /healthz in tenant_routed mode, got $unrouted_code"
}

start_worker() {
  local worker_id="$1"
  local app_db_url="$2"
  local log_file="$3"
  (
    _mf_path="$PATH"
    _mf_home="$HOME"
    _mf_wid="$worker_id"
    _mf_tenant="$TENANT_A_ID"
    _mf_mig_dir="$ROOT_DIR/db/migrations"
    _mf_ws="$WORKSPACE_ROOT"
    _mf_wtok="$WORKER_TOKEN"
    _mf_vaddr="$VAULT_ADDR"
    _mf_vtok="$VAULT_ROOT_TOKEN"
    _mf_adb="$app_db_url"
    _mf_bin="$API_BIN"
    while IFS= read -r _mf_var; do
      case "$_mf_var" in
        PATH|HOME|_mf_*) ;;
        *) unset "$_mf_var" 2>/dev/null || true ;;
      esac
    done < <(compgen -e)
    export PATH="$_mf_path" \
      HOME="$_mf_home" \
      MDN_AGENTS_PROCESS_ROLE=worker \
      MDN_AGENTS_EXECUTION_WORKER=queue \
      MDN_AGENTS_INSECURE_DEV_AUTH=false \
      MDN_AGENTS_TENANT_ROUTING_MODE=single_runtime_tenant \
      MDN_AGENTS_TENANT_ID="$_mf_tenant" \
      MDN_AGENTS_MIGRATIONS_DIR="$_mf_mig_dir" \
      MDN_AGENTS_WORKSPACE_ROOT="$_mf_ws" \
      MDN_AGENTS_ALLOW_HOST_SHELL_EXEC=0 \
      MDN_AGENTS_WORKER_TOKEN="$_mf_wtok" \
      MDN_AGENTS_SECRET_PROVIDER=vault \
      MDN_AGENTS_VAULT_ADDR="$_mf_vaddr" \
      MDN_AGENTS_VAULT_MOUNT=secret \
      MDN_AGENTS_VAULT_TOKEN="$_mf_vtok" \
      WORKER_ID="$_mf_wid" \
      POLL_INTERVAL_SECONDS=0.5 \
      DATABASE_URL="$_mf_adb"
    exec "$_mf_bin"
  ) >"$log_file" 2>&1 &
  WORKER_PID="$!"
  sleep 0.8
  if ! kill -0 "$WORKER_PID" 2>/dev/null; then
    echo "external worker $worker_id exited early:" >&2
    cat "$log_file" >&2
    fail "external worker startup failed"
  fi
}

echo "[3/9] Booting mdn-agents-api (API role, queue worker mode, OIDC trusted ingress, tenant_routed)..." >&2
start_api "$PRIMARY_APP_DB_URL" "$PRIMARY_MIGRATION_DB_URL" "$WORK_DIR/api-primary.log"

# Seed Tenant A & Tenant B plus Postgres RBAC memberships (strictly no x-mdn-agents-roles).
pg_exec_admin mdn-agents \
  -v tenant_a="$TENANT_A_ID" \
  -v tenant_b="$TENANT_B_ID" >/dev/null <<'SQL'
INSERT INTO tenants (id, name, slug) VALUES
  (:'tenant_a', 'Pilot Tenant A', 'pilot-tenant-a'),
  (:'tenant_b', 'Pilot Tenant B', 'pilot-tenant-b')
ON CONFLICT (id) DO NOTHING;

INSERT INTO memberships (tenant_id, user_id, role) VALUES
  (:'tenant_a', 'oidc-admin-a', 'admin'),
  (:'tenant_a', 'oidc-operator-a', 'operator'),
  (:'tenant_b', 'oidc-admin-b', 'admin');
SQL

echo "[4/9] Booting RS256 OIDC IdP + verifying identity ingress proxy and running auth/RBAC probes..." >&2
MINT_SPEC="$WORK_DIR/mint-spec.json"
TOKENS_FILE="$WORK_DIR/tokens.json"
PROXY_READY_FILE="$WORK_DIR/proxy-ready.json"
(
  umask 077
  jq -n \
    --arg ta "$TENANT_A_ID" \
    --arg tb "$TENANT_B_ID" \
    '{
      admin_a:     { sub: "oidc-admin-a",    tenant_id: $ta },
      operator_a:  { sub: "oidc-operator-a", tenant_id: $ta },
      unknown_a:   { sub: "oidc-unknown-a",  tenant_id: $ta },
      admin_b:     { sub: "oidc-admin-b",    tenant_id: $tb },
      bad_sig_a:   { sub: "oidc-admin-a",    tenant_id: $ta, tamperSignature: true },
      expired_a:   { sub: "oidc-admin-a",    tenant_id: $ta, expired: true },
      wrong_aud_a: { sub: "oidc-admin-a",    tenant_id: $ta, wrongAudience: true }
    }' >"$MINT_SPEC"
)
chmod 600 "$MINT_SPEC"

node "$OIDC_PROXY_SCRIPT" \
  --upstream-url "$API_BASE" \
  --listen-port 0 \
  --audience "mdn-agents-pilot-api" \
  --mint-spec-file "$MINT_SPEC" \
  --tokens-file "$TOKENS_FILE" \
  --ready-file "$PROXY_READY_FILE" >"$WORK_DIR/oidc-proxy.log" 2>&1 &
PROXY_PID="$!"

PROXY_READY=0
for _ in $(seq 1 60); do
  if [[ -s "$PROXY_READY_FILE" && -s "$TOKENS_FILE" ]]; then
    PROXY_READY=1
    break
  fi
  if ! kill -0 "$PROXY_PID" 2>/dev/null; then
    cat "$WORK_DIR/oidc-proxy.log" >&2
    fail "OIDC ingress proxy exited early"
  fi
  sleep 0.2
done
[[ "$PROXY_READY" == "1" ]] || fail "OIDC ingress proxy did not become ready"

PROXY_BASE="$(jq -r '.base_url' "$PROXY_READY_FILE")"
OIDC_KID="$(jq -r '.kid' "$PROXY_READY_FILE")"

# Verify OIDC discovery & JWKS endpoints.
DISCOVERY_JSON="$(curl -fsS "$PROXY_BASE/.well-known/openid-configuration")"
JWKS_JSON="$(curl -fsS "$PROXY_BASE/jwks.json")"
jq -e --arg kid "$OIDC_KID" '.keys[0].alg == "RS256" and .keys[0].kid == $kid and .keys[0].kty == "RSA"' <<<"$JWKS_JSON" >/dev/null \
  || fail "JWKS endpoint did not expose expected RS256 public key"
jq -e '.id_token_signing_alg_values_supported | index("RS256") != null' <<<"$DISCOVERY_JSON" >/dev/null \
  || fail "OIDC discovery document missing RS256"

for tok_name in admin_a operator_a unknown_a admin_b bad_sig_a expired_a wrong_aud_a; do
  tok_val="$(jq -r --arg k "$tok_name" '.[$k]' "$TOKENS_FILE")"
  [[ -n "$tok_val" && "$tok_val" != "null" ]] || fail "missing minted token $tok_name"
  write_bearer_curlrc "$WORK_DIR/curlrc-${tok_name}" "$tok_val"
done
ADMIN_A_RC="$WORK_DIR/curlrc-admin_a"
OP_A_RC="$WORK_DIR/curlrc-operator_a"
UNKNOWN_A_RC="$WORK_DIR/curlrc-unknown_a"
ADMIN_B_RC="$WORK_DIR/curlrc-admin_b"
BAD_SIG_RC="$WORK_DIR/curlrc-bad_sig_a"
EXPIRED_RC="$WORK_DIR/curlrc-expired_a"
WRONG_AUD_RC="$WORK_DIR/curlrc-wrong_aud_a"

PROBE_BODY="$WORK_DIR/probe.json"
assert_http() {
  local label="$1"
  local expected="$2"
  local actual="$3"
  if [[ "$actual" != "$expected" ]]; then
    echo "probe '$label' expected HTTP $expected, got $actual:" >&2
    cat "$PROBE_BODY" >&2 || true
    fail "probe '$label' failed"
  fi
}

# Negative OIDC & RBAC probes (asserting exact cryptographic rejection reasons & orthogonal header stripping).
assert_http "missing_jwt" "401" "$(http_status_and_body "$PROBE_BODY" "" "$PROXY_BASE/api/sessions")"
jq -e '.error == "missing or malformed bearer jwt"' "$PROBE_BODY" >/dev/null \
  || { cat "$PROBE_BODY" >&2; fail "missing_jwt returned unexpected error reason"; }

assert_http "bad_sig_jwt" "401" "$(http_status_and_body "$PROBE_BODY" "$BAD_SIG_RC" "$PROXY_BASE/api/sessions")"
jq -e '.error == "oidc jwt rejected: invalid rs256 signature"' "$PROBE_BODY" >/dev/null \
  || { cat "$PROBE_BODY" >&2; fail "bad_sig_jwt returned unexpected error reason"; }

assert_http "expired_jwt" "401" "$(http_status_and_body "$PROBE_BODY" "$EXPIRED_RC" "$PROXY_BASE/api/sessions")"
jq -e '.error == "oidc jwt rejected: token expired"' "$PROBE_BODY" >/dev/null \
  || { cat "$PROBE_BODY" >&2; fail "expired_jwt returned unexpected error reason"; }

assert_http "wrong_aud_jwt" "401" "$(http_status_and_body "$PROBE_BODY" "$WRONG_AUD_RC" "$PROXY_BASE/api/sessions")"
jq -e '.error == "oidc jwt rejected: audience mismatch"' "$PROBE_BODY" >/dev/null \
  || { cat "$PROBE_BODY" >&2; fail "wrong_aud_jwt returned unexpected error reason"; }

assert_http "unknown_subject_no_membership" "403" "$(http_status_and_body "$PROBE_BODY" "$UNKNOWN_A_RC" "$PROXY_BASE/api/sessions")"
assert_http "operator_blocked_from_admin_policy" "403" "$(http_status_and_body "$PROBE_BODY" "$OP_A_RC" "$PROXY_BASE/api/policy/runtime")"
assert_http "direct_spoofed_roles_header_blocked" "403" "$(
  curl -sS -o "$PROBE_BODY" -w "%{http_code}" \
    -H "x-mdn-agents-subject: oidc-operator-a" \
    -H "x-mdn-agents-tenant-id: $TENANT_A_ID" \
    -H "x-mdn-agents-roles: admin" \
    "$API_BASE/api/policy/runtime"
)"
assert_http "direct_unauthenticated_no_subject" "401" "$(
  curl -sS -o "$PROBE_BODY" -w "%{http_code}" \
    -H "x-mdn-agents-tenant-id: $TENANT_A_ID" \
    "$API_BASE/api/sessions"
)"
# Positive header-stripping proof: valid Admin A JWT with spoofed subject/tenant/roles MUST still return 200
# (fails with 403 if ANY of x-mdn-agents-subject, x-mdn-agents-tenant-id, or x-mdn-agents-roles leaks upstream).
assert_http "proxy_strips_spoofed_headers_positive" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -H "x-mdn-agents-subject: oidc-unknown-a" \
    -H "x-mdn-agents-tenant-id: $TENANT_B_ID" \
    -H "x-mdn-agents-roles: admin" \
    "$PROXY_BASE/api/policy/runtime"
)"
# Negative escalation proof: valid Operator A JWT with ONLY spoofed x-mdn-agents-subject MUST remain 403.
assert_http "proxy_blocks_operator_subject_spoof" "403" "$(
  http_status_and_body "$PROBE_BODY" "$OP_A_RC" \
    -H "x-mdn-agents-subject: oidc-admin-a" \
    "$PROXY_BASE/api/policy/runtime"
)"
assert_http "oidc_admin_a_authorized" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/policy/runtime")"

# Verify live API readback confirms queue-backed execution worker mode & durable Postgres queue backend.
assert_http "worker_readiness_queue_mode" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/execution-jobs/worker-readiness")"
jq -e '.worker_mode.mode == "queue" and .worker_mode.external_worker_required == true and .worker_mode.api_inline_execution == false and .queue_backend.kind == "postgres" and .queue_backend.durable == true' "$PROBE_BODY" >/dev/null \
  || { cat "$PROBE_BODY" >&2; fail "worker-readiness did not confirm queue worker mode with durable postgres backend"; }

echo "[5/9] Verifying live HashiCorp Vault KV v2 health, secret creation, rotation, and redaction..." >&2
assert_http "vault_health" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/vault/health")"
jq -e '.provider_kind == "vault" and .healthy == true' "$PROBE_BODY" >/dev/null \
  || { cat "$PROBE_BODY" >&2; fail "Vault health check did not report healthy vault provider"; }

SECRET_CREATE_FILE="$WORK_DIR/secret-create.json"
(
  umask 077
  SECRET_VAL="$VAULT_SECRET_V1" jq -n '{
    name: "pilot-drill-credential",
    path: "pilot/drill-credential",
    key: "api_key",
    scope_type: "tenant",
    value: env.SECRET_VAL
  }' >"$SECRET_CREATE_FILE"
)
chmod 600 "$SECRET_CREATE_FILE"
assert_http "vault_secret_create" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST -H 'content-type: application/json' \
    --data-binary @"$SECRET_CREATE_FILE" \
    "$PROXY_BASE/api/vault/secrets"
)"
SECRET_ID="$(jq -r '.id' "$PROBE_BODY")"
SECRET_V1="$(jq -r '.version' "$PROBE_BODY")"
[[ "$SECRET_V1" == "1" ]] || fail "expected initial secret version 1, got $SECRET_V1"
SECRET_VAL="$VAULT_SECRET_V1" node -e 'const fs=require("node:fs"); if (fs.readFileSync(process.argv[1],"utf8").includes(process.env.SECRET_VAL)) process.exit(1);' "$PROBE_BODY" \
  || fail "plaintext v1 secret leaked in create response"

SECRET_ROTATE_FILE="$WORK_DIR/secret-rotate.json"
(
  umask 077
  SECRET_VAL="$VAULT_SECRET_V2" jq -n '{
    path: "pilot/drill-credential",
    key: "api_key",
    value: env.SECRET_VAL
  }' >"$SECRET_ROTATE_FILE"
)
chmod 600 "$SECRET_ROTATE_FILE"
assert_http "vault_secret_rotate" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST -H 'content-type: application/json' \
    --data-binary @"$SECRET_ROTATE_FILE" \
    "$PROXY_BASE/api/vault/secrets/${SECRET_ID}/rotate"
)"
SECRET_V2="$(jq -r '.version' "$PROBE_BODY")"
[[ "$SECRET_V2" == "2" ]] || fail "expected rotated secret version 2, got $SECRET_V2"
SECRET_VAL="$VAULT_SECRET_V2" node -e 'const fs=require("node:fs"); if (fs.readFileSync(process.argv[1],"utf8").includes(process.env.SECRET_VAL)) process.exit(1);' "$PROBE_BODY" \
  || fail "plaintext v2 secret leaked in rotate response"

# Verify Vault KV v2 itself recorded version 2 and stored the rotated value (zero argv secrets).
VAULT_KV_CHECK_FILE="$WORK_DIR/vault-kv-check.json"
(
  umask 077
  curl -fsS -K "$VAULT_CURLRC" "$VAULT_ADDR/v1/secret/data/pilot/drill-credential" >"$VAULT_KV_CHECK_FILE"
)
chmod 600 "$VAULT_KV_CHECK_FILE"
EXPECTED_SECRET="$VAULT_SECRET_V2" jq -e '.data.metadata.version == 2 and .data.data.api_key == env.EXPECTED_SECRET' "$VAULT_KV_CHECK_FILE" >/dev/null \
  || fail "Vault KV v2 did not persist rotated version 2"

echo "[6/9] Creating Tenant A durable policy revision, semantic object, session, context packet + proving Tenant B RLS isolation..." >&2
assert_http "get_policy" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/policy")"
POLICY_CREATE_PAYLOAD="$(jq '{
  name: "pilot-hardened-policy-v1",
  body: (. | .blocked_tools = ((.blocked_tools // []) + ["pilot.forbidden.tool"] | unique))
}' "$PROBE_BODY")"
assert_http "create_policy_rev" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST -H 'content-type: application/json' \
    --data-binary "$POLICY_CREATE_PAYLOAD" \
    "$PROXY_BASE/api/policy/revisions"
)"
POLICY_REV_ID="$(jq -r '.id' "$PROBE_BODY")"
assert_http "gate_policy_rev" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST -H 'content-type: application/json' \
    -d '{"rollout_percent":100}' \
    "$PROXY_BASE/api/policy/revisions/${POLICY_REV_ID}/gate"
)"
assert_http "activate_policy_rev" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST \
    "$PROXY_BASE/api/policy/revisions/${POLICY_REV_ID}/activate"
)"
assert_http "policy_runtime_active" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/policy/runtime")"
jq -e --arg rev "$POLICY_REV_ID" '.active_revision_id == $rev' "$PROBE_BODY" >/dev/null \
  || fail "policy runtime did not persist active_revision_id"

assert_http "create_semantic_object" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST -H 'content-type: application/json' \
    -d '{"object_type":"runbook","object_key":"pilot-dr-runbook","title":"Pilot DR Runbook","summary":"Production-like backup and worker recovery evidence","source_uri":"runbook://pilot/dr","content":{"owner":"ops"},"semantic_scopes":{"domain_scope":"operations"}}' \
    "$PROXY_BASE/api/semantic-objects"
)"
SEMANTIC_OBJECT_ID="$(jq -r '.id' "$PROBE_BODY")"

assert_http "create_agent_a" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST -H 'content-type: application/json' \
    -d '{"name":"Pilot Queue Agent","kind":"worker","provider":"mock","model":"mock-1","tools":["file.read","sql.get_schema","sql.query","shell.exec"],"system_prompt":"Production-like queue worker drill agent"}' \
    "$PROXY_BASE/api/agents"
)"
AGENT_A_ID="$(jq -r '.id' "$PROBE_BODY")"

assert_http "create_session_a" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST -H 'content-type: application/json' \
    -d "$(jq -n --arg aid "$AGENT_A_ID" '{agent_id:$aid,title:"Pilot Queue Worker Session"}')" \
    "$PROXY_BASE/api/sessions"
)"
SESSION_A_ID="$(jq -r '.id' "$PROBE_BODY")"

assert_http "create_context_packet_a" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST \
    "$PROXY_BASE/api/sessions/${SESSION_A_ID}/context-packet"
)"
CONTEXT_PACKET_A_ID="$(jq -r '.id' "$PROBE_BODY")"

# Tenant B RLS isolation assertions (real NOBYPASSRLS enforcement in Postgres 17).
assert_http "tenant_b_sessions" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_B_RC" "$PROXY_BASE/api/sessions")"
jq -e 'length == 0' "$PROBE_BODY" >/dev/null || fail "Tenant B saw Tenant A sessions (RLS breach)"
assert_http "tenant_b_semantic" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_B_RC" "$PROXY_BASE/api/semantic-objects")"
jq -e 'length == 0' "$PROBE_BODY" >/dev/null || fail "Tenant B saw Tenant A semantic objects (RLS breach)"
assert_http "tenant_b_secrets" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_B_RC" "$PROXY_BASE/api/vault/secrets")"
jq -e 'length == 0' "$PROBE_BODY" >/dev/null || fail "Tenant B saw Tenant A Vault secret records (RLS breach)"
assert_http "tenant_b_policy_runtime" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_B_RC" "$PROXY_BASE/api/policy/runtime")"
jq -e '.active_revision_id == null' "$PROBE_BODY" >/dev/null || fail "Tenant B saw Tenant A active policy revision (RLS breach)"

echo "[7/9] Exercising separate external queue worker (worker-1 -> stop -> enqueue -> worker-2 resume + SSE replay)..." >&2
assert_http "enqueue_user_msg_1" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST -H 'content-type: application/json' \
    -d '{"events":[{"type":"user.message","payload":{"message":"Run initial diagnostics and await approval"}}]}' \
    "$PROXY_BASE/api/sessions/${SESSION_A_ID}/events"
)"

# Verify API queued the job without inline execution.
assert_http "check_queued_job" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/session-loop-jobs")"
QUEUED_BEFORE_WORKER="$(jq --arg sid "$SESSION_A_ID" '[.[] | select(.session_id == $sid and .status == "queued")] | length' "$PROBE_BODY")"
[[ "$QUEUED_BEFORE_WORKER" -ge 1 ]] || fail "expected at least 1 queued session_loop_job before external worker starts"

start_worker "pilot-worker-1" "$PRIMARY_APP_DB_URL" "$WORK_DIR/worker-1.log"

# Wait for worker-1 to process turn 1 and create pending shell.exec approval.
APPROVAL_ID=""
for _ in $(seq 1 60); do
  assert_http "poll_approvals" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/approvals")"
  APPROVAL_ID="$(jq -r --arg sid "$SESSION_A_ID" '[.[] | select(.session_id == $sid and .status == "pending")][0].id // empty' "$PROBE_BODY")"
  if [[ -n "$APPROVAL_ID" ]]; then
    break
  fi
  sleep 0.5
done
[[ -n "$APPROVAL_ID" ]] || { cat "$WORK_DIR/worker-1.log" >&2; fail "worker-1 did not process turn 1 and produce pending approval"; }

# Confirm worker-1 completed loop job #1 and record its processed cursor high-water mark.
JOB1_DONE=0
JOB1_PROCESSED_SEQ=0
for _ in $(seq 1 40); do
  assert_http "poll_jobs_1" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/session-loop-jobs")"
  if jq -e --arg sid "$SESSION_A_ID" 'any(.[]; .session_id == $sid and .status == "completed" and .worker_id == "pilot-worker-1" and (.processed_event_seq // 0) >= 1)' "$PROBE_BODY" >/dev/null; then
    JOB1_PROCESSED_SEQ="$(jq -r --arg sid "$SESSION_A_ID" '[.[] | select(.session_id == $sid and .status == "completed" and .worker_id == "pilot-worker-1") | (.processed_event_seq // 0)] | max' "$PROBE_BODY")"
    JOB1_DONE=1
    break
  fi
  sleep 0.25
done
[[ "$JOB1_DONE" == "1" ]] || { cat "$WORK_DIR/worker-1.log" >&2; fail "worker-1 did not complete session_loop_job #1 as pilot-worker-1"; }

# Simulate worker pod crash / termination BEFORE enqueuing the next continuation work.
stop_pid "$WORKER_PID"
WORKER_PID=""

# Reject the pending approval while NO worker is running -> API queues continuation job #2.
assert_http "reject_approval" "200" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST \
    "$PROXY_BASE/api/approvals/${APPROVAL_ID}/reject"
)"

# Verify continuation job #2 is queued in Postgres while worker is down and capture its exact ID.
assert_http "check_queued_resume_job" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/session-loop-jobs")"
RESUME_JOB_ID="$(jq -r --arg sid "$SESSION_A_ID" '[.[] | select(.session_id == $sid and .status == "queued")][0].id // empty' "$PROBE_BODY")"
[[ -n "$RESUME_JOB_ID" ]] || fail "expected queued continuation session_loop_job while worker was down"

# Prove MDN_AGENTS_PROCESS_ROLE=api blocks direct HTTP execution of queued session-loop jobs.
assert_http "api_role_blocks_http_job_run" "403" "$(
  http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" \
    -X POST \
    "$PROXY_BASE/api/session-loop-jobs/${RESUME_JOB_ID}/run"
)"

# Start brand-new replacement external worker #2 and verify it claims & completes RESUME_JOB_ID with cursor advancement.
start_worker "pilot-worker-2" "$PRIMARY_APP_DB_URL" "$WORK_DIR/worker-2.log"

JOB2_DONE=0
JOB2_PROCESSED_SEQ=0
for _ in $(seq 1 60); do
  assert_http "poll_jobs_2" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/session-loop-jobs")"
  if jq -e --arg jid "$RESUME_JOB_ID" --argjson seq1 "$JOB1_PROCESSED_SEQ" 'any(.[]; .id == $jid and .status == "completed" and .worker_id == "pilot-worker-2" and (.processed_event_seq // 0) > $seq1)' "$PROBE_BODY" >/dev/null; then
    JOB2_PROCESSED_SEQ="$(jq -r --arg jid "$RESUME_JOB_ID" '.[] | select(.id == $jid) | (.processed_event_seq // 0)' "$PROBE_BODY")"
    JOB2_DONE=1
    break
  fi
  sleep 0.5
done
[[ "$JOB2_DONE" == "1" ]] || {
  echo "JOB1_PROCESSED_SEQ=$JOB1_PROCESSED_SEQ RESUME_JOB_ID=$RESUME_JOB_ID" >&2
  echo "session_loop_jobs snapshot:" >&2
  cat "$PROBE_BODY" >&2
  echo "" >&2
  echo "worker-2.log:" >&2
  cat "$WORK_DIR/worker-2.log" >&2
  fail "replacement worker-2 did not complete resumed session_loop_job $RESUME_JOB_ID with advanced cursor"
}

# Quiesce worker-2 BEFORE snapshotting pre-backup counts and taking pg_dump (eliminates event-count race).
stop_pid "$WORKER_PID"
WORKER_PID=""

# Capture pre-backup durable counts & verify SSE replay through RS256 OIDC ingress (?after_seq=1 and Last-Event-ID).
assert_http "pre_backup_events" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/sessions/${SESSION_A_ID}/events")"
PRE_BACKUP_EVENT_COUNT="$(jq 'length' "$PROBE_BODY")"
[[ "$PRE_BACKUP_EVENT_COUNT" -ge 4 ]] || fail "expected >= 4 durable session events, got $PRE_BACKUP_EVENT_COUNT"

SSE_OUT="$WORK_DIR/sse-replay.txt"
SSE_HDR="$WORK_DIR/sse-replay.hdr"
curl -sS -N --max-time 3 -D "$SSE_HDR" -K "$ADMIN_A_RC" "$PROXY_BASE/api/sessions/${SESSION_A_ID}/stream?after_seq=1" >"$SSE_OUT" 2>/dev/null || true
grep -Eq '^HTTP/1\.[01] 200' "$SSE_HDR" || { cat "$SSE_HDR" >&2; fail "SSE replay with ?after_seq=1 did not return HTTP 200"; }
grep -Eiq '^content-type:[[:space:]]*text/event-stream' "$SSE_HDR" || { cat "$SSE_HDR" >&2; fail "SSE replay with ?after_seq=1 missing text/event-stream content-type"; }
grep -Eq '^id: ([2-9]|[1-9][0-9]+)$' "$SSE_OUT" || { cat "$SSE_OUT" >&2; fail "SSE replay with ?after_seq=1 did not return replayed event ids >= 2"; }
if grep -Eq '^id: 1$' "$SSE_OUT"; then
  fail "SSE replay with ?after_seq=1 unexpectedly replayed seq 1"
fi

SSE_HEADER_OUT="$WORK_DIR/sse-replay-header.txt"
SSE_HEADER_HDR="$WORK_DIR/sse-replay-header.hdr"
curl -sS -N --max-time 3 -D "$SSE_HEADER_HDR" -K "$ADMIN_A_RC" -H "Last-Event-ID: 1" "$PROXY_BASE/api/sessions/${SESSION_A_ID}/stream" >"$SSE_HEADER_OUT" 2>/dev/null || true
grep -Eq '^HTTP/1\.[01] 200' "$SSE_HEADER_HDR" || { cat "$SSE_HEADER_HDR" >&2; fail "SSE replay with Last-Event-ID: 1 did not return HTTP 200"; }
grep -Eiq '^content-type:[[:space:]]*text/event-stream' "$SSE_HEADER_HDR" || { cat "$SSE_HEADER_HDR" >&2; fail "SSE replay with Last-Event-ID: 1 missing text/event-stream content-type"; }
grep -Eq '^id: ([2-9]|[1-9][0-9]+)$' "$SSE_HEADER_OUT" || { cat "$SSE_HEADER_OUT" >&2; fail "SSE replay with Last-Event-ID: 1 did not return replayed event ids >= 2"; }
if grep -Eq '^id: 1$' "$SSE_HEADER_OUT"; then
  fail "SSE replay with Last-Event-ID: 1 unexpectedly replayed seq 1"
fi

assert_http "pre_backup_audits" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/audit-logs")"
PRE_BACKUP_AUDIT_COUNT="$(jq 'length' "$PROBE_BODY")"
[[ "$PRE_BACKUP_AUDIT_COUNT" -ge 2 ]] || fail "expected >= 2 audit logs before backup"

echo "[8/9] Running real Postgres 17 pg_dump -> restore into clean DB -> reboot API -> verify 100% readback parity..." >&2

BACKUP_SQL="$WORK_DIR/mdn-agents-backup.sql"
PGPASSWORD="$PG_ADMIN_PASS" docker exec -e PGPASSWORD "$PG_CONTAINER" \
  pg_dump -h 127.0.0.1 -p 5432 -U mdn-agents -d mdn-agents >"$BACKUP_SQL"
BACKUP_BYTES="$(wc -c <"$BACKUP_SQL" | tr -d ' ')"
[[ "$BACKUP_BYTES" -gt 1024 ]] || fail "pg_dump output unexpectedly small (${BACKUP_BYTES} bytes)"
BACKUP_SHA256="$(node -e "const fs=require('node:fs'),c=require('node:crypto');process.stdout.write(c.createHash('sha256').update(fs.readFileSync(process.argv[1])).digest('hex'))" "$BACKUP_SQL")"

pg_exec_admin postgres -c "CREATE DATABASE mdn_agents_restored OWNER mdn-agents;" >/dev/null
pg_exec_admin mdn_agents_restored <"$BACKUP_SQL" >/dev/null
pg_exec_admin mdn_agents_restored >/dev/null <<'SQL'
GRANT CONNECT ON DATABASE mdn_agents_restored TO mdn_agents_app;
GRANT USAGE ON SCHEMA public TO mdn_agents_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO mdn_agents_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO mdn_agents_app;
ALTER DEFAULT PRIVILEGES FOR ROLE mdn-agents IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO mdn_agents_app;
ALTER DEFAULT PRIVILEGES FOR ROLE mdn-agents IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO mdn_agents_app;
GRANT USAGE ON SCHEMA generic_demo TO mdn_agents_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA generic_demo TO mdn_agents_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA generic_demo TO mdn_agents_app;
ALTER DEFAULT PRIVILEGES FOR ROLE mdn-agents IN SCHEMA generic_demo
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO mdn_agents_app;
ALTER DEFAULT PRIVILEGES FOR ROLE mdn-agents IN SCHEMA generic_demo
  GRANT USAGE, SELECT ON SEQUENCES TO mdn_agents_app;
SQL

# Stop primary API and boot a fresh mdn-agents-api pointed strictly at mdn_agents_restored (same port behind running RS256 OIDC proxy!).
stop_pid "$API_PID"
API_PID=""

RESTORED_APP_DB_URL="postgres://mdn_agents_app:${PG_APP_PASS}@127.0.0.1:${PG_PORT}/mdn_agents_restored"
RESTORED_MIGRATION_DB_URL="postgres://mdn-agents:${PG_ADMIN_PASS}@127.0.0.1:${PG_PORT}/mdn_agents_restored"
start_api "$RESTORED_APP_DB_URL" "$RESTORED_MIGRATION_DB_URL" "$WORK_DIR/api-restored.log"

# Verify ALL durable state survived pg_dump/restore intact via RS256 OIDC Admin A & Tenant B RLS!
assert_http "restored_sessions" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/sessions")"
jq -e --arg sid "$SESSION_A_ID" 'any(.[]; .id == $sid)' "$PROBE_BODY" >/dev/null || fail "session missing after restore"

assert_http "restored_events" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/sessions/${SESSION_A_ID}/events")"
RESTORED_EVENT_COUNT="$(jq 'length' "$PROBE_BODY")"
[[ "$RESTORED_EVENT_COUNT" == "$PRE_BACKUP_EVENT_COUNT" ]] \
  || fail "event count mismatch after restore: expected $PRE_BACKUP_EVENT_COUNT, got $RESTORED_EVENT_COUNT"

assert_http "restored_approvals" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/approvals")"
jq -e --arg aid "$APPROVAL_ID" 'any(.[]; .id == $aid and .status == "rejected")' "$PROBE_BODY" >/dev/null \
  || fail "rejected approval missing after restore"

assert_http "restored_semantic" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/semantic-objects")"
jq -e --arg oid "$SEMANTIC_OBJECT_ID" 'any(.[]; .id == $oid)' "$PROBE_BODY" >/dev/null \
  || fail "semantic object missing after restore"

assert_http "restored_context_packet" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/context-packets/${CONTEXT_PACKET_A_ID}")"
jq -e --arg pid "$CONTEXT_PACKET_A_ID" '.id == $pid' "$PROBE_BODY" >/dev/null \
  || fail "context packet missing after restore"

assert_http "restored_policy_runtime" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/policy/runtime")"
jq -e --arg rev "$POLICY_REV_ID" '.active_revision_id == $rev' "$PROBE_BODY" >/dev/null \
  || fail "durable tenant_policy_runtime_state active_revision_id missing after restore"

assert_http "restored_vault_secrets" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/vault/secrets")"
jq -e --arg sid "$SECRET_ID" 'any(.[]; .id == $sid and .version == 2)' "$PROBE_BODY" >/dev/null \
  || fail "rotated Vault secret record (version 2) missing after restore"

assert_http "restored_audits" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_A_RC" "$PROXY_BASE/api/audit-logs")"
RESTORED_AUDIT_COUNT="$(jq 'length' "$PROBE_BODY")"
[[ "$RESTORED_AUDIT_COUNT" -ge "$PRE_BACKUP_AUDIT_COUNT" ]] \
  || fail "audit log count dropped after restore ($RESTORED_AUDIT_COUNT < $PRE_BACKUP_AUDIT_COUNT)"

# Confirm Tenant B RLS isolation STILL holds across all 4 surfaces on restored DB.
assert_http "restored_tenant_b_sessions" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_B_RC" "$PROXY_BASE/api/sessions")"
jq -e 'length == 0' "$PROBE_BODY" >/dev/null || fail "Tenant B saw Tenant A sessions after restore"
assert_http "restored_tenant_b_semantic" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_B_RC" "$PROXY_BASE/api/semantic-objects")"
jq -e 'length == 0' "$PROBE_BODY" >/dev/null || fail "Tenant B saw Tenant A semantic objects after restore"
assert_http "restored_tenant_b_secrets" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_B_RC" "$PROXY_BASE/api/vault/secrets")"
jq -e 'length == 0' "$PROBE_BODY" >/dev/null || fail "Tenant B saw Tenant A Vault secret records after restore"
assert_http "restored_tenant_b_policy_runtime" "200" "$(http_status_and_body "$PROBE_BODY" "$ADMIN_B_RC" "$PROXY_BASE/api/policy/runtime")"
jq -e '.active_revision_id == null' "$PROBE_BODY" >/dev/null || fail "Tenant B saw Tenant A active policy revision after restore"

echo "[9/9] Writing honest production_like_pilot evidence summary and scanning for secret leaks..." >&2
jq -n \
  --arg checked_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --arg tenant_a "$TENANT_A_ID" \
  --arg tenant_b "$TENANT_B_ID" \
  --arg oidc_kid "$OIDC_KID" \
  --arg policy_rev_id "$POLICY_REV_ID" \
  --arg secret_id "$SECRET_ID" \
  --arg session_id "$SESSION_A_ID" \
  --arg approval_id "$APPROVAL_ID" \
  --arg semantic_object_id "$SEMANTIC_OBJECT_ID" \
  --arg context_packet_id "$CONTEXT_PACKET_A_ID" \
  --arg backup_sha256 "$BACKUP_SHA256" \
  --arg k8s_safety_gate "$K8S_SAFETY_GATE_STATUS" \
  --arg k8s_manifest_verify "$K8S_MANIFEST_VERIFY_STATUS" \
  --argjson backup_bytes "$BACKUP_BYTES" \
  --argjson job1_processed_seq "$JOB1_PROCESSED_SEQ" \
  --argjson job2_processed_seq "$JOB2_PROCESSED_SEQ" \
  --argjson pre_backup_events "$PRE_BACKUP_EVENT_COUNT" \
  --argjson restored_events "$RESTORED_EVENT_COUNT" \
  --argjson restored_audits "$RESTORED_AUDIT_COUNT" \
  '{
    status: "passed",
    evidence_class: "production_like_pilot",
    customer_grade: false,
    target_type: "local_production_like_docker_pilot",
    checked_at: $checked_at,
    architecture_verified: {
      split_api_and_external_queue_worker: true,
      api_without_worker_token: true,
      api_role_blocks_http_job_run_403: true,
      execution_worker_mode: "queue",
      queue_backend: "postgres",
      insecure_dev_auth: false,
      dev_admin_token_configured: false,
      tenant_routing_mode: "tenant_routed",
      postgres_runtime_role_nobypassrls: true,
      oidc_rs256_verifying_ingress_kid: $oidc_kid
    },
    negative_security_probes: {
      missing_jwt_401: true,
      bad_signature_jwt_401: true,
      expired_jwt_401: true,
      wrong_audience_jwt_401: true,
      unknown_subject_no_membership_403: true,
      operator_admin_route_403: true,
      proxy_strips_spoofed_headers_positive_200: true,
      proxy_blocks_operator_subject_spoof_403: true,
      direct_spoofed_roles_header_403: true,
      direct_unauthenticated_401: true,
      unrouted_healthz_fail_closed_403: true,
      tenant_b_rls_isolation_before_and_after_restore: true
    },
    vault_kv2_lifecycle: {
      provider: "vault",
      secret_record_id: $secret_id,
      rotated_version: 2,
      plaintext_leaked_in_api: false
    },
    queue_worker_restart_resume: {
      worker_1: "pilot-worker-1",
      worker_1_processed_event_seq: $job1_processed_seq,
      worker_2_replacement: "pilot-worker-2",
      worker_2_processed_event_seq: $job2_processed_seq,
      session_id: $session_id,
      approval_id: $approval_id,
      sse_replay_after_seq_1: true,
      sse_replay_last_event_id_1: true
    },
    postgres_backup_restore: {
      backup_bytes: $backup_bytes,
      backup_sha256: $backup_sha256,
      pre_backup_event_count: $pre_backup_events,
      restored_event_count: $restored_events,
      restored_audit_count: $restored_audits,
      restored_policy_revision_id: $policy_rev_id,
      restored_semantic_object_id: $semantic_object_id,
      restored_context_packet_id: $context_packet_id,
      tenant_a_id: $tenant_a,
      tenant_b_id: $tenant_b
    },
    static_k8s_gates: {
      production_deployment_safety_static_gate: $k8s_safety_gate,
      stage2_evidence_k8s_manifests: $k8s_manifest_verify
    },
    remaining_customer_grade_prerequisites: [
      "managed_multi_node_kubernetes_cluster",
      "external_kms_hsm_auto_unseal_and_rotation",
      "enterprise_idp_sso_federation",
      "siem_otlp_alert_routing",
      "customer_cluster_disaster_recovery_rpo_rto_drill"
    ]
  }' >"$SUMMARY_FILE"

# Scan summary.json and all runtime logs for any secret or minted JWT leak via env + file reads (zero argv secrets).
S_PG_ADMIN="$PG_ADMIN_PASS" \
S_PG_APP="$PG_APP_PASS" \
S_VAULT_ROOT="$VAULT_ROOT_TOKEN" \
S_WORKER="$WORKER_TOKEN" \
S_V1="$VAULT_SECRET_V1" \
S_V2="$VAULT_SECRET_V2" \
node -e '
  const fs = require("node:fs");
  const path = require("node:path");
  const summaryPath = process.argv[1];
  const tokensPath = process.argv[2];
  const workDir = process.argv[3];
  const needles = [
    ["PG_ADMIN_PASS", process.env.S_PG_ADMIN],
    ["PG_APP_PASS", process.env.S_PG_APP],
    ["VAULT_ROOT_TOKEN", process.env.S_VAULT_ROOT],
    ["WORKER_TOKEN", process.env.S_WORKER],
    ["VAULT_SECRET_V1", process.env.S_V1],
    ["VAULT_SECRET_V2", process.env.S_V2],
  ];
  const tokens = JSON.parse(fs.readFileSync(tokensPath, "utf8"));
  for (const [k, v] of Object.entries(tokens)) {
    if (typeof v === "string" && v.length > 0) {
      needles.push([`JWT:${k}`, v]);
    }
  }
  const scanFiles = [summaryPath];
  for (const name of fs.readdirSync(workDir)) {
    if (name.endsWith(".log")) {
      scanFiles.push(path.join(workDir, name));
    }
  }
  for (const file of scanFiles) {
    const body = fs.readFileSync(file, "utf8");
    for (const [label, secret] of needles) {
      if (secret && body.includes(secret)) {
        console.error(`secret leak detected (${label}) in ${file}`);
        process.exit(1);
      }
    }
  }
' "$SUMMARY_FILE" "$TOKENS_FILE" "$WORK_DIR" || fail "secret or JWT leaked into evidence or logs"

echo "production-like target drill passed (evidence_class=production_like_pilot, customer_grade=false): $SUMMARY_FILE"
