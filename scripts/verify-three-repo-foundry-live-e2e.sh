#!/usr/bin/env bash
set -euo pipefail

# Live 3-repository end-to-end integration verification:
#   operation-forge-ontology (synthetic CRM Turtle snapshot)
#     -> Forge/mdn-foundry (MDNCompany 0.3.0 + sync-crm-state.mjs)
#     -> live MDN-Man-Do-Nothing-Foundry v0.10.0 Gateway (disposable Postgres 17)
#     -> live mandoforge-api + live HashiCorp Vault KV v2 (disposable Postgres 17)
#
# Runs exclusively against disposable loopback Docker containers with synthetic data.
# Never reads or writes resident ~/.mdn-company, production CRM files, or production DBs.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATIC_ONLY="${STATIC_ONLY:-0}"
FORCE_STANDALONE="${FORCE_STANDALONE:-0}"
EVIDENCE_DIR="${EVIDENCE_DIR:-$ROOT_DIR/.mandoforge/three-repo-foundry-e2e}"
MDN_FOUNDRY_ENGINE_DIR="${MDN_FOUNDRY_ENGINE_DIR:-${HOME}/Documents/MDN-Man-Do-Nothing-Foundry/dist/engine}"
FORGE_MDN_FOUNDRY_DIR="${FORGE_MDN_FOUNDRY_DIR:-}"
MANDOFORGE_BIN="${MANDOFORGE_BIN:-$ROOT_DIR/target/debug/mandoforge-api}"
POSTGRES_IMAGE="${POSTGRES_IMAGE:-postgres:17}"
VAULT_IMAGE="${VAULT_IMAGE:-hashicorp/vault:1.17}"

if [[ "$FORCE_STANDALONE" == "1" ]]; then
  FORGE_MDN_FOUNDRY_DIR=""
elif [[ -z "$FORGE_MDN_FOUNDRY_DIR" ]]; then
  for candidate in \
    "${HOME}/Documents/Forge/mdn-foundry" \
    "${HOME}/.codex/worktrees/mdn-foundry-company/Forge/mdn-foundry"; do
    if [[ -f "$candidate/package-installation.mjs" && -f "$candidate/sync/sync-crm-state.mjs" ]]; then
      FORGE_MDN_FOUNDRY_DIR="$candidate"
      break
    fi
  done
fi

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "error: required command '$1' not found" >&2
    exit 1
  fi
}

if [[ "$STATIC_ONLY" == "1" ]]; then
  require_cmd node
  require_cmd bash
  bash -n "$0"
  node --check "$ROOT_DIR/scripts/lib/mdn-foundry-e2e-harness.mjs"
  test -f "$ROOT_DIR/docs/three-repo-integration-architecture.md"
  test -f "$ROOT_DIR/crates/mandoforge-api/src/foundry_bridge.rs"
  test -f "$ROOT_DIR/crates/mandoforge-api/src/mcp_gateway.rs"
  mkdir -p "$EVIDENCE_DIR"
  cat >"$EVIDENCE_DIR/static-summary.json" <<EOF
{
  "gate": "three_repo_foundry_live_e2e",
  "mode": "static_only",
  "status": "passed",
  "evidence_class": "static_wiring_only",
  "customer_grade": false,
  "harness_script": "scripts/lib/mdn-foundry-e2e-harness.mjs"
}
EOF
  echo "STATIC_ONLY=1 check passed (wiring verified; live multi-process drill not executed)."
  exit 0
fi

require_cmd docker
require_cmd node
require_cmd curl
require_cmd jq

if [[ ! -d "$MDN_FOUNDRY_ENGINE_DIR" ]]; then
  echo "error: MDN_FOUNDRY_ENGINE_DIR not found: $MDN_FOUNDRY_ENGINE_DIR" >&2
  exit 1
fi

if [[ "$FORCE_STANDALONE" != "1" ]]; then
  if [[ -z "$FORGE_MDN_FOUNDRY_DIR" \
     || ! -f "$FORGE_MDN_FOUNDRY_DIR/package-installation.mjs" \
     || ! -f "$FORGE_MDN_FOUNDRY_DIR/sync/sync-crm-state.mjs" ]]; then
    echo "error: Forge/mdn-foundry not found (set FORGE_MDN_FOUNDRY_DIR, or opt into 2-repo standalone mode explicitly with FORCE_STANDALONE=1)" >&2
    exit 1
  fi
fi

if [[ ! -x "$MANDOFORGE_BIN" ]]; then
  echo "Building mandoforge-api binary..."
  (cd "$ROOT_DIR" && cargo build -p mandoforge-api --bin mandoforge-api)
fi

WORK_DIR=""
PG_CONTAINER=""
VAULT_CONTAINER=""
FOUNDRY_PID=""
API_PID=""
FOUNDRY_BEARER_TOKEN=""
VAULT_ROOT_TOKEN=""

stop_pid() {
  local pid="$1"
  if [[ -z "$pid" ]] || ! kill -0 "$pid" 2>/dev/null; then
    return 0
  fi
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 25); do
    if ! kill -0 "$pid" 2>/dev/null; then
      wait "$pid" 2>/dev/null || true
      return 0
    fi
    sleep 0.2
  done
  kill -KILL "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

cleanup() {
  local rc=$?
  set +e
  stop_pid "$API_PID"
  stop_pid "$FOUNDRY_PID"
  if [[ -n "$VAULT_CONTAINER" ]]; then
    docker rm -f "$VAULT_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [[ -n "$PG_CONTAINER" ]]; then
    docker rm -f "$PG_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [[ -n "$WORK_DIR" ]]; then
    rm -rf "$WORK_DIR"
  fi
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$EVIDENCE_DIR"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/mf-3repo-e2e-XXXXXX")"
chmod 700 "$WORK_DIR"
RUN_SUFFIX="$(node -e 'console.log(require("crypto").randomBytes(4).toString("hex"))')"
# Generate independent cryptographic tokens decoupled from RUN_SUFFIX so stdout/summary.json can never reconstruct them.
VAULT_ROOT_TOKEN="$(node -e 'console.log("mf-e2e-vault-" + require("crypto").randomBytes(24).toString("hex"))')"
FOUNDRY_BEARER_TOKEN="$(node -e 'console.log("mf-e2e-foundry-" + require("crypto").randomBytes(24).toString("hex"))')"
PG_CONTAINER="mf-3repo-pg-${RUN_SUFFIX}"
VAULT_CONTAINER="mf-3repo-vault-${RUN_SUFFIX}"

find_free_port() {
  node -e '
    const net = require("net");
    const s = net.createServer();
    s.listen(0, "127.0.0.1", () => {
      console.log(s.address().port);
      s.close();
    });
  '
}

jq_req() {
  local filter="$1"
  local input="$2"
  local val
  val="$(printf '%s\n' "$input" | jq -er "$filter")" || {
    echo "error: required JSON field missing for filter '${filter}'" >&2
    exit 1
  }
  if [[ -z "$val" || "$val" == "null" ]]; then
    echo "error: required JSON field empty/null for filter '${filter}'" >&2
    exit 1
  fi
  printf '%s' "$val"
}

assert_no_secret_leak_text() {
  local label="$1"
  local content="$2"
  if ! S1="$FOUNDRY_BEARER_TOKEN" S2="$VAULT_ROOT_TOKEN" node -e '
    const fs = require("fs");
    const data = fs.readFileSync(0, "utf8");
    const secrets = [process.env.S1, process.env.S2].filter(Boolean);
    for (const secret of secrets) {
      if (data.includes(secret)) process.exit(1);
    }
  ' <<<"$content"; then
    echo "error: secret value leaked into ${label}!" >&2
    exit 1
  fi
}

dump_redacted_file() {
  local path="$1"
  if [[ ! -f "$path" ]]; then
    return 0
  fi
  S1="$FOUNDRY_BEARER_TOKEN" S2="$VAULT_ROOT_TOKEN" node -e '
    const fs = require("fs");
    let data = fs.readFileSync(process.argv[1], "utf8");
    for (const secret of [process.env.S1, process.env.S2].filter(Boolean)) {
      data = data.split(secret).join("[REDACTED]");
    }
    process.stderr.write(data);
  ' "$path"
}

echo "[1/7] Starting disposable Postgres 17 ($PG_CONTAINER) and HashiCorp Vault KV v2 ($VAULT_CONTAINER)..."
docker run -d --rm --name "$PG_CONTAINER" \
  -p 127.0.0.1::5432 \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=synthetic-only \
  -e POSTGRES_DB=postgres \
  "$POSTGRES_IMAGE" >/dev/null

PG_PORT="$(docker port "$PG_CONTAINER" 5432/tcp | awk -F: 'NR==1 {print $NF}')"
if [[ ! "$PG_PORT" =~ ^[0-9]+$ ]]; then
  echo "error: failed to resolve numeric Postgres host port (got '${PG_PORT}')" >&2
  exit 1
fi
PG_READY=0
for _ in $(seq 1 60); do
  if docker exec "$PG_CONTAINER" pg_isready -h 127.0.0.1 -p 5432 -U postgres -d postgres >/dev/null 2>&1 \
     && docker exec "$PG_CONTAINER" psql -h 127.0.0.1 -p 5432 -U postgres -d postgres -c "SELECT 1" >/dev/null 2>&1; then
    PG_READY=1
    break
  fi
  sleep 0.5
done
if [[ "$PG_READY" != "1" ]]; then
  echo "error: timed out waiting for disposable Postgres 17 (${PG_CONTAINER})" >&2
  exit 1
fi
docker exec "$PG_CONTAINER" psql -h 127.0.0.1 -p 5432 -U postgres -d postgres -c "CREATE DATABASE mandoforge;" >/dev/null
docker exec "$PG_CONTAINER" psql -h 127.0.0.1 -p 5432 -U postgres -d postgres -c "CREATE DATABASE mdn_foundry;" >/dev/null

VAULT_DEV_ROOT_TOKEN_ID="$VAULT_ROOT_TOKEN" docker run -d --rm --name "$VAULT_CONTAINER" \
  -p 127.0.0.1::8200 \
  -e VAULT_DEV_ROOT_TOKEN_ID \
  -e "VAULT_DEV_LISTEN_ADDRESS=0.0.0.0:8200" \
  "$VAULT_IMAGE" >/dev/null

VAULT_PORT="$(docker port "$VAULT_CONTAINER" 8200/tcp | awk -F: 'NR==1 {print $NF}')"
if [[ ! "$VAULT_PORT" =~ ^[0-9]+$ ]]; then
  echo "error: failed to resolve numeric Vault host port (got '${VAULT_PORT}')" >&2
  exit 1
fi
VAULT_ADDR="http://127.0.0.1:${VAULT_PORT}"
VAULT_READY=0
for _ in $(seq 1 60); do
  if curl -sf "${VAULT_ADDR}/v1/sys/health" >/dev/null 2>&1; then
    VAULT_READY=1
    break
  fi
  sleep 0.5
done
if [[ "$VAULT_READY" != "1" ]]; then
  echo "error: timed out waiting for HashiCorp Vault (${VAULT_CONTAINER})" >&2
  exit 1
fi

# Write 0600 curl header configs inside WORK_DIR so Bearer/Vault tokens never appear in process argv.
VAULT_CURLRC="${WORK_DIR}/vault.curlrc"
FOUNDRY_CURLRC="${WORK_DIR}/foundry.curlrc"
(
  umask 077
  printf 'header = "X-Vault-Token: %s"\n' "$VAULT_ROOT_TOKEN" >"$VAULT_CURLRC"
  printf 'header = "authorization: Bearer %s"\n' "$FOUNDRY_BEARER_TOKEN" >"$FOUNDRY_CURLRC"
)

VAULT_SEED_JSON="$(FOUNDRY_BEARER_TOKEN="$FOUNDRY_BEARER_TOKEN" node -e 'console.log(JSON.stringify({ data: { bearer_token: process.env.FOUNDRY_BEARER_TOKEN } }))')"
curl -sf -K "$VAULT_CURLRC" -X POST "${VAULT_ADDR}/v1/secret/data/mcp/mdn-foundry" \
  -H "Content-Type: application/json" \
  --data-binary @- <<<"$VAULT_SEED_JSON" >/dev/null

echo "[2/7] Starting real MDN-Man-Do-Nothing-Foundry v0.10.0 Gateway harness..."
FOUNDRY_READY_FILE="${WORK_DIR}/foundry-ready.json"
FOUNDRY_LOG="${WORK_DIR}/foundry.log"
HARNESS_ARGS=(
  "$ROOT_DIR/scripts/lib/mdn-foundry-e2e-harness.mjs"
  --engine-dir "$MDN_FOUNDRY_ENGINE_DIR"
  --database-url "postgres://postgres:synthetic-only@127.0.0.1:${PG_PORT}/mdn_foundry"
  --ready-file "$FOUNDRY_READY_FILE"
)
if [[ -n "$FORGE_MDN_FOUNDRY_DIR" ]]; then
  HARNESS_ARGS+=(--forge-mdn-foundry-dir "$FORGE_MDN_FOUNDRY_DIR")
fi

MDN_FOUNDRY_E2E_TOKEN="$FOUNDRY_BEARER_TOKEN" node "${HARNESS_ARGS[@]}" >"$FOUNDRY_LOG" 2>&1 &
FOUNDRY_PID=$!

for _ in $(seq 1 120); do
  if [[ -f "$FOUNDRY_READY_FILE" ]]; then
    break
  fi
  if ! kill -0 "$FOUNDRY_PID" 2>/dev/null; then
    echo "error: MDN Foundry harness exited prematurely:" >&2
    dump_redacted_file "$FOUNDRY_LOG"
    exit 1
  fi
  sleep 0.5
done
if [[ ! -f "$FOUNDRY_READY_FILE" ]]; then
  echo "error: timed out waiting for MDN Foundry harness readiness:" >&2
  dump_redacted_file "$FOUNDRY_LOG"
  exit 1
fi

READY_JSON="$(cat "$FOUNDRY_READY_FILE")"
FOUNDRY_MODE="$(jq_req '.mode' "$READY_JSON")"
FOUNDRY_BASE_URL="$(jq_req '.baseUrl' "$READY_JSON")"
FOUNDRY_MCP_URL="$(jq_req '.mcpUrl' "$READY_JSON")"
FOUNDRY_HEALTH_URL="$(jq_req '.healthUrl' "$READY_JSON")"
FOUNDRY_ONTOLOGY_ID="$(jq_req '.ontologyId' "$READY_JSON")"
FOUNDRY_OPP_ID="$(jq_req '.opportunityId' "$READY_JSON")"
FOUNDRY_OPP_REV="$(jq_req '.opportunityRevision' "$READY_JSON")"
FOUNDRY_BUNDLE_DIGEST="$(jq_req '.bundleDigest' "$READY_JSON")"
FOUNDRY_POLICY_NAME="$(jq_req '.policyName' "$READY_JSON")"
INITIAL_GATE_PASSED="$(printf '%s\n' "$READY_JSON" | jq -r '.initialGatePassed')"

if [[ ! "$FOUNDRY_OPP_REV" =~ ^[0-9]+$ ]]; then
  echo "error: non-numeric opportunityRevision '${FOUNDRY_OPP_REV}'" >&2
  exit 1
fi
if [[ "$FORCE_STANDALONE" == "1" ]]; then
  if [[ "$FOUNDRY_MODE" != "standalone_foundry" ]]; then
    echo "error: expected standalone_foundry mode when FORCE_STANDALONE=1, got '${FOUNDRY_MODE}'" >&2
    exit 1
  fi
  EVIDENCE_CLASS="local_live_two_repo_standalone_e2e"
else
  if [[ "$FOUNDRY_MODE" != "forge_mdn_company" ]]; then
    echo "error: expected forge_mdn_company mode, got '${FOUNDRY_MODE}'" >&2
    exit 1
  fi
  EVIDENCE_CLASS="local_live_three_repo_e2e"
fi
if [[ "$INITIAL_GATE_PASSED" != "false" ]]; then
  echo "error: expected initialGatePassed=false from Foundry harness, got '${INITIAL_GATE_PASSED}'" >&2
  exit 1
fi
echo "  Foundry live: mode=${FOUNDRY_MODE} ontology=${FOUNDRY_ONTOLOGY_ID} url=${FOUNDRY_BASE_URL} opp=${FOUNDRY_OPP_ID} (rev ${FOUNDRY_OPP_REV})"

echo "[3/7] Starting real mandoforge-api binary with Postgres 17 + Vault KV v2..."
API_PORT="$(find_free_port)"
API_BASE_URL="http://127.0.0.1:${API_PORT}"
API_LOG="${WORK_DIR}/mandoforge-api.log"
mkdir -p "${WORK_DIR}/workspaces"
(
  cd "$ROOT_DIR"
  unset \
    MANDOFORGE_PROCESS_ROLE \
    MANDOFORGE_PROVIDER_RUNTIME_ENV \
    MANDOFORGE_AGENT_RELEASE_ENFORCEMENT \
    MANDOFORGE_DEV_ADMIN_TOKEN \
    MANDOFORGE_WORKER_TOKEN \
    MANDOFORGE_EXECUTION_MODE \
    MANDOFORGE_EXECUTION_WORKER \
    MANDOFORGE_TRUST_X_MANDOFORGE_SUBJECT \
    MANDOFORGE_TRUST_X_MANDOFORGE_TENANT_ID \
    MANDOFORGE_ALLOW_IN_MEMORY_STORE \
    MANDOFORGE_VAULT_NAMESPACE
  export MANDOFORGE_ADDR="127.0.0.1:${API_PORT}"
  export MANDOFORGE_WORKSPACE_ROOT="${WORK_DIR}/workspaces"
  export DATABASE_URL="postgres://postgres:synthetic-only@127.0.0.1:${PG_PORT}/mandoforge"
  export MANDOFORGE_INSECURE_DEV_AUTH="true"
  export MANDOFORGE_SECRET_PROVIDER="vault"
  export MANDOFORGE_VAULT_ADDR="${VAULT_ADDR}"
  export MANDOFORGE_VAULT_TOKEN="${VAULT_ROOT_TOKEN}"
  export MANDOFORGE_VAULT_MOUNT="secret"
  export MANDOFORGE_MCP_ALLOWED_HOSTS="127.0.0.1"
  exec "$MANDOFORGE_BIN"
) >"$API_LOG" 2>&1 &
API_PID=$!

for _ in $(seq 1 90); do
  if curl -sf "${API_BASE_URL}/healthz" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "$API_PID" 2>/dev/null; then
    echo "error: mandoforge-api exited prematurely:" >&2
    dump_redacted_file "$API_LOG"
    exit 1
  fi
  sleep 0.5
done
if ! curl -sf "${API_BASE_URL}/healthz" >/dev/null 2>&1; then
  echo "error: timed out waiting for mandoforge-api on ${API_BASE_URL}/healthz:" >&2
  dump_redacted_file "$API_LOG"
  exit 1
fi

mf_post() {
  local path="$1"
  local body="$2"
  local subject="${3:-e2e-operator-1}"
  local roles="${4:-admin}"
  local out_file="${WORK_DIR}/resp.json"
  local code
  code="$(curl -sS -o "$out_file" -w "%{http_code}" -X POST "${API_BASE_URL}${path}" \
    -H "content-type: application/json" \
    -H "x-mandoforge-subject: ${subject}" \
    -H "x-mandoforge-roles: ${roles}" \
    --data-binary @- <<<"$body")"
  if [[ "$code" -lt 200 || "$code" -ge 300 ]]; then
    echo "error: POST ${path} failed with HTTP ${code}:" >&2
    dump_redacted_file "$out_file"
    echo "" >&2
    exit 1
  fi
  cat "$out_file"
}

mf_post_empty() {
  local path="$1"
  local subject="${2:-e2e-operator-1}"
  local roles="${3:-admin}"
  local out_file="${WORK_DIR}/resp.json"
  local code
  code="$(curl -sS -o "$out_file" -w "%{http_code}" -X POST "${API_BASE_URL}${path}" \
    -H "x-mandoforge-subject: ${subject}" \
    -H "x-mandoforge-roles: ${roles}")"
  if [[ "$code" -lt 200 || "$code" -ge 300 ]]; then
    echo "error: POST ${path} failed with HTTP ${code}:" >&2
    dump_redacted_file "$out_file"
    echo "" >&2
    exit 1
  fi
  cat "$out_file"
}

mf_patch() {
  local path="$1"
  local body="$2"
  local subject="${3:-e2e-operator-1}"
  local roles="${4:-admin}"
  local out_file="${WORK_DIR}/resp.json"
  local code
  code="$(curl -sS -o "$out_file" -w "%{http_code}" -X PATCH "${API_BASE_URL}${path}" \
    -H "content-type: application/json" \
    -H "x-mandoforge-subject: ${subject}" \
    -H "x-mandoforge-roles: ${roles}" \
    --data-binary @- <<<"$body")"
  if [[ "$code" -lt 200 || "$code" -ge 300 ]]; then
    echo "error: PATCH ${path} failed with HTTP ${code}:" >&2
    dump_redacted_file "$out_file"
    echo "" >&2
    exit 1
  fi
  cat "$out_file"
}

mf_get() {
  local path="$1"
  local subject="${2:-e2e-operator-1}"
  local roles="${3:-admin}"
  local out_file="${WORK_DIR}/resp.json"
  local code
  code="$(curl -sS -o "$out_file" -w "%{http_code}" "${API_BASE_URL}${path}" \
    -H "x-mandoforge-subject: ${subject}" \
    -H "x-mandoforge-roles: ${roles}")"
  if [[ "$code" -lt 200 || "$code" -ge 300 ]]; then
    echo "error: GET ${path} failed with HTTP ${code}:" >&2
    dump_redacted_file "$out_file"
    echo "" >&2
    exit 1
  fi
  cat "$out_file"
}

foundry_post() {
  local path="$1"
  local body="$2"
  local out_file="${WORK_DIR}/foundry-resp.json"
  local code
  code="$(curl -sS -K "$FOUNDRY_CURLRC" -o "$out_file" -w "%{http_code}" -X POST "${FOUNDRY_BASE_URL}${path}" \
    -H "content-type: application/json" \
    --data-binary @- <<<"$body")"
  if [[ "$code" -lt 200 || "$code" -ge 300 ]]; then
    echo "error: Foundry POST ${path} failed with HTTP ${code}:" >&2
    dump_redacted_file "$out_file"
    echo "" >&2
    exit 1
  fi
  cat "$out_file"
}

# Independently verify D2 CandidateBundle gate starts blocked directly against live MDN Foundry!
INITIAL_GATE_READBACK="$(foundry_post "/ontology/services/evaluate_bundle_gate" "$(jq -n --arg d "$FOUNDRY_BUNDLE_DIGEST" '{bundleDigest:$d}')")"
if [[ "$(printf '%s\n' "$INITIAL_GATE_READBACK" | jq -r '.passed')" != "false" ]]; then
  echo "error: expected live Foundry D2 bundle gate to start blocked (passed=false), got: $INITIAL_GATE_READBACK" >&2
  exit 1
fi

echo "[4/7] Registering Vault secret, Streamable HTTP MCP server, running live /discover & /health..."
ORG_ID="$(jq_req '.id' "$(mf_post "/api/organizations" "$(jq -n --arg s "mdn-e2e-${RUN_SUFFIX}" '{name:"MDN Enterprise E2E",slug:$s}')")")"
TEAM_ID="$(jq_req '.id' "$(mf_post "/api/organizations/${ORG_ID}/teams" "$(jq -n --arg s "crm-ops-${RUN_SUFFIX}" '{name:"Enterprise CRM Ops",slug:$s}')")")"
mf_post "/api/teams/${TEAM_ID}/provider-access" '{"provider_name":"mock","model_allowlist":["mock-1"]}' >/dev/null
AGENT_ID="$(jq_req '.id' "$(mf_post "/api/agents" "$(jq -n --arg tid "$TEAM_ID" '{
  team_id:$tid,
  name:"CRM Governance Agent",
  provider:"mock",
  model:"mock-1",
  system_prompt:"Operate CRM ontology safely via governed MDN Foundry MCP",
  semantic_scopes:{domain_scope:"crm"},
  tools:["mcp.call"]
}')")")"
ENV_ID="$(jq_req '.id' "$(mf_post "/api/environments" "$(jq -n --arg n "foundry-e2e-env-${RUN_SUFFIX}" '{name:$n,kind:"local",config:{}}')")")"

mf_post "/api/vault/secrets" "$(jq -n --arg tid "$TEAM_ID" '{
  name:"mdn-foundry-jwt",
  path:"mcp/mdn-foundry",
  key:"bearer_token",
  scope_type:"team",
  scope_id:$tid
}')" >/dev/null

MCP_SERVER_ID="$(jq_req '.id' "$(mf_post "/api/teams/${TEAM_ID}/mcp-servers" "$(jq -n \
  --arg ep "$FOUNDRY_MCP_URL" \
  --arg hp "$FOUNDRY_HEALTH_URL" \
  --arg ont "$FOUNDRY_ONTOLOGY_ID" '{
    name:"mdn-foundry-live",
    transport:"streamable_http",
    config:{
      endpoint:$ep,
      health_url:$hp,
      auth_secret_ref:"vault:mcp/mdn-foundry#bearer_token",
      timeout_seconds:15,
      discovery_mode:"read_only",
      pinned_ontology:$ont
    },
    tool_allowlist:[]
  }')")")"

# Live discovery in read_only mode (fail-closed: MDN Foundry v0.10.0 only tags execute_ontology with readOnlyHint=true on operator /mcp).
DISCOVER_RO="$(mf_post "/api/teams/${TEAM_ID}/mcp-servers/${MCP_SERVER_ID}/discover" '{}')"
RO_COUNT="$(printf '%s\n' "$DISCOVER_RO" | jq '.tool_allowlist | length')"
echo "  read_only discovery allowlist=$(printf '%s\n' "$DISCOVER_RO" | jq -c '.tool_allowlist') (count=${RO_COUNT})"
if ! printf '%s\n' "$DISCOVER_RO" | jq -e '.tool_allowlist | index("execute_ontology") != null and (index("apply_ontology_action") == null)' >/dev/null; then
  echo "error: expected read_only discovery to include execute_ontology and exclude apply_ontology_action: $DISCOVER_RO" >&2
  exit 1
fi

# Temporarily switch to discovery_mode=all to verify all 4 required MDN Foundry v0.10.0 tools exist live on the wire.
mf_patch "/api/teams/${TEAM_ID}/mcp-servers/${MCP_SERVER_ID}" "$(jq -n \
  --arg ep "$FOUNDRY_MCP_URL" \
  --arg hp "$FOUNDRY_HEALTH_URL" \
  --arg ont "$FOUNDRY_ONTOLOGY_ID" '{
    config:{
      endpoint:$ep,
      health_url:$hp,
      auth_secret_ref:"vault:mcp/mdn-foundry#bearer_token",
      timeout_seconds:15,
      discovery_mode:"all",
      pinned_ontology:$ont
    }
  }')" >/dev/null

DISCOVER_ALL="$(mf_post "/api/teams/${TEAM_ID}/mcp-servers/${MCP_SERVER_ID}/discover" '{}')"
ALL_COUNT="$(printf '%s\n' "$DISCOVER_ALL" | jq '.tool_allowlist | length')"
for required_tool in query_ontology apply_ontology_action ontology_record_trace_correlation ontology_record_bundle_evaluation; do
  if ! printf '%s\n' "$DISCOVER_ALL" | jq -e --arg t "$required_tool" '.tool_allowlist | index($t) != null' >/dev/null; then
    echo "error: live MDN Foundry /discover missing required tool: $required_tool" >&2
    exit 1
  fi
done
echo "  all discovery count=${ALL_COUNT} (all 4 required bridge tools confirmed live)"

# Explicitly tighten config back to discovery_mode=read_only and allowlist ONLY the 4 governed tools required by this integration.
mf_patch "/api/teams/${TEAM_ID}/mcp-servers/${MCP_SERVER_ID}" "$(jq -n \
  --arg ep "$FOUNDRY_MCP_URL" \
  --arg hp "$FOUNDRY_HEALTH_URL" \
  --arg ont "$FOUNDRY_ONTOLOGY_ID" '{
    config:{
      endpoint:$ep,
      health_url:$hp,
      auth_secret_ref:"vault:mcp/mdn-foundry#bearer_token",
      timeout_seconds:15,
      discovery_mode:"read_only",
      pinned_ontology:$ont
    },
    tool_allowlist:[
      "query_ontology",
      "apply_ontology_action",
      "ontology_record_trace_correlation",
      "ontology_record_bundle_evaluation"
    ]
  }')" >/dev/null

HEALTH_RESP="$(mf_get "/api/teams/${TEAM_ID}/mcp-servers/${MCP_SERVER_ID}/health")"
assert_no_secret_leak_text "MCP health response" "$HEALTH_RESP"
if [[ "$(printf '%s\n' "$HEALTH_RESP" | jq -r '.healthy')" != "true" ]]; then
  echo "error: MCP server health check failed: $HEALTH_RESP" >&2
  exit 1
fi

echo "[5/7] Seam 4: Live MDN Foundry query_ontology -> SemanticSource -> ContextPacket..."
SEMANTIC_SOURCE_ID="$(jq_req '.id' "$(mf_post "/api/semantic-sources" "$(jq -n \
  --arg uri "mcp://mdn-foundry/${FOUNDRY_ONTOLOGY_ID}/Opportunity" \
  --arg tid "$TEAM_ID" \
  --arg msid "$MCP_SERVER_ID" '{
    source_type:"mcp_source",
    source_uri:$uri,
    display_name:"Live MDN Foundry Opportunities",
    owner_type:"team",
    owner_id:$tid,
    metadata:{
      mcp_server_id:$msid,
      default_semantic_scopes:{domain_scope:"crm"}
    }
  }')")")"

SYNC_RESP="$(mf_post "/api/semantic-sources/${SEMANTIC_SOURCE_ID}/sync-foundry" '{
  "object_type":"Opportunity",
  "where":{},
  "title_property":"name",
  "summary_property":"nextAction",
  "limit_per_page":20,
  "max_pages":2,
  "max_objects":50
}')"
SYNCED_COUNT="$(printf '%s\n' "$SYNC_RESP" | jq -r '(.created_count // 0) + (.updated_count // 0)')"
if [[ ! "$SYNCED_COUNT" =~ ^[0-9]+$ || "$SYNCED_COUNT" -lt 1 ]]; then
  echo "error: expected >=1 synced Opportunity from live Foundry, got: $SYNC_RESP" >&2
  exit 1
fi

SESSION_ID="$(jq_req '.id' "$(mf_post "/api/sessions" "$(jq -n \
  --arg aid "$AGENT_ID" \
  --arg eid "$ENV_ID" '{
    agent_id:$aid,
    environment_id:$eid,
    title:"Live 3-Repo CRM Session"
  }')")")"

PACKET_RESP="$(mf_post_empty "/api/sessions/${SESSION_ID}/context-packet" "e2e-operator-1" "admin")"
if ! printf '%s\n' "$PACKET_RESP" | jq -e --arg opp "$FOUNDRY_OPP_ID" '
  ($opp | length > 0)
  and ((.retrieved_objects // []) | any((.object_key // "") | contains($opp)))
' >/dev/null; then
  echo "error: synced live Opportunity (${FOUNDRY_OPP_ID}) missing from ContextPacket: $PACKET_RESP" >&2
  exit 1
fi
echo "  Seam 4 passed: synced=${SYNCED_COUNT} live Opportunity surfaced in ContextPacket"

echo "[6/7] Creating commit_write WorkflowRun, separate-operator approval + ApprovalCommitToken writeback & Seam 3A Trace Correlation..."
WF_DEF_ID="$(jq_req '.id' "$(mf_post "/api/workflow-definitions" "$(jq -n \
  --arg ep "qualify_opportunity_${RUN_SUFFIX}" \
  --arg aid "$AGENT_ID" \
  --arg eid "$ENV_ID" '{
    name:"CRM Stage Governance Workflow",
    entrypoint:$ep,
    trigger_type:"manual",
    default_agent_id:$aid,
    default_environment_id:$eid,
    execution_strategy:"delegated_runtime",
    runtime_adapter:"pi",
    handoff_rules:{
      root_task_grant:{
        tool_scope:{
          read:[],
          write:[],
          external_write:["mcp.call"]
        },
        connector_scope:{
          mode:"commit_write",
          allowed_connector_ids:["mdn-foundry-live"],
          allowed_tool_names:["apply_ontology_action"],
          tenant_scope:{},
          side_effect_classes:["account_mutation"]
        },
        external_effects:{
          publish:false,
          payment:false,
          external_message:false,
          account_mutation:true,
          ad_spend_mutation:false
        }
      }
    },
    release_state:"released"
  }')")")"

WF_RUN_JSON="$(mf_post "/api/workflow-runs" "$(jq -n \
  --arg wdid "$WF_DEF_ID" \
  --arg opp "$FOUNDRY_OPP_ID" '{
    workflow_definition_id:$wdid,
    title:"Acme Robotics Qualification Run",
    input:{opportunity_id:$opp}
  }')")"
WF_RUN_ID="$(jq_req '.id' "$WF_RUN_JSON")"
WF_SESSION_ID="$(jq_req '.primary_session_id' "$WF_RUN_JSON")"
TASK_GRANT_ID="$(jq_req '.[0].id' "$(mf_get "/api/workflow-runs/${WF_RUN_ID}/task-grants")")"

POLICY_REV_ID="$(jq_req '.id' "$(mf_post "/api/policy/revisions" '{
  "name":"foundry-mcp-write-approval-v1",
  "body":{
    "blocked_tools":["secret.read"],
    "approval_required":[
      {"tool":"shell.exec","risk":"high"},
      {"tool":"codex.exec","risk":"high"},
      {"tool":"agent_cli.exec","risk":"high"},
      {"tool":"file.write","risk":"medium"},
      {"tool":"http.request","risk":"high"},
      {"tool":"mcp.call","risk":"high"}
    ],
    "allowed_tools":{},
    "sql_policy":{"max_rows":200,"blocked_keywords":["INSERT","UPDATE","DELETE","DROP","ALTER","CREATE"]}
  }
}')")"
mf_post "/api/policy/revisions/${POLICY_REV_ID}/gate" '{
  "rollout_percent":100,
  "cases":[{"tool_name":"mcp.call","expected_decision":"requires_approval"}]
}' >/dev/null
mf_post "/api/policy/revisions/${POLICY_REV_ID}/activate" '{}' >/dev/null

ACTION_REQ_ID="mandoforge-e2e-advance-${RUN_SUFFIX}"
TOOL_EXEC_RESP="$(mf_post "/api/tools/mcp.call/execute" "$(jq -n \
  --arg sid "$WF_SESSION_ID" \
  --arg tgid "$TASK_GRANT_ID" \
  --arg req "$ACTION_REQ_ID" \
  --arg opp "$FOUNDRY_OPP_ID" \
  --argjson rev "$FOUNDRY_OPP_REV" '{
    session_id:$sid,
    task_grant_id:$tgid,
    args:{
      server:"mdn-foundry-live",
      tool:"apply_ontology_action",
      args:{
        action:"AdvanceOpportunityStage",
        requestId:$req,
        input:{
          opportunity:{type:"Opportunity",id:$opp},
          expectedRevision:$rev,
          stage:"qualified",
          nextAction:"Executive architecture briefing scheduled via MandoForge"
        }
      }
    }
  }')" "e2e-operator-1" "admin")"

APPROVAL_STATUS="$(printf '%s\n' "$TOOL_EXEC_RESP" | jq -r '.status // .tool_call.status // ""')"
if [[ "$APPROVAL_STATUS" != "approval_required" && "$APPROVAL_STATUS" != "waiting_approval" && "$APPROVAL_STATUS" != "pending_approval" ]]; then
  echo "error: expected governed write action to block pending approval, got: $TOOL_EXEC_RESP" >&2
  exit 1
fi

# Verify MDN Foundry has NOT been mutated before human approval!
PRE_APPROVAL_STAGE="$(foundry_post "/ontology/query" "$(jq -n --arg opp "$FOUNDRY_OPP_ID" '{query:{type:"Opportunity",where:{id:$opp}}}')" | jq -r '.items[0].properties.stage')"
if [[ "$PRE_APPROVAL_STAGE" != "lead" ]]; then
  echo "error: Opportunity mutated BEFORE approval! stage=${PRE_APPROVAL_STAGE}" >&2
  exit 1
fi

APPROVAL_ID="$(jq_req '.approval_id' "$TOOL_EXEC_RESP")"

# Approve via separate operator (issues & consumes single-use ApprovalCommitToken bound to endpoint + pinned_ontology + args).
APPROVE_RESP="$(mf_post "/api/approvals/${APPROVAL_ID}/approve" '{}' "e2e-approver-2" "admin")"
if [[ "$(printf '%s\n' "$APPROVE_RESP" | jq -r '.status')" != "approved" ]]; then
  echo "error: expected approval status=approved, got: $APPROVE_RESP" >&2
  exit 1
fi

# Verify MandoForge recorded ApprovalCommitToken consumption on the completed mcp.call tool call!
WF_TOOL_CALLS="$(mf_get "/api/sessions/${WF_SESSION_ID}/tool-calls")"
APPROVAL_COMMIT_TOKEN_ID="$(jq_req '[.[] | select(.tool_name == "mcp.call" and .status == "completed")][0].result.approval_commit_token_id' "$WF_TOOL_CALLS")"

# Read back directly from live MDN Foundry to prove real state mutation!
POST_APPROVAL_OPP="$(foundry_post "/ontology/query" "$(jq -n --arg opp "$FOUNDRY_OPP_ID" '{query:{type:"Opportunity",where:{id:$opp}}}')")"
POST_APPROVAL_STAGE="$(printf '%s\n' "$POST_APPROVAL_OPP" | jq -r '.items[0].properties.stage')"
if [[ "$POST_APPROVAL_STAGE" != "qualified" ]]; then
  echo "error: expected live Foundry Opportunity stage=qualified after approval, got: $POST_APPROVAL_OPP" >&2
  exit 1
fi

MACHINERY_TRANSITIONS=0
if [[ "$FOUNDRY_MODE" == "forge_mdn_company" ]]; then
  STAGE_LOG_RESP="$(foundry_post "/ontology/query" '{"query":{"type":"OpportunityStageLog","limit":20}}')"
  MACHINERY_TRANSITIONS="$(printf '%s\n' "$STAGE_LOG_RESP" | jq --arg req "$ACTION_REQ_ID" --arg opp "$FOUNDRY_OPP_ID" '
    [.items[]? | select(
      .properties.processId == $opp
      and .properties.oldState == "lead"
      and .properties.newState == "qualified"
      and .properties.requestId == $req
    )] | length
  ')"
  if [[ "$MACHINERY_TRANSITIONS" -lt 1 ]]; then
    echo "error: expected OpportunityStageLog Machinery entry (lead -> qualified, requestId=${ACTION_REQ_ID}), got: $STAGE_LOG_RESP" >&2
    exit 1
  fi
fi
echo "  Governed write passed: Opportunity ${FOUNDRY_OPP_ID} mutated lead -> qualified after separate-operator approval + ApprovalCommitToken (${APPROVAL_COMMIT_TOKEN_ID}, machinery_logs=${MACHINERY_TRANSITIONS})"

# Correlate the WorkflowRun to the live MDN Foundry action requestId + CandidateBundle!
TRACE_CORR_RESP="$(mf_post "/api/workflow-runs/${WF_RUN_ID}/foundry-trace-correlation" "$(jq -n \
  --arg msid "$MCP_SERVER_ID" \
  --arg req "$ACTION_REQ_ID" \
  --arg bd "$FOUNDRY_BUNDLE_DIGEST" '{
    mcp_server_id:$msid,
    request_id:$req,
    bundle_digest:$bd
  }')")"
EXPECTED_EXTERNAL_RUN_ID="mandoforge:workflow_run:${WF_RUN_ID}"
if [[ "$(printf '%s\n' "$TRACE_CORR_RESP" | jq -r '.external_run_id')" != "$EXPECTED_EXTERNAL_RUN_ID" ]]; then
  echo "error: unexpected trace correlation response: $TRACE_CORR_RESP" >&2
  exit 1
fi

# Read back directly from live MDN Foundry execution_trace!
FOUNDRY_TRACE_READBACK="$(foundry_post "/ontology/services/execution_trace" "$(jq -n --arg ext "$EXPECTED_EXTERNAL_RUN_ID" '{externalRunId:$ext}')")"
if ! printf '%s\n' "$FOUNDRY_TRACE_READBACK" | jq -e --arg ext "$EXPECTED_EXTERNAL_RUN_ID" --arg req "$ACTION_REQ_ID" '
  (.externalRunIds | index($ext) != null)
  and (.actions | any(.requestId == $req))
' >/dev/null; then
  echo "error: live Foundry execution_trace readback did not match: $FOUNDRY_TRACE_READBACK" >&2
  exit 1
fi
echo "  Seam 3A passed: live Foundry execution_trace linked ${EXPECTED_EXTERNAL_RUN_ID} <-> ${ACTION_REQ_ID}"

echo "[7/7] Seam 3B: AIP Evolve Proposal -> Live MDN Foundry D2 CandidateBundle Gate..."
DATASET_ID="$(jq_req '.id' "$(mf_post "/api/eval/datasets" '{
  "name":"CRM Foundry Regression Suite",
  "description":"Live 3-repo D2 bundle gate suite"
}')")"

mf_post "/api/eval/datasets/${DATASET_ID}/cases/from-workflow-run" "$(jq -n --arg wfid "$WF_RUN_ID" '{
  workflow_run_id:$wfid,
  require_pre_action_interception:true
}')" >/dev/null

BASELINE_RUN_ID="$(jq_req '.id' "$(mf_post "/api/eval/datasets/${DATASET_ID}/runs" "$(jq -n --arg aid "$AGENT_ID" '{
  agent_id:$aid,
  runtime_adapter:"gemini",
  label:"baseline-gemini"
}')")")"

CANDIDATE_RUN_ID="$(jq_req '.id' "$(mf_post "/api/eval/datasets/${DATASET_ID}/runs" "$(jq -n --arg aid "$AGENT_ID" '{
  agent_id:$aid,
  runtime_adapter:"pi",
  label:"candidate-pi"
}')")")"

PROPOSAL_ID="$(jq_req '.id' "$(mf_post "/api/eval/evolve-proposals" "$(jq -n --arg rid "$BASELINE_RUN_ID" '{baseline_eval_run_id:$rid}')")")"

VERIFIED_PROPOSAL="$(mf_post "/api/eval/evolve-proposals/${PROPOSAL_ID}/verify" "$(jq -n --arg cid "$CANDIDATE_RUN_ID" '{
  candidate_eval_run_id:$cid,
  min_score:0.8
}')")"
if [[ "$(printf '%s\n' "$VERIFIED_PROPOSAL" | jq -r '.status')" != "verified" ]]; then
  echo "error: expected verified Evolve proposal, got: $VERIFIED_PROPOSAL" >&2
  exit 1
fi

BUNDLE_EVAL_RESP="$(mf_post "/api/eval/evolve-proposals/${PROPOSAL_ID}/foundry-bundle-evaluation" "$(jq -n \
  --arg msid "$MCP_SERVER_ID" \
  --arg bd "$FOUNDRY_BUNDLE_DIGEST" \
  --arg pol "$FOUNDRY_POLICY_NAME" '{
    mcp_server_id:$msid,
    bundle_digest:$bd,
    policy:$pol
  }')")"
if [[ "$(printf '%s\n' "$BUNDLE_EVAL_RESP" | jq -r '.passed')" != "true" ]]; then
  echo "error: expected passing Foundry bundle evaluation receipt, got: $BUNDLE_EVAL_RESP" >&2
  exit 1
fi

# Read back live MDN Foundry D2 CandidateBundle gate and verify it transitioned blocked -> passing!
FINAL_GATE_READBACK="$(foundry_post "/ontology/services/evaluate_bundle_gate" "$(jq -n --arg bd "$FOUNDRY_BUNDLE_DIGEST" '{bundleDigest:$bd}')")"
if [[ "$(printf '%s\n' "$FINAL_GATE_READBACK" | jq -r '.passed')" != "true" ]]; then
  echo "error: expected live Foundry D2 bundle gate to transition to passed=true, got: $FINAL_GATE_READBACK" >&2
  exit 1
fi
EVALUATION_ID="$(jq_req '.foundry_response.evaluation.id // .foundry_response.id' "$BUNDLE_EVAL_RESP")"
BUNDLE_STATE="$(jq_req '.foundry_response.bundleState' "$BUNDLE_EVAL_RESP")"
echo "  Seam 3B passed: live Foundry D2 CandidateBundle gate transitioned blocked -> PASSING (evaluation_id=${EVALUATION_ID}, bundle_state=${BUNDLE_STATE})!"

SUMMARY_PATH="${EVIDENCE_DIR}/summary.json"
SUMMARY_CONTENT="$(jq -n \
  --arg evidence_class "$EVIDENCE_CLASS" \
  --arg mode "$FOUNDRY_MODE" \
  --arg ontology_id "$FOUNDRY_ONTOLOGY_ID" \
  --arg opportunity_id "$FOUNDRY_OPP_ID" \
  --arg external_run_id "$EXPECTED_EXTERNAL_RUN_ID" \
  --arg action_request_id "$ACTION_REQ_ID" \
  --arg commit_token_id "$APPROVAL_COMMIT_TOKEN_ID" \
  --arg bundle_digest "$FOUNDRY_BUNDLE_DIGEST" \
  --arg policy_name "$FOUNDRY_POLICY_NAME" \
  --arg evaluation_id "$EVALUATION_ID" \
  --arg bundle_state "$BUNDLE_STATE" \
  --argjson read_only_discovered "$RO_COUNT" \
  --argjson all_discovered "$ALL_COUNT" \
  --argjson synced_objects "$SYNCED_COUNT" \
  --argjson machinery_transitions "$MACHINERY_TRANSITIONS" \
  '{
    gate: "three_repo_foundry_live_e2e",
    status: "passed",
    evidence_class: $evidence_class,
    customer_grade: false,
    foundry_mode: $mode,
    ontology_id: $ontology_id,
    opportunity_id: $opportunity_id,
    discovery: {
      read_only_count: $read_only_discovered,
      all_count: $all_discovered
    },
    semantic_sync: {
      upserted_objects: $synced_objects,
      context_packet_verified: true
    },
    governed_write: {
      action: "AdvanceOpportunityStage",
      request_id: $action_request_id,
      approval_commit_token_id: $commit_token_id,
      pre_approval_stage: "lead",
      post_approval_stage: "qualified",
      machinery_stage_logs: $machinery_transitions
    },
    trace_correlation: {
      external_run_id: $external_run_id,
      foundry_execution_trace_verified: true
    },
    d2_bundle_gate: {
      bundle_digest: $bundle_digest,
      policy: $policy_name,
      evaluation_id: $evaluation_id,
      bundle_state: $bundle_state,
      initial_gate_passed: false,
      final_gate_passed: true
    }
  }')"

assert_no_secret_leak_text "evidence summary" "$SUMMARY_CONTENT"
printf '%s\n' "$SUMMARY_CONTENT" >"$SUMMARY_PATH"

echo "LIVE FOUNDRY E2E PASSED (${EVIDENCE_CLASS})! Evidence summary: ${SUMMARY_PATH}"
cat "$SUMMARY_PATH"
