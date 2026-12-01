#!/usr/bin/env bash
set -euo pipefail

REMOTE_HOST="${MDN_AGENTS_ECS_HOST:-mdn-agents-tokyo}"
REMOTE_ROOT="${MDN_AGENTS_ECS_ROOT:-/opt/mdn-agents}"
COMPOSE_PROJECT="${MDN_AGENTS_ECS_COMPOSE_PROJECT:-mdn-agents}"
LOCAL_COMPOSE="${MDN_AGENTS_ECS_COMPOSE_FILE:-deploy/ecs/docker-compose.yml}"
IMAGE_TAG="${MDN_AGENTS_IMAGE_TAG:-}"
GIT_SHA="${MDN_AGENTS_GIT_SHA:-}"
BUILD_TIME="${MDN_AGENTS_BUILD_TIME:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"

if [[ ! "$IMAGE_TAG" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]]; then
  echo "ECS deployment requires a valid MDN_AGENTS_IMAGE_TAG" >&2
  exit 1
fi
if [[ ! "$GIT_SHA" =~ ^([0-9a-fA-F]{40}|[0-9a-fA-F]{64})$ ]]; then
  echo "ECS deployment requires the exact Git SHA via MDN_AGENTS_GIT_SHA" >&2
  exit 1
fi
if [[ ! -f "$LOCAL_COMPOSE" ]]; then
  echo "missing ECS compose file: $LOCAL_COMPOSE" >&2
  exit 1
fi

for cmd in ssh scp; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ecs-deploy requires $cmd" >&2
    exit 1
  fi
done

ssh "$REMOTE_HOST" "mkdir -p '$REMOTE_ROOT' && chmod 0750 '$REMOTE_ROOT'"
scp -q "$LOCAL_COMPOSE" "$REMOTE_HOST:$REMOTE_ROOT/docker-compose.yml"

ssh "$REMOTE_HOST" \
  "REMOTE_ROOT=$(printf '%q' "$REMOTE_ROOT") COMPOSE_PROJECT=$(printf '%q' "$COMPOSE_PROJECT") IMAGE_TAG=$(printf '%q' "$IMAGE_TAG") GIT_SHA=$(printf '%q' "$GIT_SHA") BUILD_TIME=$(printf '%q' "$BUILD_TIME") bash -s" <<'REMOTE'
set -euo pipefail

ENV_FILE="$REMOTE_ROOT/.env"
if [[ ! -f "$ENV_FILE" || -L "$ENV_FILE" ]]; then
  echo "$ENV_FILE must already exist as a regular 0600 file on the ECS host" >&2
  exit 1
fi
chmod 0600 "$ENV_FILE"

set_env() {
  local key="$1"
  local value="$2"
  if grep -q "^${key}=" "$ENV_FILE"; then
    sed -i "s#^${key}=.*#${key}=${value}#" "$ENV_FILE"
  else
    printf '%s=%s\n' "$key" "$value" >> "$ENV_FILE"
  fi
}

set_env MDN_AGENTS_IMAGE_TAG "$IMAGE_TAG"
set_env MDN_AGENTS_GIT_SHA "$GIT_SHA"
set_env MDN_AGENTS_BUILD_TIME "$BUILD_TIME"
chmod 0600 "$ENV_FILE"

cd "$REMOTE_ROOT"
docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" pull api
docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" up -d postgres
docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" up -d --force-recreate api

version_json=""
for _attempt in $(seq 1 30); do
  if version_json="$(curl -fsS http://127.0.0.1:8787/api/deployment/version 2>/dev/null)"; then
    break
  fi
  sleep 2
done
if [[ -z "$version_json" ]]; then
  echo "failed to query MDN Agents /api/deployment/version on ECS host" >&2
  docker compose -p "$COMPOSE_PROJECT" logs --tail=50 api >&2 || true
  exit 1
fi

docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" up -d --force-recreate worker

actual_tag="$(printf '%s\n' "$version_json" | jq -r '.image_tag // empty')"
actual_sha="$(printf '%s\n' "$version_json" | jq -r '.git_sha // empty')"
if [[ "$actual_tag" != "$IMAGE_TAG" || "$actual_sha" != "$GIT_SHA" ]]; then
  echo "ECS deployment version mismatch: expected tag=$IMAGE_TAG sha=$GIT_SHA, got $version_json" >&2
  exit 1
fi

curl -fsS http://127.0.0.1:8787/healthz >/dev/null
docker compose -p "$COMPOSE_PROJECT" ps
printf 'ECS deployment verified: tag=%s sha=%s\n' "$actual_tag" "$actual_sha"
REMOTE
