#!/usr/bin/env bash
set -euo pipefail

REMOTE_HOST="${MDN_AGENTS_ECS_HOST:-mdn-agents-tokyo}"
REMOTE_ROOT="${MDN_AGENTS_ECS_ROOT:-/opt/mdn-agents}"
COMPOSE_PROJECT="${MDN_AGENTS_ECS_COMPOSE_PROJECT:-mdn-agents}"
LOCAL_COMPOSE="${MDN_AGENTS_ECS_COMPOSE_FILE:-deploy/ecs/docker-compose.yml}"
IMAGE_TAG="${MDN_AGENTS_IMAGE_TAG:-}"
GIT_SHA="${MDN_AGENTS_GIT_SHA:-}"
BUILD_TIME="${MDN_AGENTS_BUILD_TIME:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"

if [[ ! "$REMOTE_ROOT" =~ ^/[A-Za-z0-9._/-]{1,200}$ || "$REMOTE_ROOT" == *".."* ]]; then
  echo "ECS deployment requires a safe absolute path in MDN_AGENTS_ECS_ROOT" >&2
  exit 1
fi
if [[ ! "$COMPOSE_PROJECT" =~ ^[a-z0-9][a-z0-9_-]{0,63}$ ]]; then
  echo "ECS deployment requires a valid MDN_AGENTS_ECS_COMPOSE_PROJECT" >&2
  exit 1
fi
if [[ ! "$IMAGE_TAG" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]]; then
  echo "ECS deployment requires a valid MDN_AGENTS_IMAGE_TAG" >&2
  exit 1
fi
if [[ ! "$GIT_SHA" =~ ^([0-9a-fA-F]{40}|[0-9a-fA-F]{64})$ ]]; then
  echo "ECS deployment requires the exact Git SHA via MDN_AGENTS_GIT_SHA" >&2
  exit 1
fi
if [[ ! "$BUILD_TIME" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]]; then
  echo "ECS deployment requires an ISO-8601 UTC timestamp in MDN_AGENTS_BUILD_TIME" >&2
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

ssh "$REMOTE_HOST" "REMOTE_ROOT=$(printf '%q' "$REMOTE_ROOT") bash -s" <<'PREP'
set -euo pipefail
mkdir -p "$REMOTE_ROOT"
chmod 0750 "$REMOTE_ROOT"
PREP

scp -q "$LOCAL_COMPOSE" "${REMOTE_HOST}:${REMOTE_ROOT}/docker-compose.yml"

ssh "$REMOTE_HOST" \
  "REMOTE_ROOT=$(printf '%q' "$REMOTE_ROOT") COMPOSE_PROJECT=$(printf '%q' "$COMPOSE_PROJECT") IMAGE_TAG=$(printf '%q' "$IMAGE_TAG") GIT_SHA=$(printf '%q' "$GIT_SHA") BUILD_TIME=$(printf '%q' "$BUILD_TIME") bash -s" <<'REMOTE'
set -euo pipefail
umask 077

for remote_cmd in docker curl jq; do
  if ! command -v "$remote_cmd" >/dev/null 2>&1; then
    echo "ECS host requires $remote_cmd" >&2
    exit 1
  fi
done

ENV_FILE="$REMOTE_ROOT/.env"
if [[ ! -f "$ENV_FILE" || -L "$ENV_FILE" ]]; then
  echo "$ENV_FILE must already exist as a regular non-symlink 0600 file on the ECS host" >&2
  exit 1
fi
if [[ "$(stat -c '%u' "$ENV_FILE")" != "$(id -u)" ]]; then
  echo "$ENV_FILE must be owned by the deployment user" >&2
  exit 1
fi
chmod 0600 "$ENV_FILE"

bind_ip="$(sed -n 's/^MDN_AGENTS_API_BIND_IP=//p' "$ENV_FILE" | tail -n 1)"
if [[ -z "$bind_ip" || "$bind_ip" == "127.0.0.1" || "$bind_ip" == "0.0.0.0" ]]; then
  echo "MDN_AGENTS_API_BIND_IP in $ENV_FILE must be set to a distinct non-loopback private VPC IP" >&2
  exit 1
fi

set_env() {
  local key="$1"
  local value="$2"
  local tmp_file
  tmp_file="$(mktemp "${ENV_FILE}.tmp.XXXXXX")"
  awk -v k="$key" -v v="$value" '
    BEGIN { updated = 0 }
    index($0, k "=") == 1 { print k "=" v; updated = 1; next }
    { print }
    END { if (!updated) print k "=" v }
  ' "$ENV_FILE" > "$tmp_file"
  chmod 0600 "$tmp_file"
  mv "$tmp_file" "$ENV_FILE"
}

set_env MDN_AGENTS_IMAGE_TAG "$IMAGE_TAG"
set_env MDN_AGENTS_GIT_SHA "$GIT_SHA"
set_env MDN_AGENTS_BUILD_TIME "$BUILD_TIME"

cd "$REMOTE_ROOT"
docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" pull api
docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" up -d postgres

docker volume create "${COMPOSE_PROJECT}_workspace-data" >/dev/null
docker run --rm -u 0 -v "${COMPOSE_PROJECT}_workspace-data:/data" debian:trixie-slim sh -c 'chown -R 1000:1000 /data'

docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" up -d --force-recreate api

api_container_id="$(docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" ps -q api)"
if [[ -z "$api_container_id" ]]; then
  echo "ECS API container is not running" >&2
  exit 1
fi
actual_image_id="$(docker inspect --format '{{.Image}}' "$api_container_id")"
baked_tag="$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.version"}}' "$actual_image_id")"
baked_sha="$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$actual_image_id")"
if [[ "$baked_tag" != "$IMAGE_TAG" || "$baked_sha" != "$GIT_SHA" ]]; then
  echo "ECS API baked OCI image mismatch: expected tag=$IMAGE_TAG sha=$GIT_SHA, got tag=${baked_tag:-missing} sha=${baked_sha:-missing}" >&2
  exit 1
fi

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

actual_tag="$(printf '%s\n' "$version_json" | jq -r '.image_tag // empty')"
actual_sha="$(printf '%s\n' "$version_json" | jq -r '.git_sha // empty')"
if [[ "$actual_tag" != "$IMAGE_TAG" || "$actual_sha" != "$GIT_SHA" ]]; then
  echo "ECS deployment version mismatch: expected tag=$IMAGE_TAG sha=$GIT_SHA, got $version_json" >&2
  exit 1
fi

curl -fsS http://127.0.0.1:8787/healthz >/dev/null

# Roll worker only after API baked OCI labels, runtime version, and /healthz are verified
docker compose -p "$COMPOSE_PROJECT" --env-file "$ENV_FILE" up -d --force-recreate worker

docker compose -p "$COMPOSE_PROJECT" ps
printf 'ECS deployment verified: image=%s tag=%s sha=%s\n' "$actual_image_id" "$actual_tag" "$actual_sha"
REMOTE
