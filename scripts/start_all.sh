#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/deploy/docker-compose.yml"
NETWORK_NAME="game_default_net"

command -v docker >/dev/null 2>&1 || { echo "docker is required" >&2; exit 1; }
for binary in "${ROOT_DIR}/build/game_gateway" "${ROOT_DIR}/build/game_server"; do
  if [[ ! -x "$binary" ]]; then
    echo "Missing executable: $binary" >&2
    echo "Run ./build.sh from the project root before starting the stack." >&2
    exit 1
  fi
done
docker compose version >/dev/null 2>&1 || {
  echo "Docker Compose v2 (docker compose) is required" >&2
  exit 1
}

if ! docker network inspect "$NETWORK_NAME" >/dev/null 2>&1; then
  echo "[START] creating external Docker network: $NETWORK_NAME"
  docker network create "$NETWORK_NAME" >/dev/null
fi

echo "[START] starting Game Gateway stack"
docker compose -f "$COMPOSE_FILE" up -d --build
echo "[START] stack started; inspect with: docker compose -f deploy/docker-compose.yml ps"
