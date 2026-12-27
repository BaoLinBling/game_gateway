#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/deploy/docker-compose.yml"

command -v docker >/dev/null 2>&1 || { echo "docker is required" >&2; exit 1; }
docker compose version >/dev/null 2>&1 || {
  echo "Docker Compose v2 (docker compose) is required" >&2
  exit 1
}


echo "[STOP] stopping Game Gateway stack (containers and persistent data are retained)"
docker compose -f "$COMPOSE_FILE" stop
echo "[STOP] stopped; no containers, volumes, or bind-mounted data were removed"
