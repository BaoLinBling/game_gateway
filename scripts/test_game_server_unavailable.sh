
#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: $0 <phone> <password>" >&2
  exit 2
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/deploy/docker-compose.yml"
CLIENT="${ROOT_DIR}/build/gateway_forwarding_client"
METRICS_URL="${METRICS_URL:-http://127.0.0.1:9090/metrics}"
COMPOSE=(docker compose -f "$COMPOSE_FILE")
LOG_FILE="$(mktemp)"
GAME_SERVER_STOPPED=false

command -v docker >/dev/null 2>&1 || { echo "docker is required" >&2; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "Docker Compose v2 is required" >&2; exit 1; }
if [[ ! -x "$CLIENT" ]]; then
  echo "Missing $CLIENT; run ./build.sh first." >&2
  rm -f "$LOG_FILE"
  exit 1
fi

if ! "${COMPOSE[@]}" ps --status running --services | grep -qx 'game_server'; then
  echo "game_server must already be running; refusing to change its initial state." >&2
  rm -f "$LOG_FILE"
  exit 1
fi

cleanup() {
  if [[ "$GAME_SERVER_STOPPED" == true ]]; then
    echo "[CLEANUP] restoring game_server"
    "${COMPOSE[@]}" start game_server >/dev/null || true
  fi
  rm -f "$LOG_FILE"
}
trap cleanup EXIT

# The client logs in, waits 10 seconds (longer than the configured heartbeat
# timeout), then sends a forwarding request expected to fail with HTTP-like 503.
"$CLIENT" 127.0.0.1 8080 "$1" "$2" 0 10000 503 >"$LOG_FILE" 2>&1 &
CLIENT_PID=$!
LOGIN_OK=false
for _ in $(seq 1 100); do
  if grep -q '^LOGIN_OK ' "$LOG_FILE"; then
    LOGIN_OK=true
    break
  fi
  if ! kill -0 "$CLIENT_PID" 2>/dev/null; then
    break
  fi
  sleep 0.1
done
if [[ "$LOGIN_OK" != true ]]; then
  cat "$LOG_FILE" >&2
  echo "E2E client did not complete login; game_server was not stopped." >&2
  exit 1
fi

"${COMPOSE[@]}" stop -t 0 game_server
GAME_SERVER_STOPPED=true
if ! wait "$CLIENT_PID"; then
  cat "$LOG_FILE" >&2
  echo "Expected the E2E client to receive forwarding failure code 503." >&2
  exit 1
fi
cat "$LOG_FILE"

"${COMPOSE[@]}" start game_server
GAME_SERVER_STOPPED=false
for _ in $(seq 1 60); do
  HEALTHY="$(curl -fsS "$METRICS_URL" 2>/dev/null | awk '$1 == "gateway_gameserver_healthy_nodes" {print $2; exit}' || true)"
  if [[ "${HEALTHY:-}" =~ ^[0-9]+([.][0-9]+)?$ ]] && awk -v n="$HEALTHY" 'BEGIN {exit !(n >= 1)}'; then
    echo "GameServer recovered; healthy_nodes=${HEALTHY}"
    exit 0
  fi
  sleep 1
done

echo "GameServer did not return to healthy state within 60 seconds" >&2
exit 1
