
#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: $0 <phone> <password>" >&2
  exit 2
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLIENT="${ROOT_DIR}/build/gateway_forwarding_client"
GATEWAY_HOST="${GATEWAY_HOST:-127.0.0.1}"
GATEWAY_PORT="${GATEWAY_PORT:-8080}"

if [[ ! -x "$CLIENT" ]]; then
  echo "Missing $CLIENT; run ./build.sh first." >&2
  exit 1
fi

exec "$CLIENT" "$GATEWAY_HOST" "$GATEWAY_PORT" "$1" "$2"
