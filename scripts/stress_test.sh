#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLIENT="${ROOT_DIR}/build/stress_client"

usage() {
  cat <<USAGE
Usage: $0 <connections> <heartbeat_ms> <host> <port> [uid_mode] [disconnect_mode] [delay_mode] [repeat_login_mode] [rpc_interval_ms]

This wrapper invokes the current protocol-aware C++ stress_client. It does not
use the retired raw-string Python socket test.
USAGE
}


if (($# == 1)) && [[ "$1" == "-h" || "$1" == "--help" ]]; then usage; exit 0; fi
if (($# < 4 || $# > 9)); then usage >&2; exit 2; fi
if [[ ! -x "$CLIENT" ]]; then
  echo "Missing $CLIENT; run ./build.sh first." >&2
  exit 1
fi
exec "$CLIENT" "$@"
