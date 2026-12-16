#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-${ROOT_DIR}/build}"
JOBS="${JOBS:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)}"
OUTPUT="${1:-${ROOT_DIR}/bench_cpp20.csv}"

cmake --build "$BUILD_DIR" --parallel "$JOBS" --target coroutine_bench
TMP_OUTPUT="$(mktemp)"
trap 'rm -f "$TMP_OUTPUT"' EXIT
"${BUILD_DIR}/coroutine_bench" > "$TMP_OUTPUT"

if [[ -s "$OUTPUT" ]]; then
  tail -n +2 "$TMP_OUTPUT" >> "$OUTPUT"
else
  cp "$TMP_OUTPUT" "$OUTPUT"
fi

cat "$TMP_OUTPUT"
echo "[BENCH] appended result to: $OUTPUT"
