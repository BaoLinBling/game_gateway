#!/usr/bin/env bash
set -euo pipefail


ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BUILD_DIR="${BUILD_DIR:-${ROOT_DIR}/build}"

cmake --build "$BUILD_DIR" --target network_codec_tests --parallel "${JOBS:-2}"
ctest --test-dir "$BUILD_DIR" --output-on-failure -R '^network_codec_tests$'
