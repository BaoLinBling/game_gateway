#!/usr/bin/env bash
set -euo pipefail


ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="${BUILD_DIR:-${ROOT_DIR}/build}"
BUILD_TYPE="${BUILD_TYPE:-Release}"
JOBS="${JOBS:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)}"
TARGETS=()

usage() {
  cat <<USAGE
Usage: ./build.sh [options]

Options:
  --build-dir DIR    CMake build directory (default: ./build)
  --build-type TYPE  Debug, Release, RelWithDebInfo, or MinSizeRel (default: Release)
  --jobs N          Parallel build jobs (default: detected CPU count)
  --target NAME     Build only the named CMake target (may be repeated)
  -h, --help        Show this help

The project uses C++20 as declared by CMakeLists.txt. This script does not
inject a competing -std flag and does not delete or clean the build directory.
USAGE
}

while (($#)); do
  case "$1" in
    --build-dir)
      [[ $# -ge 2 ]] || { echo "Missing value for --build-dir" >&2; exit 2; }
      BUILD_DIR="$2"; shift 2 ;;
    --build-type)
      [[ $# -ge 2 ]] || { echo "Missing value for --build-type" >&2; exit 2; }
      BUILD_TYPE="$2"; shift 2 ;;
    --jobs|-j)
      [[ $# -ge 2 ]] || { echo "Missing value for --jobs" >&2; exit 2; }
      JOBS="$2"; shift 2 ;;
    --target)
      [[ $# -ge 2 ]] || { echo "Missing value for --target" >&2; exit 2; }
      TARGETS+=("$2"); shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ "$BUILD_DIR" != /* ]]; then
  BUILD_DIR="${ROOT_DIR}/${BUILD_DIR}"
fi

[[ "$JOBS" =~ ^[1-9][0-9]*$ ]] || { echo "--jobs must be a positive integer" >&2; exit 2; }
case "$BUILD_TYPE" in
  Debug|Release|RelWithDebInfo|MinSizeRel) ;;
  *) echo "Unsupported build type: $BUILD_TYPE" >&2; exit 2 ;;
esac

printf '[BUILD] source: %s\n' "$ROOT_DIR"
printf '[BUILD] directory: %s\n' "$BUILD_DIR"
printf '[BUILD] C++ standard: C++20 (from CMakeLists.txt)\n'
printf '[BUILD] type: %s | jobs: %s\n' "$BUILD_TYPE" "$JOBS"

cmake -S "$ROOT_DIR" -B "$BUILD_DIR" -DCMAKE_BUILD_TYPE="$BUILD_TYPE"
if ((${#TARGETS[@]})); then
  cmake --build "$BUILD_DIR" --parallel "$JOBS" --target "${TARGETS[@]}"
else
  cmake --build "$BUILD_DIR" --parallel "$JOBS"
fi
