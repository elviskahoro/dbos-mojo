#!/usr/bin/env bash
# Usage: MOJO=/path/to/mojo ./run-tests.sh [test files]   (no Python needed; needs libsqlite3)
set -e
cd "$(dirname "$0")"
tests=("$@"); [ ${#tests[@]} -eq 0 ] && tests=(test_*.mojo)
for t in "${tests[@]}"; do echo "== $t"; "${MOJO:-mojo}" run "$t" 2>&1 | grep -v Crashpad; done
