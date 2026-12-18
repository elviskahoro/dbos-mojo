#!/usr/bin/env bash
# Usage: MOJO=/path/to/mojo ./run-tests.sh [test files]   (no Python needed; needs libsqlite3)
set -e
cd "$(dirname "$0")"
tests=("$@"); [ ${#tests[@]} -eq 0 ] && tests=(test_*.mojo test_cli.sh test_server.sh)
for t in "${tests[@]}"; do echo "== $t"; if [[ $t == *.sh ]]; then MOJO="${MOJO:-mojo}" bash "$t"; else "${MOJO:-mojo}" run "$t"; fi 2>&1 | grep -v Crashpad; done
