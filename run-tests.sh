#!/usr/bin/env bash
# Usage: MOJO=/path/to/mojo PY=/path/to/python LIBPY=/path/to/libpython3.x.so ./run-tests.sh [test files]
set -e
cd "$(dirname "$0")"
export MOJO_PYTHON="${PY:?set PY to a python with pyturso+psycopg}"
export MOJO_PYTHON_LIBRARY="${LIBPY:?set LIBPY to libpython3.x.so}"
tests=("$@"); [ ${#tests[@]} -eq 0 ] && tests=(test_*.mojo)
for t in "${tests[@]}"; do echo "== $t"; "${MOJO:-mojo}" run "$t" 2>&1 | grep -v Crashpad; done
