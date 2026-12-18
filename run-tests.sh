#!/usr/bin/env bash
# Usage: MOJO=/path/to/mojo [MOJO_OTEL=/path/to/mojo-otel] ./run-tests.sh [test files]
# No Python needed; needs libsqlite3. test_tracing.mojo also needs the mojo-otel repo (default ../../mojo-otel)
# and is skipped without it.
set -e
cd "$(dirname "$0")"
OTEL="${MOJO_OTEL:-../../mojo-otel}"
if [ -d "$OTEL/src" ]; then mkdir -p .deps && ln -sfn "$(cd "$OTEL" && pwd)/src" .deps/mojo_otel; fi
tests=("$@"); [ ${#tests[@]} -eq 0 ] && tests=(test_*.mojo test_cli.sh test_server.sh)
for t in "${tests[@]}"; do
  echo "== $t"
  if [ "$t" = test_tracing.mojo ] && [ ! -e .deps/mojo_otel ]; then echo "skipped (no mojo-otel)"; continue; fi
  { if [[ $t == *.sh ]]; then MOJO="${MOJO:-mojo}" bash "$t"; else "${MOJO:-mojo}" run -I .deps "$t"; fi; } 2>&1 | grep -v Crashpad
done
