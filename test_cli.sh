#!/usr/bin/env bash
# CLI smoke test; seeds its own workflow.
set -e
cd "$(dirname "$0")"
M="${MOJO:-mojo}"; export DBOS_DATABASE_URL="${DBOS_TEST_URL:-sqlite:/tmp/dbos_engine_test.db}"
"$M" run seed.mojo 2>&1 | grep -v Crashpad || true
run() { "$M" run cli.mojo "$@" 2>&1 | grep -v Crashpad; }
out=$(run get dl2);        echo "$out" | grep -q '"status":"CANCELLED"' || { echo "get failed: $out"; exit 1; }
out=$(run list --status CANCELLED --name slowwf); echo "$out" | grep -q '"workflow_id":"dl2"' || { echo "list failed: $out"; exit 1; }
out=$(run resume dl2);     [ "$out" = resumable ] || { echo "resume failed: $out"; exit 1; }
out=$(run get dl2);        echo "$out" | grep -q '"status":"PENDING"' || { echo "resume state: $out"; exit 1; }
out=$(run cancel dl2);     [ "$out" = cancelled ] || { echo "cancel failed: $out"; exit 1; }
out=$(run steps dl2);      echo "$out" | grep -q 'function_name' || { echo "steps failed: $out"; exit 1; }
out=$(run delete dl2);      [ "$out" = 1 ] || { echo "delete failed: $out"; exit 1; }
out=$(run gc --keep 100000); [ "$out" = 0 ] || { echo "gc failed: $out"; exit 1; }
echo ok
