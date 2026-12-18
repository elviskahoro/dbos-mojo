#!/usr/bin/env bash
# Admin server smoke test.
set -e
cd "$(dirname "$0")"
M="${MOJO:-mojo}"; export DBOS_DATABASE_URL="${DBOS_TEST_URL:-sqlite:/tmp/dbos_engine_test.db}"
"$M" run seed.mojo 2>&1 | grep -v Crashpad || true
PORT=$((20000 + RANDOM % 20000)); N=9
"$M" run serve.mojo "$PORT" "$N" >/tmp/dbos_server.log 2>&1 &
pid=$!
trap 'kill $pid 2>/dev/null || true' EXIT
for i in $(seq 1 100); do curl -s "http://127.0.0.1:$PORT/dbos-healthz" >/dev/null 2>&1 && break; sleep 0.3; done
get() { curl -s "http://127.0.0.1:$PORT$1"; }
post() { curl -s -X POST "http://127.0.0.1:$PORT$1"; }
# one request (the health probe above) is already consumed
get /dbos-healthz | grep -q healthy || { echo "health"; exit 1; }
get "/workflows?name=slowwf&limit=5" | grep -q '"workflow_id":"dl2"' || { echo "list"; exit 1; }
get "/workflows?executor=local&start_ms=0&end_ms=99999999999999&offset=0" | grep -q '"workflow_id":"dl2"' || { echo "filters"; exit 1; }
get /workflows/dl2/events | grep -q '{' || { echo "events"; exit 1; }
get /workflows/dl2 | grep -q '"status"' || { echo "get"; exit 1; }
get /workflows/dl2/steps | grep -q 'function_name' || { echo "steps"; exit 1; }
post /workflows/dl2/cancel >/dev/null
get /workflows/nope | grep -q unknown || { echo "404"; exit 1; }
wait $pid 2>/dev/null || true
echo ok
