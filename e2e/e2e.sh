#!/usr/bin/env bash
# End-to-end checks with real processes: kill -9 recovery, concurrent dispatchers on one queue,
# and tracing over OTLP/HTTP to a real receiver. SQLite by default; set E2E_DB=postgresql://... for Postgres.
#   MOJO=/path/to/mojo ./e2e/e2e.sh
set -u
cd "$(dirname "$0")/.."
M="${MOJO:-mojo}"
OTEL="${MOJO_OTEL:-../../mojo-otel}"
[ -d "$OTEL/src" ] && mkdir -p .deps && ln -sfn "$(cd "$OTEL" && pwd)/src" .deps/mojo_otel
export E2E_DB="${E2E_DB:-sqlite:/tmp/dbos_e2e.db}"
fail=0
ok()   { echo "  ok   $1"; }
bad()  { echo "  FAIL $1"; fail=1; }
run()  { "$M" run -I .deps -I . e2e/worker.mojo "$@" 2>&1 | grep -v Crashpad; return "${PIPESTATUS[0]}"; }

if [[ $E2E_DB == sqlite:* ]]; then
  rm -f "${E2E_DB#sqlite:}"
  q() { python3 -I -c "import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute(sys.argv[2]).fetchone()[0])" "${E2E_DB#sqlite:}" "$1"; }
else
  psql_q() { psql "$E2E_DB" -Atqc "$1"; }
  psql "$E2E_DB" -qc "drop schema public cascade; create schema public" 2>/dev/null
  q() { psql_q "$1"; }
fi
q "SELECT 1" >/dev/null 2>&1 || { echo "cannot reach $E2E_DB"; exit 2; }
runs() { q "SELECT COALESCE((SELECT value FROM object_state WHERE name='runs' AND key='$1'),'0')"; }
status() { q "SELECT status FROM workflow_status WHERE id='$1'"; }

echo "1. kill -9 mid-workflow, then recover"
for k in 1 2; do
  DIE_AFTER=$k run crash "c$k" >/dev/null; rc=$?
  [ "$rc" = 137 ] && ok "c$k: process died (SIGKILL)" || bad "c$k: expected exit 137, got $rc"
  [ "$(status c$k)" = PENDING ] && ok "c$k: left PENDING" || bad "c$k: status $(status c$k)"
  [ "$(runs c$k.1)" = 1 ] && ok "c$k: step 1 ran once before the kill" || bad "c$k.1 ran $(runs c$k.1)"
  out=$(run recover); echo "$out" | grep -q "recovered 1" && ok "c$k: recovered" || bad "c$k: $out"
  [ "$(status c$k)" = SUCCESS ] && ok "c$k: SUCCESS after recovery" || bad "c$k: status $(status c$k)"
  for s in 1 2 3; do
    n=$(runs c$k.$s)
    if [ "$s" -le "$k" ]; then want=1; else want=1; fi
    [ "$n" = "$want" ] && ok "c$k.$s ran exactly $n time" || bad "c$k.$s ran $n times (want $want)"
  done
done

echo "2. four processes dispatching one queue"
run enqueue q 24 >/dev/null
rm -f /tmp/e2e_go /tmp/e2e_ready_d*
for p in 1 2 3 4; do (run dispatch q "d$p" > "/tmp/e2e_d$p.out") & done
for i in $(seq 1 300); do [ "$(ls /tmp/e2e_ready_d* 2>/dev/null | wc -l)" = 4 ] && break; sleep 0.2; done
touch /tmp/e2e_go
wait
total=0; for p in 1 2 3 4; do n=$(grep -o 'ran [0-9]*' /tmp/e2e_d$p.out | cut -d' ' -f2); total=$((total + ${n:-0})); echo "     d$p ran ${n:-?}"; done
[ "$total" = 24 ] && ok "24 workflows ran in total ($total)" || bad "ran $total, want 24"
busy=0; for p in 1 2 3 4; do n=$(grep -o 'ran [0-9]*' /tmp/e2e_d$p.out | cut -d' ' -f2); [ "${n:-0}" -gt 0 ] && busy=$((busy + 1)); done
[ "$busy" -ge 2 ] && ok "work was shared across $busy processes" || bad "only $busy process did any work (no contention exercised)"
[ "$(q "SELECT COUNT(*) FROM workflow_status WHERE queue='q' AND status='SUCCESS'")" = 24 ] && ok "all 24 SUCCESS" || bad "not all SUCCESS"
dup=$(q "SELECT COUNT(*) FROM object_state WHERE name='runs' AND key LIKE 'q%' AND value<>'1'")
[ "$dup" = 0 ] && ok "no step ran twice (no double claims)" || bad "$dup steps ran more than once"
[ "$(q "SELECT COUNT(*) FROM object_state WHERE name='runs' AND key LIKE 'q%'")" = 72 ] && ok "72 step executions (24 x 3)" || bad "step execution count"

echo "3. tracing over OTLP/HTTP to a real receiver"
PORT=$((20000 + RANDOM % 20000)); : > /tmp/e2e_otlp.bodies
python3 -I e2e/receiver.py "$PORT" /tmp/e2e_otlp.bodies & rpid=$!
sleep 1
run trace t1 "http://127.0.0.1:$PORT" | grep -q "exported 4" && ok "exported 4 spans" || bad "export count"
kill $rpid 2>/dev/null
python3 -I - <<'PY' && ok "receiver got a valid, correctly linked trace" || bad "trace content"
import json, sys
path, body = open("/tmp/e2e_otlp.bodies", "rb").read().split(b"\n")[0].split(b"\t", 1)
assert path == b"/v1/traces", path
d = json.loads(body)
spans = [s for rs in d["resourceSpans"] for ss in rs["scopeSpans"] for s in ss["spans"]]
res = d["resourceSpans"][0]["resource"]["attributes"]
assert any(a["key"] == "service.name" and a["value"]["stringValue"] == "dbos-mojo-e2e" for a in res), res
names = sorted(s["name"] for s in spans)
assert names == ["one", "three", "three", "two"], names
assert len({s["traceId"] for s in spans}) == 1, "one trace"
wf = next(s for s in spans if not s.get("parentSpanId"))
assert wf["name"] == "three"
for s in spans:
    if s is not wf:
        assert s["parentSpanId"] == wf["spanId"], s
    assert int(s["endTimeUnixNano"]) >= int(s["startTimeUnixNano"]) > 0
attrs = {a["key"]: list(a["value"].values())[0] for a in wf["attributes"]}
assert attrs["operationUUID"] == "t1" and attrs["operationType"] == "workflow" and attrs["applicationID"] == "e2e", attrs
PY
[ "$fail" = 0 ] && echo "ALL OK" || { echo "FAILED"; exit 1; }
