# dbos-mojo

Native Mojo port of DBOS durable execution (reference: `vendor/dbos-transact-py/dbos`).

| Module | What it is |
| --- | --- |
| `engine.mojo` | `Engine` + `Ctx`: workflows, steps (retries, recorded errors), durable sleep, send/recv, events, queues (priority, dedup, worker/global concurrency, rate limit), recovery, cancel/resume/fork, deadlines, cron scheduling |
| `db.mojo` | `Db`: SQL backend over Python DB-API. Turso (`pyturso`, SQLite-compatible) or Postgres (`psycopg`), chosen by URL |
| `cron.mojo` | 5-field cron (`*`, `*/n`, ranges, lists), UTC, POSIX day-of-month/day-of-week rule |
| `json.mojo` | JSON for flat string lists/objects |
| `durable.mojo`, `store.mojo` | `DurableObject` (get/set/`get_many`/`set_many` (one transaction)/keys/clear/`clear_all`, checkpointed `set_step`/`incr_step`) over a `Store` trait |
| `codec.mojo` | Typed values: `Codec` trait with `StringC`, `IntC`, `FloatC`, `BoolC`; write your own for structs. `get_as[C]` / `set_as[C]` / `set_step_as[C]` on `DurableObject`; decoding raises on a mistyped value |
| `journal.mojo` | dependency-free append-only file `Store` (no atomic multi-record transactions) |

```mojo
def charge(arg: String) raises -> String: ...      # steps: def(String) raises thin -> String

def order(mut ctx: Ctx, input: String) raises -> String:   # workflows
    var receipt = ctx.step("charge", charge, input, max_attempts=3)
    ctx.sleep(60_000)                                       # durable
    return receipt

var e = Engine(Db("sqlite:/tmp/app.db"))      # or Db("postgresql://user@host/db")
e.register("order", order)
_ = e.start("order", "order-123", "payload")  # same id again returns the recorded result
_ = e.recover()                               # after a crash: resume PENDING workflows
```

## Setup and tests

The Turso and Postgres backends use Mojo's Python interop, so **`MOJO_PYTHON` (a Python with `pyturso` and `psycopg[binary]`) and `MOJO_PYTHON_LIBRARY` (path to `libpython3.x.so`) must be set**. Without them Mojo aborts with `symbol not found: PyRun_SimpleString`. The journal backend needs neither.

```
uv venv .venv && uv pip install --python .venv/bin/python mojo pyturso 'psycopg[binary]' \
  --extra-index-url https://modular.gateway.scarf.sh/simple/
MOJO=.venv/bin/mojo PY=.venv/bin/python LIBPY=/usr/lib64/libpython3.13.so.1.0 ./run-tests.sh
```

Run the engine suite on Postgres with `DBOS_TEST_URL=postgresql://user@host:5433/db ./run-tests.sh test_engine.mojo test_store.mojo`.
The Postgres database must be `UTF8` (`createdb -E UTF8 -T template0`); with `SQL_ASCII` psycopg returns bytes and strings come back as `b'..'`.

## Differences from DBOS / not ported

- Workflows run synchronously in the calling process (no thread pool, no async); `dispatch` runs claimed workflows one after another. Claims are race-safe (conditional `UPDATE`), so several processes can dispatch one queue.
- At-least-once steps, as in DBOS: a crash between a step's side effect and its checkpoint re-runs the step.
- Values are typed through `Codec`s (string, int, float, bool built in; structs via a user codec). Encoding is plain text, not DBOS's pickle/portable-JSON formats, so the data is not readable by Python DBOS. JSON helpers cover flat string lists/objects only.
- Not ported: child workflow API, streams, patching/versioning, debouncer, external storage, Kafka, roles, admin server, CLI, schema migrations, executor-version routing, workflow deadlines on running steps (checked at step boundaries only).
