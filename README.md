# dbos-mojo

DBOS **durable objects** in Mojo: per-object key/value state that survives restarts, with
writes inside a workflow checkpointed so they apply exactly once on replay.
Reference: `vendor/dbos-transact-py/dbos/_durable_object.py`. Everything else in DBOS
(queues, scheduler, messaging, recovery engine) was deliberately left out; an earlier broader
port is in git history (commit "workflow engine with queues, recovery...").

| Module | What it is |
| --- | --- |
| `durable.mojo` | `DurableObject(name, id)`: `get`, `set`, `get_many`, `set_many` (one transaction), `keys`, `clear`, `clear_all`, plus checkpointed `set_step` / `incr_step`. `Workflow(id)` numbers steps so replays reuse recorded results. |
| `store.mojo` | `Store` trait: object state, step outputs, `begin`/`commit`/`rollback` |
| `db.mojo` | `Db`: Turso (`pyturso`, SQLite-compatible) or Postgres (`psycopg`), chosen by URL. A step's record and the object write commit atomically |
| `journal.mojo` | dependency-free append-only file `Store` (no multi-record transactions) |

```mojo
var db = Db("sqlite:/tmp/app.db")        # or Db("postgresql://user@host/db")
var cart = DurableObject("Cart", "user-1")
cart.set(db, "owner", "ada")             # plain write
var wf = Workflow("checkout-42")         # inside a workflow: each write is a step
var n = cart.incr_step(db, wf, "items")  # re-running the workflow returns the recorded value
```

## Setup and tests

Needs `MOJO_PYTHON` (Python with `pyturso`, `psycopg[binary]`) and `MOJO_PYTHON_LIBRARY` (path to `libpython3.x.so`), or Mojo aborts with `symbol not found: PyRun_SimpleString`. The journal backend needs neither. See `../LEARNINGS.md`.

```
MOJO=.venv/bin/mojo PY=.venv/bin/python LIBPY=/usr/lib64/libpython3.13.so.1.0 ./run-tests.sh
DBOS_TEST_URL=postgresql://user@host:5433/db ./run-tests.sh test_store.mojo   # Postgres (UTF8 database!)
```

## Not ported from the Python durable objects

Async variants, serialization formats (values are strings), the `@DBOS.durable_object` class decorator, workflow/context integration beyond `Workflow` step numbering.
