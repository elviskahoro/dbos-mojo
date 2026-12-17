# dbos-mojo

Native Mojo port of the core of DBOS durable objects and workflow checkpointing
(reference: `vendor/dbos-transact-py/dbos/_durable_object.py`).

- `store.mojo`: `Store` trait (object state, step outputs, `begin`/`commit`).
- `turso_store.mojo`: Turso (SQLite-compatible) backend via Python interop (`pyturso`). An object write and its step checkpoint commit in one transaction.
- `journal.mojo`: dependency-free append-only file backend (no atomic multi-record transactions).
- `durable.mojo`: `Workflow` (step replay) and `DurableObject` (get/set/keys/clear, checkpointed `set_step`/`incr_step`), generic over `Store`.

## Run tests

```
uv venv .venv && uv pip install --python .venv/bin/python mojo pyturso \
  --extra-index-url https://modular.gateway.scarf.sh/simple/
export MOJO_PYTHON=$PWD/.venv/bin/python MOJO_PYTHON_LIBRARY=<path to libpython3.x.so>
.venv/bin/mojo run test_durable.mojo   # journal backend
.venv/bin/mojo run test_turso.mojo     # Turso backend
```

**Required for the Turso backend:** set `MOJO_PYTHON` (the Python with `pyturso` installed) and `MOJO_PYTHON_LIBRARY` (path to `libpython3.x.so`, e.g. `/usr/lib64/libpython3.13.so.1.0` on Amazon Linux). Without them Mojo aborts with `symbol not found: PyRun_SimpleString`. The journal backend needs neither.

Not yet ported: Postgres backend, queues, non-string serialization, multi-process concurrency control.
