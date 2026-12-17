# dbos-mojo

Native Mojo port of the core of DBOS durable objects and workflow checkpointing
(reference: `vendor/dbos-transact-py/dbos/_durable_object.py`).

- `journal.mojo`: append-only journal store (object state + step outputs), replayed on open.
- `durable.mojo`: `Workflow` (step replay), `DurableObject` (get/set/keys/clear, checkpointed `set_step`/`incr_step`).
- `test_durable.mojo`: crash/resume test. Run: `mojo run test_durable.mojo` (Mojo 1.3).

Not yet ported: Postgres/SQLite backend, queues, serialization formats beyond strings, concurrency control (single writer assumed).
