# dbos-mojo

Native [Mojo](https://www.modular.com/mojo) port of [DBOS](https://github.com/dbos-inc/dbos-transact-py) durable execution: workflows, steps, queues, recovery, messaging, streams, child workflows, scheduling, tracing and a CLI/admin server. It has no Python dependency at runtime; SQLite (`libsqlite3`) and Postgres (`libpq`) are called over FFI.

This is an independent port of the Python SDK's behaviour, not affiliated with or endorsed by DBOS, Inc. It does not read or write the Python SDK's database format. Licensed MIT, like the SDK it follows (see [LICENSE](LICENSE)).

| Module | What it is |
| --- | --- |
| `engine.mojo` | `Engine` + `Ctx`: workflows, steps (retries, recorded errors; `step_as[In, Out]` for codec-typed arguments and results), durable sleep, send/recv, events, queues (priority, dedup, worker/global concurrency, rate limit), recovery, cancel/resume/fork, deadlines, cron scheduling |
| `db.mojo` | `Db`: native SQL backend over FFI, no Python: SQLite via `libsqlite3` (`sqlite:<path>`) or Postgres via `libpq` (`postgresql://...`) |
| `value.mojo` | `Value` (NULL/int/text), `P(...)` parameter lists, native clock (`now_ms`, `sleep_ms`) |
| `cron.mojo` | 5-field cron (`*`, `*/n`, ranges, lists), UTC, POSIX day-of-month/day-of-week rule |
| `json.mojo` | JSON for flat string lists/objects |
| `durable.mojo`, `store.mojo` | `DurableObject` (get/set/`get_many`/`set_many` (one transaction)/keys/clear/`clear_all`, checkpointed `set_step`/`incr_step`) over a `Store` trait |
| `codec.mojo` | Typed values: `Codec` trait with `StringC`, `IntC`, `FloatC`, `BoolC`; write your own for structs. `get_as[C]` / `set_as[C]` / `set_step_as[C]` on `DurableObject`; `Key[C]("name")` binds a key to its codec so `read`/`write`/`write_step` take the type from the key; decoding raises on a mistyped value |
| `migrations.mojo` | Ordered schema migrations; `Db` applies pending ones at open, serialized across processes, and records `schema_version` |
| `blobs.mojo` | External storage: `db.enable_blobs(dir, threshold)` keeps large inputs/outputs/step results as content-addressed files, with references in the database |
| `trace.mojo`, `tracing.mojo` | Tracing: `db.enable_tracing(app_id, semconv, attr_keys, attr_values)` makes the engine record a span per workflow and checkpointed operation (steps, sleep, send, recv, events, results). `TraceExporter(exporter).export(db)` ships them through [mojo-otel](../../mojo-otel) (OTAP/OTLP exporters or `InMemorySpanExporter`). A workflow, its steps and its child workflows share one trace; ids are deterministic. Only `tracing.mojo` needs mojo-otel |
| `archive.mojo` | `WorkflowArchive` trait, `FileArchive`, `archive_completed`, `garbage_collect_archived` (deletes only workflows the archive holds a current snapshot of), `read_archived` |
| `admin.mojo`, `cli.mojo`, `server.mojo`, `serve.mojo` | JSON views plus cancel/resume that need no registry; CLI (`mojo run cli.mojo list\|get\|steps\|cancel\|resume\|schema`); HTTP admin server over FFI sockets (`mojo run serve.mojo <port>`) |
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

Pure Mojo plus `libsqlite3.so.0` (and `libpq.so.5` for Postgres) on the loader path; no Python at runtime.

```
uv venv .venv && uv pip install --python .venv/bin/python mojo --extra-index-url https://modular.gateway.scarf.sh/simple/
MOJO=.venv/bin/mojo ./run-tests.sh
```

`test_tracing.mojo` needs [mojo-otel](https://github.com/elviskahoro/mojo-otel) cloned next to this repo (or set `MOJO_OTEL=/path/to/mojo-otel`); it is skipped without it.

```
```

Postgres (database must be `UTF8`): `DBOS_TEST_URL=postgresql://user@host:5433/db ./run-tests.sh test_engine.mojo test_store.mojo test_codec.mojo`.

### End-to-end checks

`e2e/e2e.sh` uses real processes: it `kill -9`s a worker mid-workflow and recovers it (every step runs exactly once), runs four processes dispatching one queue (no double claims), and sends traces over OTLP/HTTP to a real receiver and checks the trace tree. `MOJO=.venv/bin/mojo ./e2e/e2e.sh`, or `E2E_DB=postgresql://... ./e2e/e2e.sh` for Postgres. `dispatch` claims at most `max_tasks` (default 100) per call so concurrent dispatchers share a backlog.

## Differences from DBOS / not ported

- Workflows run synchronously in the calling process (no thread pool, no async); `dispatch` runs claimed workflows one after another. Claims are race-safe (conditional `UPDATE`), so several processes can dispatch one queue.
- At-least-once steps, as in DBOS: a crash between a step's side effect and its checkpoint re-runs the step.
- Values are typed through `Codec`s (string, int, float, bool built in; structs via a user codec). Encoding is plain text by design: this port is not meant to share a database with Python DBOS. JSON helpers cover flat string lists/objects only.
- Also in the engine: child workflows (`start_child`, `enqueue_child`, `get_result`; ids derive from the parent step, cancel propagates), streams (`write_stream`/`close_stream`, `read_stream`), patching (`patch`/`deprecate_patch`), app-version routing for queues and recovery (`Engine(db, executor, app_version)`), a debouncer (`debounce`/`run_debounced`), roles (`register(..., required_roles)`, `start(..., user, roles)`, identity inherited by children), and deadline checks right after each running step.
- Queues also support partition keys (`enqueue(partition_key=)`, `dispatch_partitions` with per-partition limits) and delayed enqueue (`delay_ms`). Retention: `delete_workflows`, `garbage_collect` (also `delete` and `gc` in the CLI).
- Tracing and archive are done: see the table. The archive is an independent implementation of the behaviour in the Python SDK's open contract (`_workflow_archive.py`); the Python SDK's own archive backends are in a proprietary package.
- Not ported:
  - **Kafka consumers.** An optional integration in the Python SDK that wraps a Kafka client library; deliberately left out.
  - **Interrupting a running step.** Steps run synchronously, so a deadline or cancel takes effect when the step returns, not mid-step.
  - **Pickle/portable-JSON payloads and sharing a database with Python DBOS** (out of scope by design).

## Upstream reference

`vendor/dbos-transact-py` is a [git subtree](https://github.com/git/git/tree/master/contrib/subtree) of the Python SDK (MIT, `dbos-inc/dbos-transact-py`) that this port follows, with its full upstream history. Pull the latest with `scripts/update-upstream.sh` (a tag or branch with `UPSTREAM_REF=...`), then `git diff` the merge to see what to port. Which upstream commit you are on: `git log --grep='git-subtree-dir: vendor/dbos-transact-py' -1`.

More on Mojo 1.3 quirks hit while building this: [docs/notes.md](docs/notes.md).
