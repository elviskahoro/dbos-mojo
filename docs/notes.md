# Notes on Mojo 1.3 and this port (Mojo 1.3.0, SQLite 3.40, Postgres 17)

## Environment
- Install Mojo with `uv pip install mojo --extra-index-url https://modular.gateway.scarf.sh/simple/`. The "Failed to initialize Crashpad" line on every run is harmless; filter it.

## Mojo 1.3 syntax gotchas
- `len(String)` is rejected: use `s.byte_length()`, `len(s.codepoints())`. Slicing: `s[byte=n:]`.
- `str.split()` yields `StringSlice`, not `String`: wrap in `String(...)` before passing to `String` parameters.
- `fn` is `def`; functions-as-values need the `thin` type: `comptime StepFn = def(String) raises thin -> String`. A plain `def(...)` alias will not accept a named function.
- Traits: `trait Store:` with `...` bodies; implement with `struct X(Movable, Store)`; use as `def f[S: Store](mut s: S)`.
- `Dict` iteration: `for e in d.items(): e.key`. Popping needs a default: `d.pop(k, String())`.
- Unused `var x = String()` triggers a warning; declare `var x: String` and assign on all paths.

## Typed values
- Mojo 1.3 has no `extension Int(Trait)`, so builtins cannot gain methods. Use codec *types* instead: `trait Codec: comptime T: Copyable` with static `encode`/`decode`, used as `get_as[IntC](...)`. Struct values need `.copy()` after `Optional.value()`.

## Database / DBOS design
- Replay model: step ids are a per-execution counter; a recorded output short-circuits the write. Steps are at-least-once.
- A swallowed query error looked like "no recorded step" and silently re-ran steps; when changing the schema, check `step_output` lookups still succeed.

## Process

## Native SDK (no Python)
- FFI: `OwnedDLHandle("libsqlite3.so.0").call["fn", Ret](args...)`. Pass pointers as `Int` addresses (`Int(buf.unsafe_ptr())`); out-params are a `List[Int]` slot. Keep each buffer alive past the call (`_ = len(buf)`), since Mojo frees values after last use. `Pointer[mut=False, UInt8, MutUntrackedOrigin](unsafe_from_address=a)[unsafe_offset=i]` reads C memory. `alloc` takes a `Layout`, not a count.
- `UnsafePointer` is not in the prelude or `std.memory` in 1.3; `Pointer[...]` and `Int` addresses work.
- Native clock: `external_call["clock_gettime", Int32](Int32(0), Int(ts.unsafe_ptr()))` with a `List[Int](length=2, fill=0)`. Env: `from std.os import getenv`.
- `@implicit def __init__` on `Value` lets `P("a", 3)` mix String/Int; `def P(*vs: Value)`.
- Destructor is `def __deinit__(deinit self)` (`__del__` is deprecated).
- Store trait reads are non-`mut`, so `Db.query` cannot mutate the connection; `run` returns `(rows, affected)` instead of caching the count.
- Generic `Codec.T` must be `Copyable & Deinitable`, or temporaries of that type fail with "abandoned without being explicitly destroyed". `ImplicitlyDestructible` does not exist in 1.3.
- Self-referential function types work: `struct Ctx: var fns: ArcPointer[Dict[String, def(mut Self, String) raises thin -> String]]` lets a context run other registered workflows (child workflows) without a circular alias.
- Nested `def` cannot capture locals in 1.3 ("Could not infer capture convention"); use module-level functions.
- Raw sockets via `external_call["socket"|"bind"|"listen"|"accept"|"recv"|"send"]`. Use `recv`/`send`, not `read`/`write` (those clash with stdlib declarations and fail lowering). **Keep buffers alive past the call** (`_ = len(buf)`): the sockaddr list was freed after `Int(ptr)` and `bind` silently bound a random port.
- Tests sharing one Postgres database must seed their own rows; `test_codec`/`test_store` delete `step_output`.
- Schema changes go through `migrations.mojo` (append-only). A migration that is not idempotent (ALTER ADD COLUMN) fails if its version row is deleted by hand.
- mojo-otel is used by symlink: `dbos-mojo/.deps/mojo_otel -> <mojo-otel>/src`, run with `mojo run -I .deps` (`run-tests.sh` creates the link from `$MOJO_OTEL`, default `../../mojo-otel`, and skips `test_tracing.mojo` without it). Build spans yourself (`Span(name, trace_id, span_id)` + times) and call `exporter.emit`/`flush`; `ActiveSpan` always stamps `now`, so it cannot replay recorded times.
- Tracing hook point: every checkpointed operation goes through `Ctx._record`, so one call there spans all of them; steps set `op_start` before running. Keep tracing failures from failing workflows (`try/except: pass`).
- Archive: log `(wf_id, archive_id, completed_at)` and compare with the workflow's current `updated_at` so a workflow that changed after archiving is re-archived before retention may delete it.
- Dispatching with no cap lets the fastest process claim the whole backlog; `dispatch(max_tasks=100)` mirrors DBOS's `max_tasks_per_iteration`. A start barrier (ready files + go file) is needed to test real contention because Mojo compile times differ per process.
- `HttpTraceExporter(endpoint)` appends `/v1/traces` itself; pass the base URL.
