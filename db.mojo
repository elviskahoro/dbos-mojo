"""Native SQL backend over FFI, no Python: SQLite (`libsqlite3`) or Postgres (`libpq`).

`Db("sqlite:/path.db")` / `Db("sqlite::memory:")` / `Db("postgresql://user@host/db")`. SQL uses `?` placeholders and only constructs valid in
SQLite and Postgres (`INSERT .. ON CONFLICT .. DO UPDATE`). Writes join the open transaction
(`begin` .. `commit`) or autocommit when none is open. `Db` is cheap to copy: copies share one connection.
"""
from std.ffi import OwnedDLHandle, c_int
from std.memory import ArcPointer
from store import Store
from migrations import migrations
from blobs import BlobStore
from trace import TraceBuffer
from value import Value, Row, Rows, P

comptime _ROW = 100
comptime _DONE = 101


def _cbuf(s: String) -> List[UInt8]:
    """NUL-terminated copy of `s` (never an empty/null buffer)."""
    var b = List[UInt8]()
    for x in s.as_bytes():
        b.append(x)
    b.append(0)
    return b^


def _cstr(addr: Int, n: Int) -> String:
    if addr == 0 or n <= 0:
        return String()
    var p = Pointer[mut=False, UInt8, MutUntrackedOrigin](unsafe_from_address=addr)
    var out = List[UInt8]()
    for i in range(n):
        out.append(p[unsafe_offset=i])
    return String(unsafe_from_utf8=Span(out))


def _cstr0(addr: Int) -> String:
    if addr == 0:
        return String()
    var p = Pointer[mut=False, UInt8, MutUntrackedOrigin](unsafe_from_address=addr)
    var n = 0
    while p[unsafe_offset=n] != 0:
        n += 1
    return _cstr(addr, n)


def _open_pq() raises -> OwnedDLHandle:
    try:
        return OwnedDLHandle("libpq.so.5")
    except:
        return OwnedDLHandle("libpq.so.private17-5")  # Amazon Linux's private libpq


def _pg_sql(sql: String) -> String:
    """`?` placeholders -> `$1, $2, ...` (outside single-quoted literals)."""
    var out = String()
    var n = 0
    var quoted = False
    for c in sql.codepoint_slices():
        if c == "'":
            quoted = not quoted
            out += c
        elif c == "?" and not quoted:
            n += 1
            out += "$" + String(n)
        else:
            out += c
    return out


struct _Conn(Movable):
    var lib: OwnedDLHandle
    var h: Int
    var pg: Bool

    def __init__(out self, url: String) raises:
        self.pg = url.startswith("postgres")
        self.h = 0
        if self.pg:
            self.lib = _open_pq()
            var u = _cbuf(url)
            self.h = self.lib.call["PQconnectdb", Int](Int(u.unsafe_ptr()))
            _ = len(u)
            if self.h == 0 or Int(self.lib.call["PQstatus", c_int](self.h)) != 0:
                var m = self._err()
                raise Error("postgres connect failed: " + m)
            self.exec("SET client_min_messages = warning")
            return
        var path = String(url[byte = 7 :])
        self.lib = OwnedDLHandle("libsqlite3.so.0")
        var slot = List[Int](length=1, fill=0)
        var p = _cbuf(path)
        var rc = self.lib.call["sqlite3_open", c_int](Int(p.unsafe_ptr()), Int(slot.unsafe_ptr()))
        _ = len(p)
        self.h = slot[0]
        if rc != 0:
            var m = self._err()
            raise Error("sqlite open failed: " + m)
        _ = self.lib.call["sqlite3_busy_timeout", c_int](self.h, c_int(10000))

    def __deinit__(deinit self):
        if self.h != 0:
            if self.pg:
                _ = self.lib.call["PQfinish", Int](self.h)
            else:
                _ = self.lib.call["sqlite3_close", c_int](self.h)

    def _err(self) -> String:
        if self.pg:
            return _cstr0(self.lib.call["PQerrorMessage", Int](self.h))
        return _cstr0(self.lib.call["sqlite3_errmsg", Int](self.h))

    def _pg_run(self, sql: String, args: List[Value], collect: Bool) raises -> Tuple[Rows, Int]:
        var q = _cbuf(_pg_sql(sql))
        var bufs = List[List[UInt8]]()
        var ptrs = List[Int](length=len(args) + 1, fill=0)
        for i in range(len(args)):
            if args[i].kind == 0:
                bufs.append(List[UInt8]())
            else:
                bufs.append(_cbuf(args[i].text()))
        for i in range(len(args)):
            if args[i].kind != 0:
                ptrs[i] = Int(bufs[i].unsafe_ptr())
        var res = self.lib.call["PQexecParams", Int](
            self.h, Int(q.unsafe_ptr()), c_int(len(args)), 0, Int(ptrs.unsafe_ptr()), 0, 0, c_int(0)
        )
        _ = len(q)
        _ = len(bufs)
        _ = len(ptrs)
        if res == 0:
            raise Error("postgres: " + self._err() + " in: " + sql)
        var st = Int(self.lib.call["PQresultStatus", c_int](res))
        if st != 1 and st != 2:
            var m = _cstr0(self.lib.call["PQresultErrorMessage", Int](res))
            _ = self.lib.call["PQclear", Int](res)
            raise Error("postgres: " + m + " in: " + sql)
        var rows = Rows()
        if st == 2 and collect:
            var nr = Int(self.lib.call["PQntuples", c_int](res))
            var nc = Int(self.lib.call["PQnfields", c_int](res))
            for r in range(nr):
                var row = Row()
                for c in range(nc):
                    if Int(self.lib.call["PQgetisnull", c_int](res, c_int(r), c_int(c))) == 1:
                        row.append(Value())
                    else:
                        row.append(Value(_cstr0(self.lib.call["PQgetvalue", Int](res, c_int(r), c_int(c)))))
                rows.append(row^)
        var ct = _cstr0(self.lib.call["PQcmdTuples", Int](res))
        var aff = Int(ct) if ct.byte_length() > 0 else 0
        _ = self.lib.call["PQclear", Int](res)
        return (rows^, aff)

    def exec(self, sql: String) raises:
        if self.pg:
            var q = _cbuf(sql)
            var res = self.lib.call["PQexec", Int](self.h, Int(q.unsafe_ptr()))
            _ = len(q)
            var st = Int(self.lib.call["PQresultStatus", c_int](res)) if res != 0 else 7
            if res != 0:
                _ = self.lib.call["PQclear", Int](res)
            if st != 1 and st != 2:
                raise Error("postgres: " + self._err() + " in: " + sql)
            return
        var p = _cbuf(sql)
        var rc = self.lib.call["sqlite3_exec", c_int](self.h, Int(p.unsafe_ptr()), 0, 0, 0)
        _ = len(p)
        if rc != 0:
            raise Error("sqlite: " + self._err() + " in: " + sql)

    def run(self, sql: String, args: List[Value], collect: Bool) raises -> Tuple[Rows, Int]:
        if self.pg:
            return self._pg_run(sql, args, collect)
        var p = _cbuf(sql)
        var slot = List[Int](length=1, fill=0)
        var rc = self.lib.call["sqlite3_prepare_v2", c_int](
            self.h, Int(p.unsafe_ptr()), -1, Int(slot.unsafe_ptr()), 0
        )
        _ = len(p)
        if rc != 0:
            raise Error("sqlite: " + self._err() + " in: " + sql)
        var st = slot[0]
        var rows = Rows()
        try:
            for i in range(len(args)):
                ref a = args[i]
                var idx = i + 1
                var r: c_int
                if a.kind == 0:
                    r = self.lib.call["sqlite3_bind_null", c_int](st, c_int(idx))
                elif a.kind == 1:
                    r = self.lib.call["sqlite3_bind_int64", c_int](st, c_int(idx), a.i)
                else:
                    var b = _cbuf(a.s)
                    r = self.lib.call["sqlite3_bind_text", c_int](
                        st, c_int(idx), Int(b.unsafe_ptr()), c_int(a.s.byte_length()), -1
                    )
                    _ = len(b)
                if r != 0:
                    raise Error("sqlite bind: " + self._err())
            while True:
                var s = Int(self.lib.call["sqlite3_step", c_int](st))
                if s == _DONE:
                    break
                if s != _ROW:
                    raise Error("sqlite: " + self._err() + " in: " + sql)
                if collect:
                    var n = Int(self.lib.call["sqlite3_column_count", c_int](st))
                    var row = Row()
                    for c in range(n):
                        var t = Int(self.lib.call["sqlite3_column_type", c_int](st, c_int(c)))
                        if t == 5:
                            row.append(Value())
                        elif t == 1:
                            row.append(Value(self.lib.call["sqlite3_column_int64", Int](st, c_int(c))))
                        else:
                            var ptr = self.lib.call["sqlite3_column_text", Int](st, c_int(c))
                            var nb = Int(self.lib.call["sqlite3_column_bytes", c_int](st, c_int(c)))
                            row.append(Value(_cstr(ptr, nb)))
                    rows.append(row^)
        except e:
            _ = self.lib.call["sqlite3_finalize", c_int](st)
            raise Error(String(e))
        _ = self.lib.call["sqlite3_finalize", c_int](st)
        var aff = Int(self.lib.call["sqlite3_changes", c_int](self.h))
        return (rows^, aff)


struct Db(Copyable, Store):
    var conn: ArcPointer[_Conn]
    var in_tx: Bool
    var blobs: BlobStore
    var trace: ArcPointer[TraceBuffer]

    def __init__(out self, url: String) raises:
        self.in_tx = False
        self.blobs = BlobStore()
        self.trace = ArcPointer[TraceBuffer](TraceBuffer())
        if not (url.startswith("sqlite:") or url.startswith("postgres")):
            raise Error("unsupported database url (want sqlite:<path> or postgresql://...): " + url)
        self.conn = ArcPointer[_Conn](_Conn(url))
        self._schema()

    def execute(mut self, sql: String, args: List[Value]) raises -> Int:
        """Run a write; returns the affected row count."""
        return self.conn[].run(sql, args, False)[1]

    def query(self, sql: String, args: List[Value]) raises -> Rows:
        return self.conn[].run(sql, args, True)[0].copy()

    def begin(mut self) raises:
        self.conn[].exec("BEGIN" if self.conn[].pg else "BEGIN IMMEDIATE")
        self.in_tx = True

    def commit(mut self) raises:
        self.conn[].exec("COMMIT")
        self.in_tx = False

    def rollback(mut self) raises:
        self.conn[].exec("ROLLBACK")
        self.in_tx = False

    def _schema(mut self) raises:
        """Apply pending migrations (see migrations.mojo), serialized across processes."""
        self.conn[].exec("CREATE TABLE IF NOT EXISTS schema_version(version INTEGER)")
        var ms = migrations()
        self.begin()
        try:
            if self.conn[].pg:
                _ = self.query("SELECT pg_advisory_xact_lock(7283001)", P())
            var rows = self.query("SELECT COALESCE(MAX(version),0) FROM schema_version", P())
            var cur = rows[0][0].int()
            for v in range(cur, len(ms)):
                for stmt in ms[v]:
                    self.conn[].exec(stmt)
                _ = self.execute("INSERT INTO schema_version VALUES(?)", P(v + 1))
            self.commit()
        except e:
            self.rollback()
            raise Error(String(e))

    def enable_blobs(mut self, dir: String, threshold: Int) raises:
        """Store workflow inputs/outputs and step results longer than `threshold` bytes as files in `dir`."""
        self.blobs = BlobStore(dir, threshold)

    def enable_tracing(
        mut self,
        app_id: String = "",
        semconv: Bool = False,
        attr_keys: List[String] = List[String](),
        attr_values: List[String] = List[String](),
    ):
        """Record a span for every workflow and checkpointed operation (workflows, steps, sleep, send, recv,
        events, results). Export them with `tracing.TraceExporter`. `semconv` switches attribute names to
        the `dbos.*` OpenTelemetry style; `attr_keys`/`attr_values` are added verbatim to every span.
        Copies of this `Db` share the buffer, so enable it before building the engine."""
        self.trace[].enabled = True
        self.trace[].semconv = semconv
        self.trace[].app_id = app_id
        self.trace[].extra_keys = attr_keys.copy()
        self.trace[].extra_values = attr_values.copy()

    def pack(self, s: String) raises -> String:
        return self.blobs.pack(s)

    def unpack(self, s: String) raises -> String:
        return self.blobs.unpack(s)

    def schema_version(self) raises -> Int:
        return self.query("SELECT COALESCE(MAX(version),0) FROM schema_version", P())[0][0].int()

    # ---- Store (object state + step checkpoints) ----
    def set(mut self, name: String, oid: String, key: String, value: String) raises:
        _ = self.execute(
            "INSERT INTO object_state VALUES(?,?,?,?) ON CONFLICT(name,id,key)"
            " DO UPDATE SET value=excluded.value",
            P(name, oid, key, value),
        )

    def get(self, name: String, oid: String, key: String) raises -> Optional[String]:
        var rows = self.query(
            "SELECT value FROM object_state WHERE name=? AND id=? AND key=?",
            P(name, oid, key),
        )
        if len(rows) == 0:
            return None
        return rows[0][0].text()

    def clear(mut self, name: String, oid: String, key: String) raises:
        _ = self.execute(
            "DELETE FROM object_state WHERE name=? AND id=? AND key=?",
            P(name, oid, key),
        )

    def clear_all(mut self, name: String, oid: String) raises:
        _ = self.execute(
            "DELETE FROM object_state WHERE name=? AND id=?", P(name, oid)
        )

    def keys(self, name: String, oid: String) raises -> List[String]:
        var rows = self.query(
            "SELECT key FROM object_state WHERE name=? AND id=? ORDER BY key",
            P(name, oid),
        )
        var out = List[String]()
        for r in rows:
            out.append(r[0].text())
        return out^

    def record_step(mut self, wf: String, step: Int, output: String) raises:
        _ = self.execute(
            "INSERT INTO step_output(wf,step,output) VALUES(?,?,?) ON CONFLICT(wf,step)"
            " DO UPDATE SET output=excluded.output",
            P(wf, step, output),
        )

    def step_output(self, wf: String, step: Int) raises -> Optional[String]:
        var rows = self.query(
            "SELECT output FROM step_output WHERE wf=? AND step=? AND error IS NULL",
            P(wf, step),
        )
        if len(rows) == 0:
            return None
        return rows[0][0].text()
