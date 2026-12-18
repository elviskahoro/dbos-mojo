"""Native SQL backend: SQLite through `libsqlite3` (FFI), no Python.

`Db("sqlite:/path.db")` / `Db("sqlite::memory:")`. SQL uses `?` placeholders and only constructs valid in
SQLite and Postgres (`INSERT .. ON CONFLICT .. DO UPDATE`). Writes join the open transaction
(`begin` .. `commit`) or autocommit when none is open. `Db` is cheap to copy: copies share one connection.
"""
from std.ffi import OwnedDLHandle, c_int
from std.memory import ArcPointer
from store import Store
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


struct _Conn(Movable):
    var lib: OwnedDLHandle
    var h: Int

    def __init__(out self, path: String) raises:
        self.lib = OwnedDLHandle("libsqlite3.so.0")
        self.h = 0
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
            _ = self.lib.call["sqlite3_close", c_int](self.h)

    def _err(self) -> String:
        return _cstr0(self.lib.call["sqlite3_errmsg", Int](self.h))

    def exec(self, sql: String) raises:
        var p = _cbuf(sql)
        var rc = self.lib.call["sqlite3_exec", c_int](self.h, Int(p.unsafe_ptr()), 0, 0, 0)
        _ = len(p)
        if rc != 0:
            raise Error("sqlite: " + self._err() + " in: " + sql)

    def run(self, sql: String, args: List[Value], collect: Bool) raises -> Rows:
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
        return rows^

    def changes(self) -> Int:
        return Int(self.lib.call["sqlite3_changes", c_int](self.h))


struct Db(Copyable, Store):
    var conn: ArcPointer[_Conn]
    var in_tx: Bool

    def __init__(out self, url: String) raises:
        self.in_tx = False
        if not url.startswith("sqlite:"):
            raise Error("unsupported database url (native backend supports sqlite:<path>): " + url)
        self.conn = ArcPointer[_Conn](_Conn(String(url[byte = 7 :])))
        self._schema()

    def execute(mut self, sql: String, args: List[Value]) raises -> Int:
        """Run a write; returns the affected row count."""
        _ = self.conn[].run(sql, args, False)
        return self.conn[].changes()

    def query(self, sql: String, args: List[Value]) raises -> Rows:
        return self.conn[].run(sql, args, True)

    def begin(mut self) raises:
        self.conn[].exec("BEGIN IMMEDIATE")
        self.in_tx = True

    def commit(mut self) raises:
        self.conn[].exec("COMMIT")
        self.in_tx = False

    def rollback(mut self) raises:
        self.conn[].exec("ROLLBACK")
        self.in_tx = False

    def _schema(mut self) raises:
        var ddl = List[String]()
        ddl.append(
            "CREATE TABLE IF NOT EXISTS object_state(name TEXT, id TEXT, key TEXT,"
            " value TEXT, PRIMARY KEY(name, id, key))"
        )
        ddl.append(
            "CREATE TABLE IF NOT EXISTS step_output(wf TEXT, step INTEGER, name TEXT,"
            " output TEXT, error TEXT, PRIMARY KEY(wf, step))"
        )
        ddl.append(
            "CREATE TABLE IF NOT EXISTS workflow_status(id TEXT PRIMARY KEY, name TEXT,"
            " status TEXT, input TEXT, output TEXT, error TEXT, queue TEXT,"
            " priority INTEGER DEFAULT 0, dedup_id TEXT, created_at BIGINT, started_at BIGINT,"
            " updated_at BIGINT, deadline BIGINT, recovery_attempts INTEGER DEFAULT 0,"
            " parent_id TEXT, executor_id TEXT)"
        )
        ddl.append(
            "CREATE TABLE IF NOT EXISTS notifications(seq BIGINT PRIMARY KEY,"
            " dest TEXT, topic TEXT, message TEXT, created_at BIGINT)"
        )
        ddl.append(
            "CREATE TABLE IF NOT EXISTS workflow_events(wf TEXT, key TEXT, value TEXT,"
            " PRIMARY KEY(wf, key))"
        )
        for s in ddl:
            self.conn[].exec(s)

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
