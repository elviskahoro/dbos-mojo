"""SQL backend over Python DB-API drivers: Turso (`pyturso`) or Postgres (`psycopg`).

`Db("sqlite:/path.db")` (prefix `sqlite:`, 7 bytes) / `Db("sqlite::memory:")` use Turso; `Db("postgresql://...")` uses
Postgres. SQL is written once with `?` placeholders and only uses constructs valid in both
(`INSERT .. ON CONFLICT .. DO UPDATE`). All writes join the open transaction (`begin` .. `commit`)
or autocommit when none is open.
"""
from std.python import Python, PythonObject
from store import Store


struct Db(Copyable, Store):
    var conn: PythonObject
    var postgres: Bool
    var in_tx: Bool

    def __init__(out self, url: String) raises:
        self.in_tx = False
        if url.startswith("postgres"):
            self.postgres = True
            var psycopg = Python.import_module("psycopg")
            self.conn = psycopg.connect(url)
        else:
            self.postgres = False
            var turso = Python.import_module("turso")
            var path = String(url[byte = 7 :])
            self.conn = turso.connect(path)
        self._schema()

    def _sql(self, sql: String) -> String:
        if self.postgres:
            return sql.replace("?", "%s")
        return sql

    def execute(mut self, sql: String, args: PythonObject) raises -> Int:
        """Run a write; returns the affected row count."""
        var cur = self.conn.execute(self._sql(sql), args)
        var n = Int(py=cur.rowcount)
        if not self.in_tx:
            self.conn.commit()
        return n

    def query(self, sql: String, args: PythonObject) raises -> PythonObject:
        var rows = self.conn.execute(self._sql(sql), args).fetchall()
        if not self.in_tx:
            self.conn.commit()  # end the implicit read transaction
        return rows

    def begin(mut self) raises:
        self.in_tx = True

    def commit(mut self) raises:
        self.conn.commit()
        self.in_tx = False

    def rollback(mut self) raises:
        self.conn.rollback()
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
            _ = self.conn.execute(s)
        self.conn.commit()

    # ---- Store (object state + step checkpoints) ----
    def set(mut self, name: String, oid: String, key: String, value: String) raises:
        _ = self.execute(
            "INSERT INTO object_state VALUES(?,?,?,?) ON CONFLICT(name,id,key)"
            " DO UPDATE SET value=excluded.value",
            Python.tuple(name, oid, key, value),
        )

    def get(self, name: String, oid: String, key: String) raises -> Optional[String]:
        var rows = self.query(
            "SELECT value FROM object_state WHERE name=? AND id=? AND key=?",
            Python.tuple(name, oid, key),
        )
        if Int(py=len(rows)) == 0:
            return None
        return String(rows[0][0])

    def clear(mut self, name: String, oid: String, key: String) raises:
        _ = self.execute(
            "DELETE FROM object_state WHERE name=? AND id=? AND key=?",
            Python.tuple(name, oid, key),
        )

    def clear_all(mut self, name: String, oid: String) raises:
        _ = self.execute(
            "DELETE FROM object_state WHERE name=? AND id=?", Python.tuple(name, oid)
        )

    def keys(self, name: String, oid: String) raises -> List[String]:
        var rows = self.query(
            "SELECT key FROM object_state WHERE name=? AND id=? ORDER BY key",
            Python.tuple(name, oid),
        )
        var out = List[String]()
        for r in rows:
            out.append(String(r[0]))
        return out^

    def record_step(mut self, wf: String, step: Int, output: String) raises:
        _ = self.execute(
            "INSERT INTO step_output(wf,step,output) VALUES(?,?,?) ON CONFLICT(wf,step)"
            " DO UPDATE SET output=excluded.output",
            Python.tuple(wf, step, output),
        )

    def step_output(self, wf: String, step: Int) -> Optional[String]:
        try:
            var rows = self.query(
                "SELECT output FROM step_output WHERE wf=? AND step=? AND error IS NULL",
                Python.tuple(wf, step),
            )
            if Int(py=len(rows)) == 0:
                return None
            return String(rows[0][0])
        except:
            return None
