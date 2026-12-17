"""Turso (SQLite-compatible) backend via Python interop (`pyturso`).

Unlike the journal, `begin`/`commit` make an object write and its step checkpoint
one atomic transaction, as DBOS does.
"""
from std.python import Python, PythonObject
from store import Store


struct TursoStore(Movable, Store):
    var conn: PythonObject
    var in_tx: Bool

    def __init__(out self, path: String) raises:
        var turso = Python.import_module("turso")
        self.conn = turso.connect(path)
        self.in_tx = False
        _ = self.conn.execute(
            "CREATE TABLE IF NOT EXISTS object_state(name TEXT, id TEXT, key TEXT,"
            " value TEXT, PRIMARY KEY(name, id, key))"
        )
        _ = self.conn.execute(
            "CREATE TABLE IF NOT EXISTS step_output(wf TEXT, step INTEGER,"
            " output TEXT, PRIMARY KEY(wf, step))"
        )
        self.conn.commit()

    def _run(mut self, sql: String, args: PythonObject) raises:
        _ = self.conn.execute(sql, args)
        if not self.in_tx:
            self.conn.commit()

    def begin(mut self) raises:
        self.in_tx = True

    def commit(mut self) raises:
        self.conn.commit()
        self.in_tx = False

    def set(mut self, name: String, oid: String, key: String, value: String) raises:
        self._run(
            "INSERT OR REPLACE INTO object_state VALUES(?,?,?,?)",
            Python.tuple(name, oid, key, value),
        )

    def get(self, name: String, oid: String, key: String) raises -> Optional[String]:
        var rows = self.conn.execute(
            "SELECT value FROM object_state WHERE name=? AND id=? AND key=?",
            Python.tuple(name, oid, key),
        ).fetchall()
        if Int(py=len(rows)) == 0:
            return None
        return String(rows[0][0])

    def clear(mut self, name: String, oid: String, key: String) raises:
        self._run(
            "DELETE FROM object_state WHERE name=? AND id=? AND key=?",
            Python.tuple(name, oid, key),
        )

    def clear_all(mut self, name: String, oid: String) raises:
        self._run(
            "DELETE FROM object_state WHERE name=? AND id=?", Python.tuple(name, oid)
        )

    def keys(self, name: String, oid: String) raises -> List[String]:
        var rows = self.conn.execute(
            "SELECT key FROM object_state WHERE name=? AND id=? ORDER BY key",
            Python.tuple(name, oid),
        ).fetchall()
        var out = List[String]()
        for r in rows:
            out.append(String(r[0]))
        return out^

    def record_step(mut self, wf: String, step: Int, output: String) raises:
        self._run(
            "INSERT OR REPLACE INTO step_output VALUES(?,?,?)",
            Python.tuple(wf, step, output),
        )

    def step_output(self, wf: String, step: Int) -> Optional[String]:
        try:
            var rows = self.conn.execute(
                "SELECT output FROM step_output WHERE wf=? AND step=?",
                Python.tuple(wf, step),
            ).fetchall()
            if Int(py=len(rows)) == 0:
                return None
            return String(rows[0][0])
        except:
            return None
